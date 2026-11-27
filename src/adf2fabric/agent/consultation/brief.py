"""The migration consultation: the questions agreed with the client after discovery, before anything moves.

Readiness (``agent.py``) asks "can we start?". This asks "how should the migration happen?", and turns the answers
into a versioned brief that, once approved, sets what the run does. It follows three rules:

* A question about a workload or feature is asked only when discovery found it (``when``). Nothing is asked about
  what the estate does not have.
* What the configuration already says (the Fabric workspace chosen, a lakehouse bound, the Invoke-pipeline connection)
  is read, not asked (``resolve``).
* Options are limited to what Fabric and this tool can actually do, and every question says whether its answer drives
  the run (``run``), makes the agent stop for a person (``gate``), or is only recorded in the brief (``record``).

Every recommendation is computed from discovered counts and says why. A recommendation is never an answer: it is used
where nothing was answered and is shown as such, and accepting it records it as an answer. Deterministic, no LLM.
Secrets are never asked for: credentials are referenced by environment-variable name elsewhere.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from collections import Counter
from dataclasses import dataclass, field
from typing import Any, Callable, Optional, Union

AnswerValue = Union[str, list[str]]
Answers = dict[str, AnswerValue]

EFFECT_LABEL = {"run": "Drives the run", "gate": "Agent stops for a person", "record": "Recorded in the brief"}

NOTEBOOK_TYPES = ("DatabricksNotebook", "DatabricksSparkPython", "DatabricksSparkJar", "SynapseNotebook", "SparkJob")
# Spark activities with no Fabric activity that keeps calling their source compute (catalog: DatabricksJob is blocked with spark =
# databricks; HDInsightSpark always becomes a Fabric Spark job definition). They run in Fabric only once their code moves.
MOVE_ONLY_TYPES = ("DatabricksJob", "HDInsightSpark")
# Activity types the converter blocks only until a step is done, and what that step is (pipelines.unsupported tells them apart).
STEP_FIRST = {"DatabricksJob": "its Databricks job's tasks run as Fabric notebooks once Spark moves to Fabric and they are generated and approved"}
DATAFLOW_TYPES = ("ExecuteDataFlow", "ExecuteWranglingDataflow")
EVENT_TRIGGERS = ("BlobEventsTrigger", "CustomEventsTrigger")

#: What the consultation may ask about but discovery cannot see, so it is never inferred.
NOT_RECORDED = ["private endpoints and firewall rules", "data volumes and row counts", "items already in the Fabric workspace",
                "the Fabric capacity size actually needed", "who approves production changes"]


# =====================================================================================================================
# facts: what discovery and the configuration say, never guessed (0 = discovery found none, None = not known)
# =====================================================================================================================


@dataclass
class Facts:
    discovered: bool = False
    pipelines: list[str] = field(default_factory=list)
    activities: dict[str, int] = field(default_factory=dict)
    linked_services: int = 0
    linked_service_types: dict[str, int] = field(default_factory=dict)
    self_hosted: int = 0  # linked services through a self-hosted integration runtime
    key_vault: int = 0  # linked services reading secrets from Azure Key Vault
    vault_url_hint: Optional[str] = None  # the one Key Vault ADF's own Key Vault linked service points at, when there is exactly one
    ls_params_no_default: int = 0  # linked-service parameters with no value
    triggers: dict[str, int] = field(default_factory=dict)  # by type
    triggers_started: int = 0
    dataflows: int = 0
    file_datasets: int = 0  # ADLS / storage file datasets (storage map)
    storage_undecided: int = 0  # file datasets the storage map cannot map
    shortcuts_planned: int = 0
    pipeline_waves: list[list[str]] = field(default_factory=list)  # dependency waves holding pipelines, in order
    calls: dict[str, list[str]] = field(default_factory=dict)  # pipeline -> the pipelines it invokes (they must be deployed first)
    blocked_activities: Optional[int] = None  # activities whose type has no automatic Fabric route (conversion rules)
    blocked_pipelines: list[str] = field(default_factory=list)
    # blocked pipelines whose every blocked activity only waits for a step (STEP_FIRST): pipeline -> that step, in words
    needs_step: dict[str, str] = field(default_factory=dict)
    reconstruction_proposals: Optional[int] = None  # safe proposals; None before reconstruction
    notebooks_with_storage_paths: Optional[int] = None  # from the workload manifest; None before assessment
    notebooks_with_secrets: Optional[int] = None
    # linked services that need a Fabric connection, by where their data source's tenant is compared with Fabric's
    # (connections/tenancy.py): {"same": [...], "different": [...], "unknown": [...]}; None = never looked up
    tenancy: Optional[dict[str, list[str]]] = None
    fabric_runs: Optional[int] = None  # pipelines with a recorded Fabric run that vouches for what is deployed in the chosen workspace; None = not known
    fabric_workspace: Optional[str] = None  # the destination chosen on the Connections step
    lakehouse_bound: Optional[str] = None  # a lakehouse bound in the resolutions
    invoke_connection_bound: bool = False
    not_recorded: list[str] = field(default_factory=lambda: list(NOT_RECORDED))
    unreadable: list[str] = field(default_factory=list)  # records that exist but could not be read: the questions about them are not asked, and this says so

    @property
    def notebook_activities(self) -> int:
        return sum(self.activities.get(t, 0) for t in NOTEBOOK_TYPES)

    @property
    def move_only_activities(self) -> int:
        """Databricks Job and HDInsight Spark activities: they run in Fabric only as Fabric notebooks / Spark job definitions."""
        return sum(self.activities.get(t, 0) for t in MOVE_ONLY_TYPES)

    @property
    def translated_scripts(self) -> int:
        """Activities whose code the tool translates to a notebook: mapping data flows, U-SQL scripts, SSIS packages."""
        return sum(self.activities.get(t, 0) for t in ("ExecuteDataFlow", "DataLakeAnalyticsU-SQL", "ExecuteSSISPackage"))

    @property
    def event_triggers(self) -> int:
        return sum(self.triggers.get(t, 0) for t in EVENT_TRIGGERS)

    @property
    def schedule_triggers(self) -> int:
        return self.triggers.get("ScheduleTrigger", 0) + self.triggers.get("TumblingWindowTrigger", 0)

    def to_dict(self) -> dict[str, Any]:
        out = {k: v for k, v in self.__dict__.items()}
        out.update(notebook_activities=self.notebook_activities, move_only_activities=self.move_only_activities, event_triggers=self.event_triggers,
                   schedule_triggers=self.schedule_triggers)
        return out


def read_facts(store: Any, pid: str, destination: Optional[dict] = None) -> Facts:
    """Facts from the project's own records. Each source is read on its own: one unreadable record hides nothing else."""
    from adf2fabric.agent.discovery.adf_semantic.pipeline_analysis import walk

    chosen = (destination or {}).get("workspace_id") or (destination or {}).get("workspace_name")
    # shown by description, never by id: an ordinary view carries no resource identifiers
    f = Facts(fabric_workspace="the workspace chosen on the Connections step" if chosen else None)
    if not store.has_adf_semantic_discovery(pid):
        return f
    d = store.load_adf_semantic_discovery(pid)
    f.discovered = True
    f.pipelines = sorted(p.name for p in d.pipelines)
    f.calls = {p.name: sorted(set(p.pipeline_dependencies)) for p in d.pipelines if p.pipeline_dependencies}
    f.activities = dict(Counter(a.type for p in d.pipelines for a in walk(p.activities) if a.type))
    f.linked_services = len(d.linked_services)
    f.linked_service_types = dict(Counter(ls.type or "?" for ls in d.linked_services))
    f.self_hosted = sum(1 for ls in d.linked_services if ls.integration_runtime_kind == "self_hosted")
    f.key_vault = sum(1 for ls in d.linked_services if ls.key_vault_refs)
    vaults = sorted({(ls.endpoint or "").strip().rstrip("/") for ls in d.linked_services if (ls.type or "").lower() == "azurekeyvault" and ls.endpoint})
    f.vault_url_hint = vaults[0] if len(vaults) == 1 else None
    f.ls_params_no_default = sum(1 for ls in d.linked_services for p in ls.parameters if not p.has_default)
    f.triggers = dict(Counter(t.type or "?" for t in d.triggers))
    f.triggers_started = sum(1 for t in d.triggers if (t.runtime_state or "").lower() == "started")
    f.dataflows = max(len(getattr(d, "dataflows", []) or []), sum(f.activities.get(t, 0) for t in DATAFLOW_TYPES))
    try:
        from adf2fabric.agent.storage.mapping import build_storage_map

        sm = build_storage_map(d)
        f.file_datasets, f.storage_undecided, f.shortcuts_planned = sm.summary["file_datasets"], sm.summary["needs_decision"], sm.summary["shortcuts"]
    except Exception as exc:  # noqa: BLE001 - one unreadable record hides nothing else; it is named, not dropped
        f.unreadable.append(f"the storage map ({type(exc).__name__})")
    try:
        if store.has_dependency_inventory(pid):
            inv = store.load_dependency_inventory(pid)
            f.pipeline_waves = [list(w.items) for w in inv.waves if w.kind == "pipelines" and w.items]
    except Exception as exc:  # noqa: BLE001 - one unreadable record hides nothing else; it is named, not dropped
        f.unreadable.append(f"the dependency inventory ({type(exc).__name__})")
    try:  # from the conversion rules by activity type, over the whole estate: not from the last conversion (which may cover a subset)
        import adf2fabric.agent.conversion.engine  # noqa: F401 - registers every handler
        from adf2fabric.agent.conversion.registry import rule_for
        from adf2fabric.project.conversion import ConversionStrategy

        def no_route(t: Optional[str]) -> bool:
            rule = rule_for(t)
            return rule is None or rule.strategy == ConversionStrategy.manual

        ready = _migrated_notebook_users(store, pid)
        per = {p.name: [a for a in walk(p.activities) if a.type and no_route(a.type) and not _job_migrated(store, pid, p.name, a, ready)]
               for p in d.pipelines}
        f.blocked_activities = sum(len(v) for v in per.values())
        f.blocked_pipelines = sorted(n for n, v in per.items() if v)
        f.needs_step = {n: "; ".join(sorted({STEP_FIRST[a.type] for a in v})) for n, v in sorted(per.items())
                        if v and all(a.type in STEP_FIRST for a in v)}
    except Exception as exc:  # noqa: BLE001 - one unreadable record hides nothing else; it is named, not dropped
        f.unreadable.append(f"the conversion rules ({type(exc).__name__})")
    try:
        if store.has_reconstruction(pid):
            f.reconstruction_proposals = int(store.load_reconstruction(pid).safe_proposal_count or 0)
    except Exception as exc:  # noqa: BLE001 - one unreadable record hides nothing else; it is named, not dropped
        f.unreadable.append(f"the reconstruction record ({type(exc).__name__})")
    try:
        if store.has_workload_manifest(pid):
            ws = store.load_workload_manifest(pid).workloads
            f.notebooks_with_storage_paths = sum(1 for w in ws if any(x.code in ("adls_direct_path", "blob_direct_path") for x in w.findings))
            f.notebooks_with_secrets = sum(1 for w in ws if any("secret" in x.code for x in w.findings))
    except Exception as exc:  # noqa: BLE001 - one unreadable record hides nothing else; it is named, not dropped
        f.unreadable.append(f"the workload manifest ({type(exc).__name__})")
    try:  # the tenant lookup (Consult: 'Find tenants'), for the linked services that still need a Fabric connection
        from adf2fabric.connections import tenancy as tenancy_mod

        rec = tenancy_mod.load(store, pid)
        if rec is not None:
            keep = [e for e in rec.entries if e.needed is not False]  # one that needs no Fabric connection has no tenant question
            f.tenancy = {k: sorted(e.linked_service for e in keep if e.relation == k) for k in ("same", "different", "unknown")}
    except Exception as exc:  # noqa: BLE001 - one unreadable record hides nothing else; it is named, not dropped
        f.unreadable.append(f"the tenant lookup ({type(exc).__name__})")
    try:  # read-only: the run-and-compare record, as evidence about what is deployed now in the chosen workspace
        from adf2fabric.agent.deployment import verify as verify_mod

        ws = str((destination or {}).get("workspace_id") or "")
        runs = verify_mod.current_record(store.project_dir(pid), ws)
        f.fabric_runs = sum(1 for e in runs.values() if isinstance(e, dict) and e.get("verdict") not in (None, "not_run"))
    except Exception as exc:  # noqa: BLE001 - one unreadable record hides nothing else; it is named, not dropped
        f.unreadable.append(f"the run-and-compare record ({type(exc).__name__})")
    try:
        res = store.conversion_dir(pid) / "resolutions.json"
        entries = json.loads(res.read_text(encoding="utf-8")) if res.exists() else []
        for e in entries if isinstance(entries, list) else []:
            key = str(e.get("key", "")).lower() if isinstance(e, dict) else ""
            if key.startswith("lakehouse:"):
                f.lakehouse_bound = str(e["key"]).split(":", 1)[1]
            if key == "connection:invoke-pipeline":
                f.invoke_connection_bound = True
    except Exception as exc:  # noqa: BLE001 - one unreadable record hides nothing else; it is named, not dropped
        f.unreadable.append(f"the saved bindings ({type(exc).__name__})")
    return f


def plural(n: int, noun: str, many: Optional[str] = None) -> str:
    return f"{n:,} {noun if n == 1 else (many or noun + 's')}"


# =====================================================================================================================
# the catalog
# =====================================================================================================================


@dataclass
class Option:
    value: str
    label: str
    description: str = ""


@dataclass
class Recommendation:
    value: AnswerValue
    reason: str


@dataclass
class Question:
    id: str
    topic: str
    text: str
    help: str
    kind: str  # single | multi | text
    required: bool
    effect: str  # run | gate | record
    applies: str  # what the answer changes, in words
    options: Callable[[Facts], list[Option]] = lambda f: []
    when: Optional[Callable[[Facts, Answers], bool]] = None
    resolve: Optional[Callable[[Facts], Optional[Recommendation]]] = None
    recommend: Optional[Callable[[Facts, Answers], Optional[Recommendation]]] = None
    placeholder: str = ""
    check: Optional[Callable[[str], Optional[str]]] = None  # a free-text answer's own rule: the problem in words, or None when fine


TOPICS = [
    ("scope", "Scope and approach", "What moves, in what order, and how much risk the client accepts."),
    ("target", "Target in Fabric", "Where it lands. Settings the configuration already holds are read, not asked."),
    ("storage", "Storage and OneLake", "Asked because discovery found file datasets on storage."),
    ("compute", "Notebooks and Spark", "Asked because discovery found notebook or Spark activities."),
    ("pipelines", "Pipelines and triggers", "Asked for what discovery found in the pipelines."),
    ("connections", "Connections", "Asked because discovery found linked services."),
    ("security", "Security and networking", "Access, networks and sensitive data. Nothing here weakens a control."),
    ("validation", "Validation and cutover", "When the migration counts as successful, and who says so."),
    ("context", "Context (notes only)", "Who signs off, and anything the team should know."),
]
TOPIC_TITLE = {t[0]: t[1] for t in TOPICS}

O = Option
R = Recommendation


def _vault_problem(text: str) -> Optional[str]:
    """The problem with a typed Key Vault address, in words, or None when it is an Azure Key Vault endpoint."""
    from adf2fabric.connections.keyvault import KeyVaultError, normalize_vault_url

    try:
        normalize_vault_url(text)
    except KeyVaultError as exc:
        return str(exc)
    return None


_ITEM_NAME = re.compile(r"^[A-Za-z0-9_.\-]{1,256}$")


def _item_name(text: str) -> Optional[str]:
    """A lakehouse name as the OneLake path and the pipeline's lakehouse link need it (no spaces, commas or path characters)."""
    return None if _ITEM_NAME.match(text) else "Use letters, digits, _ . - only (no spaces or commas), up to 256 characters."


def _waves(f: Facts) -> int:
    return len(f.pipeline_waves)


def _depth_options(f: Facts) -> list[Option]:
    """Validation depths. Comparing recorded runs is offered only when a run exists to compare (or when that is not known)."""
    runs = ("Read-only. " + (f"{f.fabric_runs} of {plural(len(f.pipelines), 'pipeline')} have a recorded Fabric run in this workspace."
                             if f.fabric_runs is not None else "Needs Fabric runs that were already recorded."))
    out = [O("static", "Static checks only", "Nothing is read from Fabric."),
           O("deployed", "Static, API and deployment checks", "Read-only. Proves what is deployed, not that it runs.")]
    if f.fabric_runs != 0:
        out.append(O("evidence", "Also compare recorded runs with ADF", runs))
    out.append(O("run", "Also run chosen pipelines in Fabric and compare", "Real runs: they read and write data. Never in a production workspace."))
    return out


def _names(xs: list[str]) -> str:
    return ", ".join(xs[:5]) + (" ..." if len(xs) > 5 else "")


def _tenancy_found(f: Facts) -> Optional[Recommendation]:
    """The answer, when the tenant lookup found every linked service that needs a connection: not a question any more."""
    t = f.tenancy
    if not t or t["unknown"] or not (t["same"] or t["different"]):
        return None
    if t["different"]:
        return R("different", f"Found: {_names(t['different'])} {'is' if len(t['different']) == 1 else 'are'} in another tenant than Fabric"
                              + (f"; {_names(t['same'])} in Fabric's." if t["same"] else "."))
    return R("same", f"Found: every linked service that needs a connection ({_names(t['same'])}) is in Fabric's tenant.")


def _tenancy_guess(f: Facts) -> Optional[Recommendation]:
    """With some linked services not found: what was found decides the recommendation and the unknown ones are named. Before any
    lookup: no recommendation (a person answers, or looks them up)."""
    t = f.tenancy
    if not t:
        return None
    unknown = f"; not found: {_names(t['unknown'])} (look again after signing in to their tenant, or answer for them)" if t["unknown"] else ""
    if t["different"]:
        return R("different", f"{_names(t['different'])} {'is' if len(t['different']) == 1 else 'are'} in another tenant than Fabric{unknown}.")
    if t["same"]:
        return R("same", f"{_names(t['same'])} {'is' if len(t['same']) == 1 else 'are'} in Fabric's tenant{unknown}.")
    return None


def _blocked_reason(f: Facts) -> str:
    """Why the blocked pipelines cannot deploy yet: those that only wait for a step, named with it, apart from those that need a redesign."""
    waiting = [p for p in f.blocked_pipelines if p in f.needs_step]
    redesign = [p for p in f.blocked_pipelines if p not in f.needs_step]
    parts = []
    if waiting:
        steps = sorted(set(f.needs_step[p] for p in waiting))
        parts.append(f"{', '.join(waiting[:5])}{' ...' if len(waiting) > 5 else ''} wait for a step: {'; '.join(steps)}")
    if redesign:
        parts.append(f"{', '.join(redesign[:5])}{' ...' if len(redesign) > 5 else ''} have an activity with no automatic Fabric route (a person redesigns it)")
    return ". ".join(parts) + ". Converting them keeps the per-activity report; Deploy refuses them either way."


QUESTIONS: list[Question] = [
    # ---- first: production or not, which the scope and validation recommendations follow (2026-11-27) -------------------------------
    Question("target.production", "target", "Is the chosen Fabric workspace used for production?",
             "Fabric does not say reliably whether a workspace is production, so a person answers. In production the tool never starts a real run, "
             "and a pilot of the first wave is recommended before the rest.",
             "single", True, "run", "Whether real runs may be started, and which scope is recommended.",
             options=lambda f: [O("no", "No: development or test", "Real runs can be allowed under validation."),
                                O("yes", "Yes: production", "The tool never starts a real run here; prove a pilot first.")],
             when=lambda f, a: len(f.pipelines) > 0),
    # ---- scope -------------------------------------------------------------------------------------------------------
    Question("scope.mode", "scope", "What is the migration scope?",
             "A pilot moves the first wave of pipelines (those that call no other pipeline), so the approach is proven before the rest. "
             "It is offered once the dependency waves exist (Review step: Resolve dependencies).",
             "single", True, "run", "Which pipelines conversion and deployment take.",
             # a pilot needs the waves: without them it is not offered, rather than offered and then refused as a conflict (2026-11-27)
             options=lambda f: [O("all", "Migrate every discovered pipeline", plural(len(f.pipelines), "pipeline") + "."),
                                O("selected", "Only selected pipelines", "Choose them on the next question; the pipelines they call are added."),
                                *([O("pilot", "Pilot: the first wave of pipelines only",
                                     f"{plural(len(f.pipeline_waves[0]), 'pipeline')} in wave 1 of {len(f.pipeline_waves)}.")] if f.pipeline_waves else [])],
             when=lambda f, a: len(f.pipelines) > 0,
             recommend=lambda f, a: R("pilot", f"A production workspace: prove the approach on the first wave ({plural(len(f.pipeline_waves[0]), 'pipeline')}) "
                                               "before the rest.")
             if a.get("target.production") == "yes" and f.pipeline_waves else
             R("pilot", f"{plural(len(f.pipelines), 'pipeline')} in {plural(_waves(f), 'wave')}: prove the approach on the first wave first.")
             if (len(f.pipelines) > 50 or _waves(f) > 4) and f.pipeline_waves
             else R("all", f"{plural(len(f.pipelines), 'pipeline')} is a size one migration handles, children before callers.")),
    Question("scope.pipelines", "scope", "Which pipelines should this migration move?",
             "Only discovered pipelines are offered. The pipelines a chosen one calls (and the ones they call) are added by themselves, "
             "because Fabric needs a child pipeline deployed before its caller.",
             "multi", True, "run", "The pipelines conversion and deployment take.",
             options=lambda f: [O(p, p) for p in f.pipelines],
             when=lambda f, a: a.get("scope.mode") == "selected",
             recommend=lambda f, a: R(list(f.pipelines), "Every discovered pipeline; untick what this migration leaves out.")),
    Question("scope.approach", "scope", "What is the preferred migration approach?",
             "Deployment always goes children first. Cutting over wave by wave, or running ADF and Fabric side by side, is organised by the team.",
             "single", True, "record", "The brief and the cutover plan.",
             options=lambda f: [O("bigbang", "Big bang", "Cut over everything in scope together."),
                                O("phased", "Phased", "Cut over in dependency waves."),
                                O("parallel", "Parallel", "Run ADF and Fabric together before cutover.")],
             recommend=lambda f, a: R("phased", f"{plural(_waves(f), 'wave')} of pipelines: cutting over wave by wave limits what one problem can stop.")
             if _waves(f) > 2 else R("bigbang", "Few waves: one cutover is simpler to run and to roll back.")),
    Question("scope.downtime", "scope", "What downtime is acceptable during cutover?", "Decides when triggers switch from ADF to Fabric.",
             "single", False, "record", "The brief and the cutover plan.",
             options=lambda f: [O("zero", "Near-zero downtime"), O("1h", "Less than 1 hour"), O("4h", "1-4 hours"),
                                O("window", "A maintenance window is available")]),
    Question("scope.environment", "scope", "Which environment should be migrated first?", "The connected factory is the environment this migration reads.",
             "single", True, "record", "The brief.",
             options=lambda f: [O("devtest", "Development / test first, then production"), O("pilot", "A controlled production pilot"),
                                O("single", "Single environment only")],
             recommend=lambda f, a: R("devtest", "Proving the migration on development first keeps production untouched until it works.")),
    Question("scope.rollback", "scope", "What happens if migration or validation fails?",
             "This tool never changes or deletes anything in ADF and never deletes in Fabric, so ADF stays a working fallback until cutover.",
             "single", True, "record", "The brief.",
             options=lambda f: [O("fallback", "Keep ADF as the fallback until validation passes"), O("repair", "Rerun or repair the migration"),
                                O("formal", "Define formal rollback steps", "Recorded for the team to write.")],
             recommend=lambda f, a: R("fallback", "ADF is untouched by the migration, so it is the simplest rollback.")),

    # ---- target ------------------------------------------------------------------------------------------------------
    Question("target.workspace", "target", "Which Fabric workspace should receive the migrated items?",
             "The run writes only to the workspace chosen on the Connections step. Creating a workspace is an approved provisioning step.",
             "single", True, "gate", "The agent waits until a Fabric workspace is chosen.",
             options=lambda f: [O("existing", "An existing workspace", "Choose it on the Connections step before the run."),
                                O("new", "A new workspace", "Planned and approved on the Plan step first.")],
             resolve=lambda f: R(f.fabric_workspace, "The workspace chosen on the Connections step.") if f.fabric_workspace else None),
    Question("target.capacity", "target", "Which Fabric capacity should support the workload?",
             "A workspace needs a Fabric capacity before items can be created; assigning one needs a capacity administrator.",
             "single", True, "gate", "A prerequisite a person confirms before the run.",
             options=lambda f: [O("assigned", "The workspace already has a capacity"), O("existing", "Assign an existing capacity"),
                                O("provision", "Provision an approved capacity"), O("assess", "Assess the capacity needed first")]),
    Question("target.existing", "target", "If the workspace already has a pipeline of the same name that this project did not deploy, what should happen?",
             "Deploy updates a pipeline in place (same item, new definition) and never deletes anything. A pipeline this project deployed before is "
             "always updated. One made by hand in Fabric, or by another project, is checked first unless you choose otherwise; the dry run names "
             "each one. A production workspace is always checked.",
             "single", True, "gate", "Whether deploy may overwrite a same-name pipeline this project did not deploy without a person confirming it.",
             options=lambda f: [O("update", "Update it from ADF", "Overwritten without an extra confirmation; changes made in Fabric are lost."),
                                O("check", "Stop and let a person check first",
                                  "The dry run refuses and names each one until a person confirms overwriting it.")],
             when=lambda f, a: len(f.pipelines) > 0,
             recommend=lambda f, a: R("check", "A person confirms nothing made by hand in Fabric is lost; pipelines this project deployed are not asked about.")),
    Question("target.git", "target", "After deployment, should the migrated items be committed to the workspace's Git branch?",
             "Only when the workspace is connected to Git. Commits are selective (the migration's items), never deletions, dry run first.",
             "single", True, "run", "Whether git-commit is part of the run.",
             options=lambda f: [O("commit", "Commit after deployment"), O("off", "Don't commit", "Commit later by hand.")],
             recommend=lambda f, a: R("off", "Whether the workspace is connected to Git is checked at commit time; commit once it is.")),
    Question("target.environments", "target", "Are separate development, test and production workspaces required?",
             "With Fabric Git integration, what the run creates in development is promoted through pull requests.",
             "single", True, "record", "The brief.",
             options=lambda f: [O("separate", "Yes, separate workspaces"), O("single", "No, one workspace"),
                                O("existing", "Follow the existing workspace strategy")],
             recommend=lambda f, a: R("existing", "Follow the strategy already in place unless the client asks for a change.")),
    Question("target.names", "target", "Should pipeline and activity names be preserved?",
             "The run keeps every name. Renaming afterwards means every reference must follow.",
             "single", True, "record", "The brief.",
             options=lambda f: [O("preserve", "Preserve names", "What the run does."), O("standards", "Apply naming standards afterwards")],
             recommend=lambda f, a: R("preserve", "Keeps every caller, trigger and report that names a pipeline working.")),

    # ---- storage -----------------------------------------------------------------------------------------------------
    Question("storage.route", "storage", "How should pipelines reach the files they read and write?",
             "Repointing reads and writes a lakehouse through OneLake shortcuts to the same storage (CSV and Parquet with Copy, Lookup and "
             "GetMetadata, live-verified); the rest stays on its connection. Keeping connections reads the original storage directly.",
             "single", True, "run", "Whether conversion repoints datasets to the lakehouse (convert --lakehouse).",
             options=lambda f: [O("lakehouse", "Repoint to a lakehouse through shortcuts", f"{plural(f.shortcuts_planned, 'shortcut')} planned."),
                                O("connections", "Keep Fabric connections to the original storage")],
             when=lambda f, a: f.file_datasets > 0,
             recommend=lambda f, a: R("lakehouse", f"{plural(f.file_datasets, 'file dataset')} on storage; shortcuts keep the data in place and governed in OneLake.")
             if f.shortcuts_planned and (not simple() or f.lakehouse_bound)
             else R("connections", "Simple mode keeps the original connections until a lakehouse exists and is bound; repoint here once it does." if f.shortcuts_planned
                    else "No shortcut can be planned from what discovery found.")),
    Question("storage.lakehouse", "storage", "Which lakehouse holds the shortcuts?",
             "A lakehouse name is never invented. Bind its id in the resolutions (ItemToId lakehouse:<name>) or create it on the Plan step.",
             "text", True, "run", "The lakehouse conversion repoints to.", placeholder="e.g. LH_Migration", check=_item_name,
             when=lambda f, a: a.get("storage.route") == "lakehouse",
             resolve=lambda f: R(f.lakehouse_bound, "A lakehouse already bound in the resolutions.") if f.lakehouse_bound else None),
    Question("storage.undecided", "storage", "Some file datasets cannot be mapped to a shortcut. What should happen to them?",
             "The storage map lists them with the reason: Blob, S3, SFTP, file shares, ADLS Gen1 or a dynamic container.",
             "single", True, "gate", "Whether the agent stops until a person decides where that data lives.",
             options=lambda f: [O("decide", "A person decides each before the run", f"{plural(f.storage_undecided, 'dataset')}."),
                                O("keep", "Leave them on their connections")],
             when=lambda f, a: f.storage_undecided > 0,
             recommend=lambda f, a: R("keep", "They keep working on their connections; a person can move them later.")),
    Question("storage.tables", "storage", "Should files also be loaded into lakehouse tables (Delta)?",
             "This tool never copies data. Loading files into tables is a separate piece of work the brief records.",
             "single", False, "record", "The brief.",
             options=lambda f: [O("no", "No, keep them as files"), O("later", "Yes, as a follow-up")],
             when=lambda f, a: f.file_datasets > 0,
             recommend=lambda f, a: R("no", "A like-for-like migration keeps files as files.")),

    # ---- compute -----------------------------------------------------------------------------------------------------
    Question("compute.engine", "compute", "Where should the notebooks and Spark jobs run after migration?",
             "By default the Fabric pipeline keeps calling Databricks / Synapse notebooks and Spark activities. A Databricks Job or HDInsight Spark "
             "activity has no Fabric activity that calls its source compute: it runs in Fabric only as Fabric notebooks / a Spark job definition. "
             "Moving generates them; a person approves each before Deploy creates it, and only a real run verifies it.",
             "single", True, "run", "Whether Spark workloads are converted to Fabric (workloads-generate) or keep their source compute.",
             options=lambda f: [O("keep", "Keep the source compute (Databricks / Synapse)", "What conversion does by default."
                                  + (f" {plural(f.move_only_activities, 'Databricks Job or HDInsight Spark activity', 'Databricks Job or HDInsight Spark activities')}"
                                     " cannot keep it, so their pipelines stay undeployable." if f.move_only_activities else "")),
                                O("fabric", "Move them to Fabric Spark", "Fabric notebooks / Spark job definitions are generated; a person approves each "
                                                                         "before Deploy creates it.")],
             when=lambda f, a: f.notebook_activities > 0 or f.move_only_activities > 0,
             recommend=lambda f, a: R("fabric", f"{plural(f.move_only_activities, 'Databricks Job or HDInsight Spark activity', 'Databricks Job or HDInsight Spark activities')} "
                                                "run in Fabric only as Fabric notebooks or Spark job definitions. Nothing is created before a person approves it, "
                                                "and an activity you would rather keep on Databricks can be set per activity in the activity mapping.")
             if f.move_only_activities else
             R("keep", f"{plural(f.notebook_activities, 'notebook or Spark activity', 'notebook or Spark activities')}: keep them running where they work "
                       "today, move them once the pipelines are proven.")),
    Question("compute.options", "compute", "Should a model propose other ways to write the translated code, tested in Fabric?",
             "Data flows, U-SQL scripts and SSIS packages are translated by fixed rules. With this on, a model (Claude) also writes other versions of "
             "each step, and one for every step the rules cannot translate. Every version runs in Fabric on generated rows (no client data), the "
             "tool ranks them, and a person approves the one used. The script or package (no stored secrets) is sent to the model.",
             "single", True, "run", "Whether conversion options are asked of the model and tested (agent/assist/options.py).",
             options=lambda f: [O("on", "Yes: send the code to a model (Claude) for other versions, test them in Fabric, a person approves",
                                  "The script or package (stored secrets removed) leaves this machine, and every version runs in Fabric on generated "
                                  "rows (capacity is used). Only with the client's agreement."),
                                O("off", "No: fixed rules only", "Nothing leaves this machine. Steps the rules cannot translate stay for a person.")],
             when=lambda f, a: f.translated_scripts > 0,
             # Off unless a person chooses it (2026-11-26): the simple consultation saves its recommendations, so "on" here would send client
             # code to the model without anyone deciding to (CLAUDE.md: model assistance is off by default).
             recommend=lambda f, a: R("off", f"{plural(f.translated_scripts, 'data flow, U-SQL or SSIS activity', 'data flow, U-SQL or SSIS activities')}: "
                                             "the fixed rules run without the code leaving this machine. Switch this on only with the client's agreement.")),
    Question("compute.code", "compute", "May the agent read the notebook code?",
             "Code is read only with your authorisation: a token named by environment variable, your Azure CLI sign-in, or files you supply.",
             "single", True, "gate", "The agent waits for access to the code.",
             options=lambda f: [O("token", "Yes, with a token or Azure CLI sign-in"), O("files", "We supply the code as files")],
             when=lambda f, a: a.get("compute.engine") == "fabric"),
    Question("compute.paths", "compute", "Notebooks read storage directly. How should that access work in Fabric?",
             "Routing rewrites literal ADLS paths in the generated code to the planned OneLake shortcuts. Direct paths need the Fabric identity "
             "to have access to the storage account.",
             "single", True, "run", "Whether workload generation routes storage paths through shortcuts.",
             options=lambda f: [O("shortcuts", "Route through OneLake shortcuts"), O("direct", "Keep the direct paths", "An administrator grants access.")],
             when=lambda f, a: a.get("compute.engine") == "fabric" and bool(f.notebooks_with_storage_paths),
             # Shortcuts need the lakehouse route: recommending them while storage keeps its connections made the defaults conflict (2026-11-26).
             recommend=lambda f, a: R("shortcuts", f"{plural(f.notebooks_with_storage_paths or 0, 'notebook')} read storage directly; the Fabric identity often cannot, "
                                                   "and the lakehouse chosen above holds the shortcuts.")
             if a.get("storage.route") == "lakehouse" else
             R("direct", f"{plural(f.notebooks_with_storage_paths or 0, 'notebook')} read storage directly. Storage keeps its original connections, so no "
                         "lakehouse holds shortcuts: the notebooks keep their paths, and an administrator gives the Fabric identity access to the storage.")),
    Question("compute.secrets", "compute", "Notebooks read secrets. How should they be handled?",
             "Secret calls are rewritten to Key Vault only with a scope-to-vault map you provide; nothing is copied.",
             "single", True, "record", "The brief.",
             options=lambda f: [O("keyvault", "Map each secret scope to a Key Vault, with access for the Fabric identity"), O("review", "Review each notebook")],
             when=lambda f, a: a.get("compute.engine") == "fabric" and bool(f.notebooks_with_secrets),
             recommend=lambda f, a: R("keyvault", "The vault stays the single place secrets live.")),

    # ---- pipelines ---------------------------------------------------------------------------------------------------
    Question("pipelines.unsupported", "pipelines", "Some pipelines cannot be deployed yet. What should this migration do with them?",
             "An activity the converter cannot convert becomes a Fail activity that would stop the run, so Deploy refuses a pipeline that still has "
             "one. Some only wait for a step (a Databricks Job, once its notebooks are approved); the others need a person to redesign the activity.",
             "single", True, "run", "Whether those pipelines are converted (and reported activity by activity) or left out of this run.",
             options=lambda f: [O("flag", "Convert them and report each activity; never deploy them",
                                  "Deploy refuses each one until the activity is fixed or its step is done."),
                                O("hold", "Leave them out of this run", "Not converted, so the report has no detail for them: "
                                  + ", ".join(f.blocked_pipelines[:5]) + (" ..." if len(f.blocked_pipelines) > 5 else ""))],
             when=lambda f, a: bool(f.blocked_activities),
             recommend=lambda f, a: R("flag", _blocked_reason(f))),
    Question("pipelines.reconstruct", "pipelines", "Discovery found incomplete pipelines. Should the agent's safe proposals be applied?",
             "Proposals fill in what the source leaves out; every inferred element is marked. Fixing the source instead keeps it the single truth.",
             "single", True, "run", "Whether conversion applies the safe reconstruction proposals.",
             options=lambda f: [O("apply", "Apply the safe proposals", "Every inferred element is marked."), O("source", "Fix them in the ADF source")],
             when=lambda f, a: bool(f.reconstruction_proposals),
             recommend=lambda f, a: R("source", "A fixed source keeps ADF and Fabric the same; proposals are a fallback.")),
    Question("pipelines.dataflows", "pipelines", "Mapping data flows were found. How should they be handled?",
             "Fabric has no mapping data flows. Conversion generates a placeholder activity only.",
             "single", True, "record", "The brief.",
             options=lambda f: [O("notebooks", "Rebuild them as Fabric notebooks"), O("gen2", "Rebuild them as Dataflow Gen2"),
                                O("adf", "Keep them in ADF for now")],
             when=lambda f, a: f.dataflows > 0,
             recommend=lambda f, a: R("notebooks", f"{plural(f.dataflows, 'data flow')}: Spark notebooks carry their transformation logic most directly.")),
    Question("pipelines.triggers", "pipelines", "How should schedules be recreated?",
             "Schedule triggers become Fabric pipeline schedules, created switched off so nothing runs twice while ADF still runs.",
             "single", True, "run", "Whether deploy creates the schedules.",
             options=lambda f: [O("disabled", "Recreate them switched off until cutover", f"{plural(f.schedule_triggers, 'schedule trigger')}."),
                                O("skip", "Leave them out", "Created by hand later.")],
             when=lambda f, a: f.schedule_triggers > 0,
             recommend=lambda f, a: R("disabled", f"{plural(f.schedule_triggers, 'trigger')}{f', {f.triggers_started} running in ADF today' if f.triggers_started else ''}: "
                                                  "the timings are kept without running anything early.")),
    Question("pipelines.events", "pipelines", "Event triggers were found. How should they be recreated?",
             "The tool generates, per event trigger, an Event Grid subscription with the same filters and a Logic App that starts the Fabric "
             "pipeline with the same parameters (deployed in your Azure subscription; nothing runs until cutover).",
             "single", True, "record", "The brief.",
             options=lambda f: [O("bridge", "Event Grid + Logic App starting the Fabric pipeline"), O("schedule", "Replace them with schedules"),
                                O("adf", "Keep them in ADF for now")],
             when=lambda f, a: f.event_triggers > 0,
             recommend=lambda f, a: R("bridge", f"{plural(f.event_triggers, 'event trigger')}: the same Event Grid filters and parameters as in ADF.")),
    Question("pipelines.invoke", "pipelines", "Pipelines call other pipelines. Which connection should Fabric's Invoke pipeline step use?",
             "Every Execute pipeline step needs a Fabric Data Pipelines connection (OAuth), created by a person once.",
             "single", True, "gate", "The agent waits until that connection is bound.",
             options=lambda f: [O("create", "A person creates it and binds its id"), O("exists", "It exists; bind its id")],
             when=lambda f, a: f.activities.get("ExecutePipeline", 0) > 0,
             resolve=lambda f: R("Bound in the resolutions", "The Invoke pipeline connection is already bound.") if f.invoke_connection_bound else None),

    # ---- connections -------------------------------------------------------------------------------------------------
    Question("connections.tenancy", "connections", "Are the source data and Fabric in the same Microsoft Entra tenant?",
             "In different tenants a workspace identity, or a signed-in person, cannot reach the other side's resources: a service principal or a key is needed. "
             "'Find tenants' (read-only) looks each linked service up; only what it cannot find is asked.",
             "single", True, "run", "Which sign-in methods the Connect step recommends, and the approvals the other tenant needs.",
             options=lambda f: [O("same", "Same tenant", "Workspace identity and Microsoft Entra sign-in connections can be used."),
                                O("different", "Different tenants", "A service principal or a key is used; the other tenant's administrator must allow it.")],
             when=lambda f, a: f.linked_services > 0,
             # Found per linked service, not assumed (2026-11-27: "same" was recommended by default, which was wrong in our own lab).
             resolve=lambda f: _tenancy_found(f),
             recommend=lambda f, a: _tenancy_guess(f)),
    Question("connections.credentials", "connections", "Where do the connection secrets (passwords and keys) come from?",
             "ADF never gives up stored secrets, so each connection needs its secret supplied again. A secret is never stored in a project file. "
             "Where exactly one Fabric connection with the same type and address already exists, the Connect step reuses it by itself, "
             "whatever is answered here.",
             "single", True, "run", "Which sign-in method the Connect step starts with, and whether it asks for a Key Vault.",
             # what really happens (2026-11-27): Fabric connections have no Key Vault credential, so the tool reads the secret once and
             # Fabric keeps its own copy (connections/keyvault.py); a typed secret is likewise stored by Fabric in the connection
             options=lambda f: [O("keyvault", "Azure Key Vault",
                                  "Name one vault. The tool reads each secret from it with your Azure sign-in and copies it into the Fabric "
                                  "connection once: when the secret changes in the vault, update the connection in Fabric too."),
                                O("person", "I type each secret once",
                                  "Held by this tool for 30 minutes and never saved here; Fabric stores it, encrypted, in the connection."),
                                O("existing", "Reuse connections that already exist in Fabric",
                                  "The Connect step offers the Fabric connections that fit each linked service; one with none to fit needs a secret."),
                                O("skip", "Leave connections out", "Pipelines that need them are refused at deploy.")],
             when=lambda f, a: f.linked_services > 0,
             recommend=lambda f, a: R("keyvault", f"{plural(f.key_vault, 'linked service')} already read their secret from Key Vault in ADF: keeping the vault means nothing is typed.")
             if f.key_vault > 0 else R("person", f"{plural(f.linked_services, 'linked service')}; ADF's stored secrets cannot be exported, so each is entered once.")),
    Question("connections.vault_url", "connections", "Which Azure Key Vault holds the secrets?",
             "One address is enough: the Connect step fills it into every connection that can read from a vault. The signed-in account needs permission to read secrets there.",
             "text", True, "run", "The vault address the Connect step pre-fills.",
             when=lambda f, a: f.linked_services > 0 and a.get("connections.credentials") == "keyvault",
             resolve=lambda f: R(f.vault_url_hint, "The Key Vault linked service in ADF points here.") if f.vault_url_hint else None,
             placeholder="https://<vault>.vault.azure.net", check=lambda text: _vault_problem(text)),
    Question("connections.gateway", "connections", "Some linked services use a self-hosted integration runtime. How should Fabric reach them?",
             "Fabric reaches private systems through an on-premises data gateway, installed by an administrator. The agent never sets one up.",
             "single", True, "gate", "A prerequisite a person confirms before the run.",
             options=lambda f: [O("gateway", "An administrator sets up a data gateway first"), O("exclude", "Leave them out until access is approved")],
             when=lambda f, a: f.self_hosted > 0,
             recommend=lambda f, a: R("gateway", f"{plural(f.self_hosted, 'linked service')} use a self-hosted runtime.")),
    Question("connections.parameters", "connections", "Linked-service parameters have no value. Who provides them?",
             "Fabric connections are not parameterised: each needs a fixed value.",
             "single", True, "gate", "The agent waits for the values.",
             options=lambda f: [O("person", "A person gives each value before the run")],
             when=lambda f, a: f.ls_params_no_default > 0,
             recommend=lambda f, a: R("person", f"{plural(f.ls_params_no_default, 'parameter')} without a value.")),

    # ---- security ----------------------------------------------------------------------------------------------------
    Question("security.network", "security", "Does the source use private networking or firewall restrictions?",
             "Discovery cannot see private endpoints or firewall rules. Where Fabric must reach a private network, an administrator configures it.",
             "single", True, "gate", "A connectivity check is a prerequisite (Yes or Unknown).",
             options=lambda f: [O("yes", "Yes"), O("no", "No"), O("unknown", "Unknown: check connectivity first")],
             recommend=lambda f, a: R("unknown", "Discovery cannot see network rules, so a connectivity check is the safe default.")),
    Question("security.sensitive", "security", "Are there restrictions on what Fabric may read or write?",
             "Pipelines move data when they run; validation by real runs reads sources and writes targets.",
             "single", True, "run", "Whether validation may start real runs.",
             options=lambda f: [O("none", "No additional restrictions"), O("rules", "Approved data classification rules apply"),
                                O("blocked", "No real runs until a data owner approves")],
             recommend=lambda f, a: R("none", "No restriction was stated.")),
    Question("security.audit", "security", "What evidence must the migration produce?",
             "Produced either way: the audit log, the conversion and validation reports and the migration report.",
             "multi", False, "record", "The brief.",
             options=lambda f: [O("audit", "Audit log"), O("mapping", "Source-target mapping"), O("validation", "Validation report"),
                                O("exceptions", "Exception report")],
             recommend=lambda f, a: R(["audit", "mapping", "validation", "exceptions"], "All of these come from the run.")),

    # ---- validation --------------------------------------------------------------------------------------------------
    Question("validation.depth", "validation", "What level of validation is required?",
             "Static checks re-read source and generated files. API and deployment checks read the workspace. Run evidence compares recorded "
             "Fabric runs with ADF. Running pipelines starts real work in Fabric. Performance is not measured.",
             "single", True, "run", "Which validation stages run, and whether real runs may be started.",
             options=lambda f: _depth_options(f),
             # Deployment checks first (2026-11-27): comparing recorded runs proves nothing until Fabric runs exist, and deploying is not running.
             recommend=lambda f, a: R("evidence", f"{f.fabric_runs} of {plural(len(f.pipelines), 'pipeline')} have a recorded Fabric run in this "
                                                  "workspace: compare them with ADF without starting anything that writes data.")
             if f.fabric_runs else
             R("deployed", "No pipeline has a recorded Fabric run in this workspace yet, so there is nothing to compare: check what is deployed "
                           "(read-only). A deployed pipeline is not a proven one until a run matches ADF.")),
    Question("validation.run_targets", "validation", "While ADF still runs, where may the tool's test runs in Fabric write?",
             "A converted pipeline writes to the same tables and files as its ADF original, so a test run while ADF still runs can load data twice "
             "or move a watermark twice. The tool cannot check where a connection points: this records who said it is safe, and real runs are "
             "refused until it is answered.",
             "single", True, "run", "Whether real runs may be started.",
             options=lambda f: [O("nonprod", "Only to non-production data", "The Fabric connections point at test copies, not the data ADF loads."),
                                O("adf_stopped", "The same data as ADF, only for pipelines whose ADF trigger is stopped first",
                                  "Name only those pipelines when you run.")],
             when=lambda f, a: a.get("validation.depth") == "run"),
    Question("validation.tolerance", "validation", "What reconciliation tolerance is acceptable?",
             "Run comparison checks status, Copy row counts and Lookup results exactly.", "single", False, "record", "The brief.",
             options=lambda f: [O("exact", "Exact match"), O("numeric", "An approved numeric tolerance"), O("business", "A business-defined tolerance")],
             recommend=lambda f, a: R("exact", "A like-for-like migration should match exactly.")),
    Question("validation.gate", "validation", "Must every migrated pipeline pass validation before cutover?",
             "Only a recorded real run that matches ADF makes a pipeline runtime-validated.", "single", True, "gate",
             "Whether the agent stops on a mismatch until a person decides.",
             options=lambda f: [O("all", "Yes, every pipeline must pass"), O("exceptions", "Allow approved exceptions"),
                                O("critical", "Only critical pipelines must pass")],
             recommend=lambda f, a: R("exceptions", "Nothing is cut over unseen, without blocking on a mismatch a person can explain.")),
    Question("validation.source", "validation", "What should happen to the ADF factory after migration?",
             "The migration never changes or disables ADF; decommissioning is a separate, approved step.", "single", True, "record", "The brief.",
             options=lambda f: [O("temporary", "Retain it temporarily"), O("permanent", "Retain it permanently"),
                                O("decommission", "Decommission after formal approval")],
             recommend=lambda f, a: R("temporary", "Keeps the fallback until Fabric has run in production for a while.")),

    # ---- context -----------------------------------------------------------------------------------------------------
    Question("context.owner", "context", "Who approves production cutover for the client?", "Named on the brief. Only a person can answer this.",
             "text", True, "record", "The brief.", placeholder="Name and role, e.g. Priya Shah, data platform lead"),
    Question("context.notes", "context", "Anything else the team should know?", "Kept with the brief. The agent does not act on it.",
             "text", False, "record", "The brief only.", placeholder="e.g. cut over on a Sunday; finance reports must keep working"),
]
QUESTION_BY_ID = {q.id: q for q in QUESTIONS}


# =====================================================================================================================
# resolving the answers, the settings they produce, and the brief
# =====================================================================================================================


@dataclass
class Resolved:
    q: Question
    applies: bool
    value: Optional[AnswerValue]
    source: str  # config | person | recommendation | open
    rec: Optional[Recommendation]
    problem: str = ""  # a stored answer that no longer passes the question's own rules: it is ignored, and this says why


def _blank(v: Any) -> bool:
    return v is None or (isinstance(v, str) and not v.strip())


def simple() -> bool:
    """Simple mode (the default): only the questions that change what the run does are asked, each already answered with its recommendation, and
    saving them is the whole step: no submit, no second person to approve. ``ADF2FABRIC_CONSULT=full`` restores the full consultation."""
    return os.environ.get("ADF2FABRIC_CONSULT", "simple").strip().lower() != "full"


# What simple mode asks: the questions the run reads (see Settings), minus two that have a safe default and are not worth a question
# (``target.git``: committing to the workspace's Git is off unless wanted; ``security.sensitive``: a data-owner approval gate). The rest only record or gate.
# The main points the project cannot choose for itself. Every other question has a safe default and stays in the full consultation
# (ADF2FABRIC_CONSULT=full). A question listed here is still asked only when discovery found what it is about.
ESSENTIAL = frozenset({
    "target.production",                                                        # production or not: no real runs there, a pilot first
    "scope.mode", "scope.pipelines",                                            # what moves
    "connections.tenancy", "connections.credentials", "connections.vault_url",  # how Fabric reaches the data, and where the secrets come from
    "storage.route", "storage.lakehouse",                                       # how pipelines reach files
    "compute.engine", "compute.paths",                                          # where notebooks run
    "compute.options",                                                          # whether a model proposes and tests other conversions
    "pipelines.unsupported",                                                    # what to do with what has no Fabric equivalent
    "validation.depth",                                                         # how far to prove it, and whether real runs may start
    "validation.run_targets",                                                   # where test runs may write while ADF still runs
})


def resolve(facts: Facts, given: Answers) -> list[Resolved]:
    """Each question with the answer the brief uses: the configuration's, else the person's, else the recommendation.

    Questions resolve in order, so a later ``when`` sees the earlier answers."""
    effective: Answers = {}
    out: list[Resolved] = []
    for q in QUESTIONS:
        applies = (q.when(facts, effective) if q.when else True) and (q.id in ESSENTIAL or not simple())
        config = q.resolve(facts) if applies and q.resolve else None
        rec = config or (q.recommend(facts, effective) if applies and q.recommend else None)
        mine = given.get(q.id)
        problem = ""
        if config is None and not _blank(mine) and applies:
            try:  # a stored answer is checked again every time it is read: a rule that tightened, or a hand-edited file, never slips through
                mine = validate_answer(q, facts, mine)
            except ValueError as exc:
                problem, mine = str(exc), None
        has = config is None and not _blank(mine)
        value = config.value if config else mine if has else (rec.value if rec else None)
        if applies and value is not None:
            effective[q.id] = value
        source = "open" if not applies else "config" if config else "person" if has else "recommendation" if rec else "open"
        out.append(Resolved(q, applies, value if applies else None, source, rec, problem))
    return out


def effective_answers(rs: list[Resolved]) -> Answers:
    return {r.q.id: r.value for r in rs if r.applies and r.value is not None}


def validate_answer(q: Question, facts: Facts, value: Any) -> AnswerValue:
    """The answer, checked against the question's own options (never an option the question does not offer)."""
    if q.kind == "text":
        if not isinstance(value, str) or len(value) > 2000:
            raise ValueError(f"'{q.id}' takes text of up to 2000 characters.")
        value = value.strip()
        problem = q.check(value) if q.check and value else None
        if problem:
            raise ValueError(f"'{q.id}': {problem}")
        return value
    allowed = {o.value for o in q.options(facts)}
    if q.kind == "multi":
        if not isinstance(value, list) or not all(isinstance(v, str) for v in value):
            raise ValueError(f"'{q.id}' takes a list of options.")
        bad = sorted(set(value) - allowed)
        if bad:
            raise ValueError(f"'{q.id}' does not offer {', '.join(bad[:5])}.")
        return list(dict.fromkeys(value))
    if not isinstance(value, str) or value not in allowed:
        raise ValueError(f"'{q.id}' takes one of: {', '.join(sorted(allowed))}.")
    return value


@dataclass
class Settings:
    """What the approved brief makes the agent do. Only these fields are read by the run; the rest of the brief is a record."""

    pipelines: Optional[list[str]]  # None = every pipeline
    lakehouse: Optional[str]  # repoint datasets to this lakehouse (convert --lakehouse)
    apply_reconstruction: bool
    hold_blocked: list[str]  # pipelines held back
    workloads_to_fabric: bool
    route_notebook_paths: bool
    schedules: bool
    git_commit: bool
    validate_stages: list[str]
    allow_real_runs: bool
    check_before_update: bool
    secrets_from: str  # keyvault | person | existing | skip: where connection secrets come from
    key_vault_url: Optional[str]  # the one vault the Connect step pre-fills
    cross_tenant: bool  # source data and Fabric are in different tenants
    prerequisites: list[str]
    gates: list[str]
    model_options: bool = False  # a model proposes conversion options, tested in Fabric, a person approves (compute.options)
    notebook_paths: Optional[str] = None  # compute.paths as answered: "shortcuts" | "direct"; None when the question was not asked
    production: Optional[bool] = None  # target.production: True = production, False = development / test, None = not answered
    run_targets: Optional[str] = None  # validation.run_targets: where test runs may write ("nonprod" | "adf_stopped"); None = not answered
    added_for_calls: list[str] = field(default_factory=list)  # pipelines added to a selected scope because a chosen one calls them
    cross_tenant_services: list[str] = field(default_factory=list)  # linked services found in another tenant than Fabric (tenant lookup)
    tenant_unknown_services: list[str] = field(default_factory=list)  # linked services whose tenant the lookup could not find

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)


def _migrated_notebook_users(store: Any, pid: str) -> set[str]:
    """``pipeline/activity`` (lower case) of every activity a generated, approved notebook replaces (the workload manifest)."""
    try:
        if not store.has_workload_manifest(pid):
            return set()
        return {u.lower() for w in store.load_workload_manifest(pid).workloads
                if w.artifact.kind == "fabric_notebook" and w.generation.status == "generated" and w.approval.status == "approved" for u in w.used_by}
    except Exception:  # noqa: BLE001 - an unreadable manifest only means nothing counts as migrated
        return set()


def _job_migrated(store: Any, pid: str, pipeline: str, a: Any, ready: set[str]) -> bool:
    """A Databricks Job activity whose job was read, can run as Fabric notebooks, and whose every notebook task is generated and approved:
    convert replaces it with Fabric notebook activities once Deploy has created them, so it is not an activity with no Fabric route
    (found 2026-11-10: 'hold back' removed such a pipeline, so the deploy that would create its notebooks never saw it)."""
    if a.type != "DatabricksJob" or not ready:
        return False
    from adf2fabric.agent.workloads import databricks_jobs as J

    job_id = J.job_id_of(a.raw_properties)
    struct = J.load(store.project_dir(pid), job_id) if job_id else None
    if struct is None:
        return False
    shape = J.fabric_shape(struct, a.raw_properties.get("jobParameters"))
    if shape.reasons:
        return False
    single = len(shape.tasks) == 1
    return all(f"{pipeline}/{J.task_activity_name(a.name, t['key'], single)}".lower() in ready for t in shape.tasks)


def _pick(a: Answers, qid: str, default: str) -> str:
    v = a.get(qid)
    return v if isinstance(v, str) and v else default


def settings_from(facts: Facts, rs: list[Resolved]) -> Settings:
    a = effective_answers(rs)
    mode = _pick(a, "scope.mode", "all")
    pipelines: Optional[list[str]] = None
    added: list[str] = []
    if mode == "selected" and isinstance(a.get("scope.pipelines"), list):
        pipelines = list(a["scope.pipelines"])  # type: ignore[arg-type]
        added = _called_by(facts, pipelines)
        pipelines += added
    elif mode == "pilot" and facts.pipeline_waves:
        pipelines = list(facts.pipeline_waves[0])
    hold = list(facts.blocked_pipelines) if _pick(a, "pipelines.unsupported", "flag") == "hold" and facts.blocked_activities else []
    if hold:
        pipelines = [p for p in (pipelines if pipelines is not None else facts.pipelines) if p not in hold]
    depth = _pick(a, "validation.depth", "deployed")
    stages = {"static": ["static"], "deployed": ["static", "api", "deployment"]}.get(depth, ["static", "api", "deployment", "runtime"])
    production = {"yes": True, "no": False}.get(str(a.get("target.production") or ""))
    run_targets = a.get("validation.run_targets") if a.get("validation.run_targets") in ("nonprod", "adf_stopped") else None
    # A real run writes data: never in production, and only once someone has said where test runs may write (2026-11-27).
    real = (depth == "run" and _pick(a, "security.sensitive", "none") != "blocked" and production is not True and run_targets is not None)
    to_fabric = _pick(a, "compute.engine", "keep") == "fabric"
    prereq: list[str] = []
    secrets_from = _pick(a, "connections.credentials", "person")
    vault_url = (str(a.get("connections.vault_url") or "").strip() or None) if secrets_from == "keyvault" else None
    cross_tenant = _pick(a, "connections.tenancy", "same") == "different" or bool((facts.tenancy or {}).get("different"))
    if secrets_from == "keyvault":
        prereq.append("The signed-in Azure account can read secrets (Get and List) in the Key Vault" + (f" {vault_url}." if vault_url else "."))
    if cross_tenant:
        prereq.append("The other tenant's administrator allows the service principal or key (consent, firewall, Conditional Access); both sides' accounts are signed in on the Connections page.")
    if a.get("target.workspace") == "new" or (not facts.fabric_workspace and a.get("target.workspace")):
        prereq.append("A Fabric workspace is chosen on the Connections step (a new one is planned and approved on the Plan step).")
    if a.get("target.capacity") in ("existing", "provision", "assess"):
        prereq.append("The target workspace is assigned a Fabric capacity.")
    if a.get("connections.gateway") == "gateway":
        prereq.append("An administrator installs and registers an on-premises data gateway for the self-hosted linked services.")
    if a.get("security.network") in ("yes", "unknown"):
        prereq.append("An administrator confirms Fabric can reach the source systems (gateway or managed private endpoints).")
    if a.get("pipelines.invoke") in ("create", "exists"):
        prereq.append("A Fabric Data Pipelines connection is bound for Invoke pipeline (ItemToId connection:invoke-pipeline).")
    if a.get("compute.code"):
        prereq.append("Access to the notebook code is given (a token named by environment variable, Azure CLI, or files).")
    gates = [f"{r.q.text} -> {answer_label(r.q, facts, r.value)}" for r in rs if r.applies and r.q.effect == "gate" and r.value is not None]
    return Settings(pipelines=pipelines, lakehouse=(str(a.get("storage.lakehouse")).strip() or None) if a.get("storage.route") == "lakehouse" and a.get("storage.lakehouse") else None,
                    apply_reconstruction=_pick(a, "pipelines.reconstruct", "source") == "apply", hold_blocked=hold,
                    workloads_to_fabric=to_fabric, route_notebook_paths=to_fabric and _pick(a, "compute.paths", "direct") == "shortcuts",
                    schedules=_pick(a, "pipelines.triggers", "disabled") == "disabled", git_commit=_pick(a, "target.git", "off") == "commit",
                    validate_stages=stages, allow_real_runs=real, check_before_update=_pick(a, "target.existing", "check") == "check",
                    secrets_from=secrets_from, key_vault_url=vault_url, cross_tenant=cross_tenant, prerequisites=prereq, gates=gates,
                    model_options=_pick(a, "compute.options", "off") == "on",
                    notebook_paths=a.get("compute.paths") if a.get("compute.paths") in ("shortcuts", "direct") else None,
                    production=production, run_targets=run_targets, added_for_calls=[p for p in added if p not in hold],
                    cross_tenant_services=list((facts.tenancy or {}).get("different") or []),
                    tenant_unknown_services=list((facts.tenancy or {}).get("unknown") or []))


def _called_by(facts: Facts, chosen: list[str]) -> list[str]:
    """The discovered pipelines the chosen ones call, directly or through others, that were not chosen themselves (in name order).
    A called pipeline discovery did not find is not added: the conflicts name it."""
    known, have, out = set(facts.pipelines), set(chosen), []
    todo = list(chosen)
    while todo:
        for child in facts.calls.get(todo.pop(), []):
            if child in known and child not in have:
                have.add(child)
                out.append(child)
                todo.append(child)
    return sorted(out)


def conflicts(facts: Facts, rs: list[Resolved]) -> list[str]:
    """Answers that cannot all be carried out together."""
    a = effective_answers(rs)
    out: list[str] = []
    if a.get("validation.depth") == "run" and a.get("target.production") == "yes":
        out.append("Validation is set to start real runs, but the workspace is production, where the tool never starts one: choose a read-only depth, "
                   "or run the pipelines in a development or test workspace.")
    if a.get("validation.depth") == "run" and a.get("security.sensitive") == "blocked":
        out.append("Validation is set to start real runs, but real runs are blocked until a data owner approves: choose a read-only depth, or lift the restriction.")
    if a.get("scope.mode") == "selected" and not a.get("scope.pipelines"):
        out.append("The scope is 'selected pipelines' but none is selected.")
    s = settings_from(facts, rs)
    if s.pipelines is not None and not s.pipelines:
        out.append("Every pipeline in scope is left out (they cannot be deployed yet), so there is nothing to convert: change the scope, "
                   "or choose 'Convert them and report each activity'.")
    chosen = set(s.pipelines if s.pipelines is not None else facts.pipelines)
    for caller in sorted(chosen):
        missing = [c for c in facts.calls.get(caller, []) if c not in chosen]
        if missing:
            out.append(f"{caller} invokes {', '.join(missing[:3])}, which the scope leaves out: deployment refuses a pipeline whose child "
                       "is neither selected nor already in the workspace.")
    if a.get("storage.route") == "lakehouse" and not facts.shortcuts_planned:
        out.append("Repointing to a lakehouse needs at least one planned shortcut, and the storage map plans none.")
    if a.get("compute.engine") == "fabric" and a.get("compute.paths") == "shortcuts" and a.get("storage.route") != "lakehouse":
        out.append("Notebook paths are routed through shortcuts, but no lakehouse is chosen for them: repoint storage to a lakehouse too.")
    if a.get("scope.approach") == "parallel" and a.get("validation.source") == "decommission" and a.get("scope.rollback") == "fallback":
        out.append("ADF is both the fallback and to be decommissioned: say when the fallback ends.")
    return out


def counts(facts: Facts, rs: list[Resolved]) -> dict[str, int]:
    live = [r for r in rs if r.applies]
    from_config = sum(1 for r in live if r.source == "config")
    return {"applicable": len(live), "from_config": from_config, "answered": sum(1 for r in live if r.source == "person") + from_config,
            "assumed": sum(1 for r in live if r.source == "recommendation"), "need_person": sum(1 for r in live if r.q.required and r.source == "open"),
            "conflicts": len(conflicts(facts, rs))}


def fingerprint(rs: list[Resolved]) -> str:
    """Same answers (as the brief uses them), same fingerprint: tells whether an approved version still says what the answers say."""
    text = json.dumps([[r.q.id, r.value] for r in rs if r.applies], sort_keys=False, default=str)
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def answer_label(q: Question, facts: Facts, v: Optional[AnswerValue]) -> str:
    if v is None or (isinstance(v, str) and not v.strip()):
        return "-"
    if q.kind == "text" or q.resolve and isinstance(v, str) and v not in {o.value for o in q.options(facts)}:
        return str(v).strip()
    labels = {o.value: o.label for o in q.options(facts)}
    if isinstance(v, list):
        return ", ".join(labels.get(x, x) for x in v) if v else "None"
    return labels.get(v, v)


def brief_markdown(facts: Facts, rs: list[Resolved], project: str, version: Optional[int], status: str) -> str:
    lines = [f"# Migration brief: {project}", "",
             f"Azure Data Factory to Microsoft Fabric{f' ({facts.fabric_workspace})' if facts.fabric_workspace else ''}. "
             f"{f'Version {version}, {status}.' if version else 'Draft, not yet submitted.'}",
             f"Discovery: {plural(len(facts.pipelines), 'pipeline')}, {plural(sum(facts.activities.values()), 'activity', 'activities')}, "
             f"{plural(facts.linked_services, 'linked service')}{f', {len(facts.pipeline_waves)} waves of pipelines' if facts.pipeline_waves else ''}.", ""]
    for tid, title, _ in TOPICS:
        items = [r for r in rs if r.applies and r.q.topic == tid]
        if not items:
            continue
        lines += [f"## {title}", ""]
        for r in items:
            how = {"config": " _(from the configuration)_", "recommendation": " _(recommendation)_", "open": " _(open)_"}.get(r.source, "")
            lines += [f"- **{r.q.text}**  ", f"  {answer_label(r.q, facts, r.value)}{how} · {EFFECT_LABEL[r.q.effect]}"]
        lines.append("")
    s = settings_from(facts, rs)
    if s.prerequisites:
        lines += ["## Prerequisites before the run", "", *[f"- {x}" for x in s.prerequisites], ""]
    c = conflicts(facts, rs)
    if c:
        lines += ["## Conflicts", "", *[f"- {x}" for x in c], ""]
    lines += ["## Not visible to discovery", "", ", ".join(facts.not_recorded).capitalize() + ": asked, never answered from discovery.", ""]
    return "\n".join(lines)


def questionnaire(facts: Facts, rs: list[Resolved]) -> dict[str, Any]:
    """The applicable questions as a JSON questionnaire to hand to the client (answers come back through ``import``)."""
    return {"format": "adf2fabric-consultation/1", "questions": [
        {"id": r.q.id, "topic": TOPIC_TITLE[r.q.topic], "text": r.q.text, "help": r.q.help, "kind": r.q.kind, "required": r.q.required,
         "options": [{"value": o.value, "label": o.label} for o in r.q.options(facts)], "recommended": r.rec.value if r.rec else None,
         "answer": r.value if r.source in ("person", "config") else None}
        for r in rs if r.applies and r.source != "config"]}
