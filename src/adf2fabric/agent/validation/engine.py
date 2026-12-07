"""The validation engine: runs the requested stages, then decides the overall status honestly.

Overall status (never better than the evidence):

* FAILED          any required check FAILED, or a source component is missing from the target
* BLOCKED         no failure, but a required check is BLOCKED (something it needs is unbound or unreadable)
* NOT_VALIDATED   no failure or block, but a required check was NOT_RUN (a stage not requested, no authorised environment), or a component
                  is altered / unverified / extra
* MIGRATION_VERIFIED  every required check PASSED including the runtime stage, and every component is matched / transformed / not applicable

Only MIGRATION_VERIFIED sets ``full_success_claimed``. A converter that says "converted", a deployment that returned 200, or a clean
static pass can never produce it by themselves.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from adf2fabric.agent.provisioning.transport import FabricGateway
from adf2fabric.agent.validation import remote, static, views
from adf2fabric.project import bindings as bindings_mod
from adf2fabric.project.provisioning import VerificationReport as ProvVerification
from adf2fabric.project.store import ProjectNotFoundError, ProjectStore
from adf2fabric.project.validation import (Category as K, CheckResult, ComponentStatus as S, InventoryCounts, Result as R, Stage, StageSummary, ValidationReport)

ALL_STAGES = ("static", "api", "deployment", "runtime")


def _optional(fn):
    try:
        return fn()
    except (ProjectNotFoundError, ValueError, OSError):
        return None


def _assisted_sources(store: ProjectStore, pid: str, src: views.SourceScan) -> list[str]:
    """A pipeline the last conversion made from an accepted model-assisted draft is compared with THAT source (the one it was converted from), not the
    original file, so the person's reviewed edit is not reported as an unexplained difference. Each is listed, and shown as an informational check."""
    if not store.has_conversion(pid):
        return []
    try:
        notes = store.load_conversion(pid).assisted
    except Exception:  # noqa: BLE001 - an unreadable record means nothing is assisted here
        return []
    if not notes:
        return []
    import json
    from adf2fabric.agent.assist import context as assist_context, service as assist_service

    drafts = assist_service.AssistStore(store.project_dir(pid) / "assist")
    done: list[str] = []
    for n in notes:
        accepted = drafts.get(n.pipeline).get("accepted")
        found = src.names("pipeline").get(n.pipeline.lower())
        if not accepted or found is None or not isinstance(found.data, dict) or assist_context.source_hash(found.data) != n.source_hash:
            continue  # the source changed since the conversion: the original is what it must be compared with
        try:
            found.data = json.loads(accepted["code"])
        except ValueError:
            continue
        done.append(n.pipeline)
    return done


def load_inputs(store: ProjectStore, pid: str) -> static.Inputs:
    src = views.scan_source(store.source_dir(pid))
    tgt = views.scan_target(store.conversion_dir(pid))
    assisted = _assisted_sources(store, pid, src)
    paired, unpaired = views.pair_pipelines(src, tgt)
    return static.Inputs(assisted=assisted, 
        project_id=pid, src=src, tgt=tgt, paired=paired, unpaired=unpaired,
        manifest=_optional(lambda: store.load_source_manifest(pid)),
        discovery=_optional(lambda: store.load_adf_semantic_discovery(pid)) if store.has_adf_semantic_discovery(pid) else None,
        workloads=_optional(lambda: store.load_workload_manifest(pid)) if store.has_workload_manifest(pid) else None,
        provisioning=_optional(lambda: store.load_provisioning(pid, "verification", ProvVerification)) if store.has_provisioning(pid, "verification") else None,
        source_dir=store.source_dir(pid), bound_workspace=_optional(lambda: bindings_mod.bound_workspace(store, pid)),
        project_dir=store.project_dir(pid))


def _stage_summary(stage: Stage, checks: list[CheckResult]) -> StageSummary:
    mine = [x for x in checks if x.stage is stage and x.required]  # informational checks never decide a stage
    n = {r: sum(1 for x in mine if x.result is r) for r in R}
    if n[R.FAIL]:
        status = R.FAIL
    elif n[R.BLOCKED]:
        status = R.BLOCKED
    elif not mine or n[R.NOT_RUN] and not n[R.PASS]:
        status = R.NOT_RUN
    elif n[R.NOT_RUN]:
        status = R.NOT_RUN  # some of the stage did not run: it is not a pass
    else:
        status = R.PASS
    return StageSummary(stage=stage, status=status, passed=n[R.PASS], failed=n[R.FAIL], blocked=n[R.BLOCKED], not_run=n[R.NOT_RUN])


def overall(checks: list[CheckResult], components, stages_requested: set[str]) -> tuple[str, list[str]]:
    req = [x for x in checks if x.required]
    reasons: list[str] = []
    failed = [x for x in req if x.result is R.FAIL]
    missing = [c for c in components if c.status is S.missing]
    if failed or missing:
        if failed:
            reasons.append(f"{len(failed)} required check(s) FAILED: " + ", ".join(sorted({x.id for x in failed})[:6]))
        if missing:
            reasons.append(f"{len(missing)} source component(s) are missing from the target.")
        return "FAILED", reasons
    blocked = [x for x in req if x.result is R.BLOCKED]
    if blocked:
        return "BLOCKED", [f"{len(blocked)} required check(s) are BLOCKED: " + ", ".join(sorted({x.id for x in blocked})[:6])]
    notrun = [x for x in req if x.result is R.NOT_RUN]
    weak = [c for c in components if c.status in (S.altered, S.unverified, S.extra)]
    stage_gap = [s for s in ALL_STAGES if s not in stages_requested]
    if notrun or weak or stage_gap or not req:
        if notrun:
            reasons.append(f"{len(notrun)} required check(s) were NOT RUN: " + ", ".join(sorted({x.id for x in notrun})[:6]))
        if weak:
            reasons.append(f"{len(weak)} component(s) are altered, unverified or extra and have not been reviewed.")
        if stage_gap:
            reasons.append("Stages not requested: " + ", ".join(stage_gap) + ".")
        if not req:
            reasons.append("There was nothing to validate.")
        return "NOT_VALIDATED", reasons
    if not any(x.stage is Stage.runtime and x.result is R.PASS for x in req):
        return "NOT_VALIDATED", ["No runtime check passed: generated files and API answers are not evidence that the pipelines run correctly."]
    return "MIGRATION_VERIFIED", ["Every required check passed across static, API, deployment and runtime stages."]


def validate(store: ProjectStore, pid: str, *, stages: set[str], fab: Optional[FabricGateway] = None, workspace: Optional[str] = None,
             now: Optional[datetime] = None) -> ValidationReport:
    now = now or datetime.now(timezone.utc)
    inp = load_inputs(store, pid)
    c = static.Collector()
    if "static" in stages:
        c = static.run_static(inp)
    for name in inp.assisted:
        c.add("source_inventory.assisted_source", K.source_inventory, R.NOT_RUN,
              f"Pipeline '{name}' was converted from a reviewed model-assisted edit of its source, and is compared with that edit.",
              component=f"pipeline:{name}", required=False,
              evidence=["A person reviewed and accepted the edit; the original file in the repository differs from it.",
                        "This says what the comparison used. It is not evidence that the edit keeps the pipeline's behaviour: only a run compared with a baseline is."],
              remediation="Make the same change in the ADF source (and re-run discovery) so the repository and Fabric agree.")
    remote.api_and_deployment(inp, c, fab, workspace, "api" in stages, "deployment" in stages)
    remote.runtime(inp, c, store.project_dir(pid), "runtime" in stages, workspace)
    checks = c.checks
    comps = sorted(c.components.values(), key=lambda x: x.id)
    by_status: dict[str, int] = {}
    for x in comps:
        by_status[x.status.value] = by_status.get(x.status.value, 0) + 1
    tgt_count = sum(1 for x in comps if x.status not in (S.missing,))
    status, reasons = overall(checks, comps, stages)
    return ValidationReport(
        project_id=pid, created_at=now,
        scope={"stages_requested": ",".join(sorted(stages)), "workspace": workspace or "(none)",
               "source": "unreadable" if inp.src.root is None else "read", "runtime_evidence": "requested" if "runtime" in stages else "not requested"},
        stages=[_stage_summary(s, checks) for s in Stage], checks=checks, components=comps,
        inventory=InventoryCounts(source_components=sum(1 for x in comps if x.status is not S.extra), target_components=tgt_count, by_status=dict(sorted(by_status.items()))),
        overall=status, overall_reasons=reasons, full_success_claimed=status == "MIGRATION_VERIFIED")


# =====================================================================================================================
# one record, each part filled in where it happens (2026-11-11): the Deploy step reads the workspace back (api + deployment), real runs
# record the runtime stage, the Validate step the static stage. The verdict is decided over all of them, and a read-back counts only
# while it is current: same workspace, the generated files unchanged, no deploy after it.
# =====================================================================================================================

READBACK = ("api", "deployment")


def conversion_fingerprint(store: ProjectStore, pid: str) -> str:
    """A hash of every generated pipeline file: a read-back of an earlier conversion says nothing about the current one."""
    import hashlib

    h = hashlib.sha256()
    base = store.conversion_dir(pid) / "pipelines"
    for f in sorted(base.glob("*/pipeline-content.json")) if base.is_dir() else []:
        h.update(f.parent.name.encode("utf-8"))
        h.update(f.read_bytes())
    return h.hexdigest()[:16]


def readback_current(store: ProjectStore, pid: str, scope: dict[str, str], workspace: Optional[str]) -> Optional[str]:
    """None when the saved read-back still describes the workspace; otherwise why it does not (shown as a neutral note, never as a failure)."""
    from adf2fabric.agent.deployment import record as deploy_record

    at = scope.get("readback_at")
    if not at:
        return "Nothing has been read back from Fabric yet: it is read back on the Deploy step, right after a deploy."
    if workspace and scope.get("readback_workspace") and scope["readback_workspace"].lower() != workspace.lower():
        return "The last read-back was of another workspace. Deploy to this workspace to read it back."
    if scope.get("readback_conversion") != conversion_fingerprint(store, pid):
        return "The pipelines were converted again after the last read-back. Deploy them to read the workspace back."
    last = (deploy_record.load(store.project_dir(pid)).get("last_apply") or {}).get("at")
    try:
        if last and float(last) > datetime.fromisoformat(at).timestamp() + 1:
            return "A deploy ran after the last read-back. Deploy again to read the workspace back."
    except ValueError:
        return "The read-back time is unreadable. Deploy again to read the workspace back."
    return None


def record(store: ProjectStore, pid: str, *, readback: bool = False, fab: Optional[FabricGateway] = None, workspace: Optional[str] = None,
           now: Optional[datetime] = None) -> ValidationReport:
    """Validate and save. Static and runtime are always worked out again from the project's own files and run records (nothing is read from
    Fabric for them). With ``readback`` the api and deployment stages read the workspace now; without it the last read-back is kept only
    while ``readback_current`` says it still describes the workspace, and otherwise those stages are left out of the record."""
    now = now or datetime.now(timezone.utc)
    stages = {"static", "runtime"} | (set(READBACK) if readback else set())
    rep = validate(store, pid, stages=stages, fab=fab, workspace=workspace, now=now)
    scope = dict(rep.scope)
    checks = [c for c in rep.checks if not (not readback and c.stage.value in READBACK)]
    comps = {c.id: c for c in rep.components}
    if readback:
        scope.update(readback_at=now.isoformat(), readback_workspace=workspace or "", readback_conversion=conversion_fingerprint(store, pid))
    else:
        prev = _optional(lambda: store.load_validation_report(pid)) if store.validation_path(pid).exists() else None
        for k in ("readback_at", "readback_workspace", "readback_conversion"):  # kept even when out of date, so the note can say why
            if prev is not None and prev.scope.get(k):
                scope[k] = prev.scope[k]
        if prev is not None and readback_current(store, pid, prev.scope, workspace) is None:
            checks += [c for c in prev.checks if c.stage.value in READBACK]
            for c in prev.components:  # what only the read-back can say about a pipeline: not deployed, or deployed differently
                if c.note in ("not deployed", "deployed definition differs from the generated file", "deployed item differs from the generated file",
                              "deployed item changed in Fabric (explained)"):
                    comps[c.id] = c
            stages |= set(READBACK)
    components = sorted(comps.values(), key=lambda x: x.id)
    by_status: dict[str, int] = {}
    for x in components:
        by_status[x.status.value] = by_status.get(x.status.value, 0) + 1
    status, reasons = overall(checks, components, stages)
    if not set(READBACK) <= stages:  # say what to do, not that a stage "was not requested"
        why = readback_current(store, pid, scope, workspace) or "Nothing has been read back from Fabric yet."
        reasons = [r for r in reasons if not r.startswith("Stages not requested")] + [why]
    scope["stages_requested"] = ",".join(sorted(stages))
    out = rep.model_copy(update=dict(
        scope=scope, checks=checks, components=components, stages=[_stage_summary(s, checks) for s in Stage],
        inventory=InventoryCounts(source_components=sum(1 for x in components if x.status is not S.extra),
                                  target_components=sum(1 for x in components if x.status is not S.missing), by_status=dict(sorted(by_status.items()))),
        overall=status, overall_reasons=reasons, full_success_claimed=status == "MIGRATION_VERIFIED"))
    store.save_validation_report(pid, out)
    from adf2fabric.agent.validation.report import render

    (store.project_dir(pid) / "validation" / "report.md").write_text(render(out), encoding="utf-8")
    return out
