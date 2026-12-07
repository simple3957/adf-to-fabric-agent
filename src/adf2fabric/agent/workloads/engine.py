"""The workload migration and compatibility assessment engine.

``build_manifest`` turns the compute inventory (the compute plan built from semantic discovery) into one manifest entry per
distinct Spark workload: it resolves the environment the workload ran in, retrieves its code only as far as the caller is
authorised, analyzes it, classifies it, and (when asked to generate) writes the Fabric artifact and checks it statically.

Nothing here talks to Fabric. Generating an artifact is not deploying it, and deploying it is not running it: those are
separate steps, and only a recorded Fabric run may set ``execution.status``.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import urlparse

from adf2fabric.agent.conversion.compute_plan import (ComputeSources, build_compute_plan,
                                                      suggest_runtime)
from adf2fabric.agent.dependencies.access import TokenSource
from adf2fabric.agent.deployment import sjd_deploy
from adf2fabric.agent.deployment.fabric_deploy import DeployError
from adf2fabric.agent.discovery.adf_semantic.pipeline_analysis import walk
from adf2fabric.agent.workloads import analyzer, databricks_jobs, dataflow, environments, notebook_format, ssis, transform, usql
from adf2fabric.agent.workloads.source import Code, SourceResolver
from adf2fabric.project.compute import ComputeUse
from adf2fabric.project.discovery import AdfActivity, AdfSemanticDiscovery
from adf2fabric.project.store import ProjectStore
from adf2fabric.project.workloads import (AlternativeOption, Classification as K, CodeSource, CodeStatus as C, ExecutionEnvironment,
                                          Finding, FindingCategory as F, GeneratedArtifact, LibraryResolution, OutputContract, ParameterContract, RequiredResource, Rewrite, Severity as S,
                                          StaticCheck, WorkloadEntry, WorkloadKind as W, WorkloadManifest, WorkloadSummary)

# Where a notebook's exit value is in the Fabric pipeline activity output, and whether a live run confirmed it.
FABRIC_EXIT_PROPERTY = "output.result.exitValue"
FABRIC_EXIT_PROPERTY_VERIFIED = True  # confirmed by a live run on 2026-10-22: activityRun output.result.exitValue held the exit string
_ANALYZABLE = {C.retrieved, C.cached, C.in_project, C.supplied}
_UNSAFE = re.compile(r"[^A-Za-z0-9_.-]+")


@dataclass
class Options:
    compute_sources: Optional[str] = None
    tokens: TokenSource = field(default_factory=TokenSource)
    fetch: bool = False  # retrieve code from the source platform (needs a credential)
    local_files: dict[str, str] = field(default_factory=dict)  # source path -> local file with its code
    artifacts: dict[str, str] = field(default_factory=dict)  # source file / main class -> uploaded abfss:// URI
    secret_map: dict[str, str] = field(default_factory=dict)  # Databricks secret scope -> Key Vault URL
    lakehouse_id: Optional[str] = None  # default lakehouse for generated Spark job definitions
    pipelines: Optional[set[str]] = None  # lower-case names; None = all
    generate: bool = False  # write Fabric artifacts (explicit opt-in)
    client_factory: Optional[Callable[[str, str], Any]] = None
    storage_routes: Optional[Any] = None  # agent.storage.routes.Routes: rewrite literal ADLS paths to their OneLake shortcut (opt-in)


# =====================================================================================================================
# discovering the workloads
# =====================================================================================================================


def _text(v: Any) -> Optional[str]:
    return v if isinstance(v, str) else None


def _ref(v: Any) -> Optional[str]:
    return v.get("referenceName") if isinstance(v, dict) and isinstance(v.get("referenceName"), str) else None


def _slug(text: str) -> str:
    return _UNSAFE.sub("_", text).strip("_") or "workload"


@dataclass
class _Spec:
    id: str
    kind: W
    name: str
    source_item: str
    activity: AdfActivity
    pipeline: str
    used_by: list[str] = field(default_factory=list)
    passed: list[str] = field(default_factory=list)  # parameter names the pipeline passes (values never read)
    args: list[str] = field(default_factory=list)  # job arguments (Python / JAR), as literals only
    libraries: list[dict] = field(default_factory=list)
    compute_id: str = ""
    notebook_path: Optional[str] = None  # a notebook task of a Databricks job: the path the job runs (the activity holds only a job id)
    job_code: Optional[CodeSource] = None  # a Databricks job entry: how its definition was obtained
    job_reasons: list[str] = field(default_factory=list)  # a Databricks job entry: why Fabric notebooks cannot run it
    python_file: bool = False  # a Python file task of a Databricks job: its code becomes a notebook, sys.argv[N] -> argv_N
    dbfs_file: bool = False  # a Databricks Python activity's file: read from DBFS (a job's Python file task is a workspace file)
    environment: Optional[str] = None  # a job task: the job environment ("<job id>:<key>") whose libraries it uses
    environment_libraries: list[str] = field(default_factory=list)  # that environment's dependencies, as written
    main_file: Optional[str] = None  # an HDInsight Spark job: the abfss URI of its main file (rootPath + entryFilePath on its storage)
    main_class: Optional[str] = None  # an HDInsight Spark job: className (JVM jobs)
    file_reason: str = ""  # an HDInsight Spark job: why the main file's URI is not known
    script_ls: Optional[str] = None  # a U-SQL activity: the linked service (ADLS Gen2) that holds its script
    script_params: list[str] = field(default_factory=list)  # a U-SQL activity: the parameters it passes
    location_type: str = ""  # an SSIS activity: packageLocation type (SSISDB | File | InlinePackage | PackageStore)


def _literal_args(raw: Any) -> tuple[list[str], bool]:
    """(the literal string arguments, whether any argument is an expression)."""
    out, dynamic = [], False
    for x in raw if isinstance(raw, list) else []:
        if isinstance(x, str):
            out.append(x)
        else:
            dynamic = True
    return out, dynamic


def hdinsight_main_file(d: AdfSemanticDiscovery, a: AdfActivity) -> tuple[Optional[str], str]:
    """(the abfss URI of an HDInsight Spark activity's main file, why not). ADF: ``rootPath`` is "<container>/<folder>" in the storage
    of ``sparkJobLinkedService`` and ``entryFilePath`` is relative to it. Only an ADLS Gen2 (AzureBlobFS) storage gives a dfs URI that a
    Fabric Spark job definition can reference; a Blob storage account may not have a hierarchical namespace, so that is not assumed."""
    raw = a.raw_properties
    root, entry = _text(raw.get("rootPath")), _text(raw.get("entryFilePath"))
    if not root or not entry:
        return None, "rootPath or entryFilePath is missing or an expression"
    ls_name = _ref(raw.get("sparkJobLinkedService"))
    if not ls_name:
        return None, "it names no sparkJobLinkedService, and the cluster's own storage is not part of the ADF source"
    ls = next((x for x in d.linked_services if x.name.lower() == ls_name.lower()), None)
    if ls is None:
        return None, f"linked service '{ls_name}' is not in the source"
    host = urlparse(ls.endpoint or "").hostname or ""
    if (ls.type or "") != "AzureBlobFS" or not host.endswith(".dfs.core.windows.net"):
        return None, f"linked service '{ls_name}' ({ls.type}) is not an ADLS Gen2 account with a literal URL"
    container, _, folder = root.strip("/").partition("/")
    path = "/".join(x for x in (folder.strip("/"), entry.strip("/")) if x)
    return f"abfss://{container}@{host}/{path}", ""


def _workspace_host(d: AdfSemanticDiscovery, ls_name: Optional[str]) -> Optional[str]:
    """The Databricks workspace host a linked service names (None when it does not, or names it by expression)."""
    ls = next((x for x in d.linked_services if x.name.lower() == (ls_name or "").lower()), None)
    raw_ws = ls.compute.workspace if ls is not None and ls.compute is not None else None
    if not raw_ws or "@" in raw_ws:
        return None
    return urlparse(raw_ws if "://" in raw_ws else f"https://{raw_ws}").hostname or None


JobReader = Callable[[Optional[str], Optional[str]], "tuple[Optional[dict], CodeSource]"]


def _job_specs(p: Any, a: AdfActivity, d: AdfSemanticDiscovery, read_job: Optional[JobReader], cid: str) -> list[_Spec]:
    """A DatabricksJob activity: one notebook workload per task when Fabric notebooks can run the job, else one job entry with why."""
    raw = a.raw_properties
    job_id = databricks_jobs.job_id_of(raw)
    item = f"job {job_id}" if job_id else f"(dynamic: {p.name}/{a.name})"
    if read_job is not None:
        struct, src = read_job(_workspace_host(d, a.linked_service_refs[0] if a.linked_service_refs else None), job_id)
    else:
        struct, src = None, CodeSource(status=C.not_requested, location=item)
    reasons: list[str] = []
    if struct is not None:
        shape = databricks_jobs.fabric_shape(struct, raw.get("jobParameters"))
        if not shape.reasons:
            out = []
            for t in shape.tasks:
                path = databricks_jobs.code_path(t)
                runs_in = databricks_jobs.task_activity_name(a.name, t["key"], len(shape.tasks) == 1)
                out.append(_Spec(f"{W.databricks_notebook.value}:{path.lower()}", W.databricks_notebook,
                                 databricks_jobs.notebook_name(path) or t["key"], path, a, p.name, used_by=[f"{p.name}/{runs_in}"],
                                 # what the task is given explicitly; job parameters reach every notebook task whether it reads them or not
                                 passed=sorted(n for n in shape.parameters.get(t["key"], {}) if n not in shape.job_parameters),
                                 libraries=[], compute_id=cid, notebook_path=path,
                                 python_file=t.get("kind") == "spark_python"))
                deps = (struct.get("environments") or {}).get(t.get("environment_key") or "", [])
                if deps:
                    out[-1].environment = environments.env_id(struct.get("job_id") or job_id or "", t["environment_key"])
                    out[-1].environment_libraries = list(deps)
            return out
        reasons = shape.reasons
    name = (struct or {}).get("name") or item
    return [_Spec(f"{W.databricks_job.value}:{item.lower()}", W.databricks_job, name, item, a, p.name, used_by=[f"{p.name}/{a.name}"],
                  compute_id=cid, job_code=src, job_reasons=reasons)]


def _specs(d: AdfSemanticDiscovery, plan: Any, selected: Optional[set[str]], read_job: Optional[JobReader] = None) -> list[_Spec]:
    cid_of = {(t.pipeline, t.activity): t.source_compute_id for t in plan.targets}
    specs: dict[str, _Spec] = {}
    for p in sorted(d.pipelines, key=lambda x: x.name.lower()):
        if selected is not None and p.name.lower() not in selected:
            continue
        for a in walk(p.activities):
            raw = a.raw_properties
            t = a.type
            if t == "ExecuteDataFlow":  # a mapping data flow runs as the Fabric notebook it is translated into
                df = _ref(raw.get("dataflow"))
                if df:
                    wid = f"{W.adf_dataflow.value}:{df.lower()}"
                    spec = specs.setdefault(wid, _Spec(wid, W.adf_dataflow, df, df, a, p.name))
                    spec.used_by.append(f"{p.name}/{a.name}")
                continue
            if t == "DataLakeAnalyticsU-SQL":  # the script runs as the Fabric notebook it is translated into (agent/workloads/usql.py)
                path = _text(raw.get("scriptPath"))
                item = path or f"(dynamic: {p.name}/{a.name})"
                name = databricks_jobs.notebook_name(path) if path else a.name
                wid = f"{W.adf_usql.value}:{item.lower()}"
                spec = specs.setdefault(wid, _Spec(wid, W.adf_usql, re.sub(r"\.usql$", "", name or a.name, flags=re.I), item, a, p.name,
                                                   script_ls=_ref(raw.get("scriptLinkedService"))))
                spec.used_by.append(f"{p.name}/{a.name}")
                spec.script_params = sorted(set(spec.script_params) | (set(raw["parameters"]) if isinstance(raw.get("parameters"), dict) else set()))
                continue
            if t == "ExecuteSSISPackage":  # the package runs as the Fabric notebook it is translated into (agent/workloads/ssis.py)
                ltype, path = ssis.package_location(raw)
                inline = ltype == "InlinePackage" or path.lstrip().startswith("<")
                item = f"inline:{p.name}/{a.name}" if inline else (path or f"(dynamic: {p.name}/{a.name})")
                base = re.split(r"[\\/]", item)[-1] if not inline else a.name
                name = re.sub(r"\.dtsx$", "", base or a.name, flags=re.I)
                wid = f"{W.adf_ssis.value}:{item.lower()}"
                spec = specs.setdefault(wid, _Spec(wid, W.adf_ssis, name, item, a, p.name, location_type=ltype))
                spec.used_by.append(f"{p.name}/{a.name}")
                over = [str(k) for k in (raw.get("propertyOverrides") or {})] if isinstance(raw.get("propertyOverrides"), dict) else []
                names = [str(k) for key in ("packageParameters", "projectParameters") for k in (raw.get(key) or {})]
                spec.script_params = sorted(set(spec.script_params) | set(names) | set(over))
                continue
            if t == "ExecuteWranglingDataflow":  # a wrangling data flow runs as the Dataflow Gen2 generated from its Power Query script
                df = _ref(raw.get("dataflow"))
                if df:
                    wid = f"{W.adf_wrangling.value}:{df.lower()}"
                    spec = specs.setdefault(wid, _Spec(wid, W.adf_wrangling, df, df, a, p.name))
                    spec.used_by.append(f"{p.name}/{a.name}")
                continue
            if t == "DatabricksJob":
                for js in _job_specs(p, a, d, read_job, cid_of.get((p.name, a.name), "")):
                    spec = specs.setdefault(js.id, js)
                    if spec is not js:
                        spec.used_by += [u for u in js.used_by if u not in spec.used_by]
                continue
            if t == "DatabricksNotebook":
                path = _text(raw.get("notebookPath"))
                item = path if path is not None else f"(dynamic: {p.name}/{a.name})"
                kind, name = W.databricks_notebook, (path or a.name).rstrip("/").rsplit("/", 1)[-1] or a.name
                passed = sorted(raw["baseParameters"]) if isinstance(raw.get("baseParameters"), dict) else []
                args: list[str] = []
            elif t == "DatabricksSparkPython":  # the file becomes a Fabric notebook (sys.argv[N] -> argv_N), like a job's Python file task
                path = _text(raw.get("pythonFile"))
                item = path if path is not None else f"(dynamic: {p.name}/{a.name})"
                wid = f"{W.databricks_notebook.value}:{item.lower()}"
                spec = specs.setdefault(wid, _Spec(wid, W.databricks_notebook, databricks_jobs.notebook_name(path) or a.name, item, a, p.name,
                                                   compute_id=cid_of.get((p.name, a.name), ""), notebook_path=path, python_file=True,
                                                   dbfs_file=True))
                spec.used_by.append(f"{p.name}/{a.name}")
                for i, _v in enumerate(raw.get("parameters") or []):
                    if f"argv_{i + 1}" not in spec.passed:
                        spec.passed.append(f"argv_{i + 1}")
                continue
            elif t == "DatabricksSparkJar":
                item = _text(raw.get("mainClassName")) or f"(dynamic: {p.name}/{a.name})"
                kind, name = W.databricks_jar, item.rsplit(".", 1)[-1]
                passed, args = [], _literal_args(raw.get("parameters"))[0]
            elif t == "SynapseNotebook":
                item = _ref(raw.get("notebook")) or f"(dynamic: {p.name}/{a.name})"
                kind, name = W.synapse_notebook, item
                params = raw.get("parameters")
                passed, args = (sorted(params) if isinstance(params, dict) else []), []
            elif t == "SparkJob":
                item = _ref(raw.get("sparkJob")) or f"(dynamic: {p.name}/{a.name})"
                kind, name = W.synapse_spark_job, item
                passed, args = [], _literal_args(raw.get("args"))[0]
            elif t == "HDInsightSpark":
                uri, why = hdinsight_main_file(d, a)
                item = uri or f"(unresolved: {p.name}/{a.name})"
                name = (_text(raw.get("entryFilePath")) or a.name).rstrip("/").rsplit("/", 1)[-1].rsplit(".", 1)[0] or a.name
                wid = f"{W.hdinsight_spark.value}:{item.lower()}"
                spec = specs.setdefault(wid, _Spec(wid, W.hdinsight_spark, name, item, a, p.name, args=_literal_args(raw.get("arguments"))[0],
                                                   compute_id=cid_of.get((p.name, a.name), ""), main_file=uri,
                                                   main_class=_text(raw.get("className")), file_reason=why))
                spec.used_by.append(f"{p.name}/{a.name}")
                continue
            else:
                continue
            wid = f"{kind.value}:{item.lower()}"
            spec = specs.get(wid)
            if spec is None:
                libs = raw.get("libraries") if isinstance(raw.get("libraries"), list) else []
                spec = specs[wid] = _Spec(wid, kind, name, item, a, p.name, passed=list(passed), args=args,
                                          libraries=[x for x in libs if isinstance(x, dict)],
                                          compute_id=cid_of.get((p.name, a.name), ""))
            spec.used_by.append(f"{p.name}/{a.name}")
            for x in passed:
                if x not in spec.passed:
                    spec.passed.append(x)
    return sorted(specs.values(), key=lambda s: s.id)


# =====================================================================================================================
# the execution environment
# =====================================================================================================================


def _environment(spec: _Spec, d: AdfSemanticDiscovery, plan: Any) -> ExecutionEnvironment:
    if spec.kind is W.adf_dataflow:  # ADF's own Spark runs a data flow; in Fabric it is a notebook on the workspace's runtime
        return ExecutionEnvironment(platform="adf_dataflow")
    if spec.kind is W.adf_usql:  # Azure Data Lake Analytics ran it; in Fabric it is a notebook on the workspace's runtime
        return ExecutionEnvironment(platform="adf_usql")
    if spec.kind is W.adf_ssis:  # the Azure-SSIS integration runtime ran it; in Fabric it is a notebook on the workspace's runtime
        return ExecutionEnvironment(platform="adf_ssis")
    if spec.kind is W.adf_wrangling:  # Power Query: in Fabric a Dataflow Gen2
        return ExecutionEnvironment(platform="adf_wrangling")
    use: Optional[ComputeUse] = next((u for u in plan.inventory if u.id == spec.compute_id), None)
    platform = "databricks" if spec.kind.value.startswith("databricks") else ("hdinsight" if spec.kind is W.hdinsight_spark else "synapse")
    env = ExecutionEnvironment(platform=platform)
    if use is None:
        env.gaps.append("The compute this workload runs on could not be resolved from the source.")
        return env
    env.source_ref, env.mode, env.runtime_version, env.spark_version = use.source_ref, use.mode, use.runtime_version, use.spark_version
    env.node_type, env.max_workers, env.sizing_known = use.node_type, use.max_workers, use.sizing_known
    env.spark_conf, env.libraries = sorted(use.spark_conf), list(use.libraries)
    if platform == "databricks":
        ls = next((x for x in d.linked_services if x.name.lower() == use.source_ref.lower()), None)
        raw_ws = ls.compute.workspace if ls is not None and ls.compute is not None else None
        env.workspace = (urlparse(raw_ws if "://" in raw_ws else f"https://{raw_ws}").hostname or None) if raw_ws and "@" not in raw_ws else None
        if not env.workspace:
            env.gaps.append("The Databricks workspace host is not in the linked service.")
    if not use.sizing_known:
        env.gaps.append("The compute size is not known from the source" + (": supply --compute-sources." if use.sizing_source == "not_available" else "."))
    if not use.runtime_version:
        env.gaps.append("The source runtime version is not known, so runtime differences cannot be assessed.")
    env.fabric_runtime = suggest_runtime(use.spark_version)[0]
    for g in plan.gaps:
        if g.compute_id == use.id and g.message not in env.gaps:
            env.gaps.append(g.message)
    return env


# =====================================================================================================================
# libraries, parameters, outputs
# =====================================================================================================================


def _library_items(raw: list[dict]) -> list[tuple[str, str, str]]:
    """(name, kind, origin) for the libraries an activity declares."""
    out = []
    for lib in raw:
        for kind, val in lib.items():
            if kind in ("pypi", "cran") and isinstance(val, dict) and isinstance(val.get("package"), str):
                out.append((val["package"], kind, "activity"))
            elif kind == "maven" and isinstance(val, dict) and isinstance(val.get("coordinates"), str):
                out.append((val["coordinates"], "maven", "activity"))
            elif kind in ("jar", "whl", "egg", "requirements") and isinstance(val, str):
                out.append((val, kind, "activity"))
    return out


def _resolve_libraries(spec: _Spec, an: Optional[analyzer.Analysis], env: ExecutionEnvironment) -> list[LibraryResolution]:
    out: list[LibraryResolution] = []
    seen: set[tuple[str, str]] = set()

    def add(name: str, kind: str, origin: str, decision: str, note: str = "") -> None:
        if (name, origin) not in seen:
            seen.add((name, origin))
            out.append(LibraryResolution(name=name, origin=origin, kind=kind, decision=decision, note=note))

    for name, kind, origin in _library_items(spec.libraries):
        if kind == "pypi":
            add(name, "pypi", origin, "environment_public_library",
                "Add it to the Fabric Environment's public libraries. Compatibility with the chosen runtime's Python version is not checked here.")
        elif kind == "maven":
            add(name, "maven", origin, "needs_review", "Fabric Environments are documented for public (PyPI/conda) libraries and uploaded custom libraries; "
                "download the JAR from Maven and upload it as a custom library, then confirm its Scala version matches the runtime.")
        elif kind in ("jar", "whl", "egg"):
            add(name, kind, origin, "environment_custom_library", "The file lives in DBFS, which Fabric cannot read: upload it to the Environment as a custom library.")
        else:
            add(name, kind, origin, "needs_review", "Not a library type this tool resolves for Fabric.")
    for dep in spec.environment_libraries:  # the job environment's: they go to the Fabric Environment generated for it (environments.py)
        kind = databricks_jobs.dependency_kind(dep)
        add(dep, "pypi" if kind == "public" else "whl" if kind == "custom" else "local_file", "job_definition",
            "in_generated_environment" if kind else "needs_review",
            f"Installed by the Fabric Environment generated for job environment {spec.environment} (approved on its own)." if kind else
            "Not a PyPI requirement or a workspace .whl: not migrated.")
    for lib in env.libraries:  # cluster-level libraries
        if (lib, "activity") not in seen and not any(l.name == lib for l in out):
            add(lib, "pypi", "cluster", "needs_review", "Installed on the source cluster; decide whether the Fabric Environment needs it.")
    if an is not None:
        for req in an.pip_requirements:
            add(req, "pypi", "pip_magic", "environment_public_library", "Installed inline with %pip; works per session in Fabric, or move it to the Environment.")
        provided = {_dist(d) for d in spec.environment_libraries}
        for mod in analyzer.third_party_imports(an.imports):
            if _dist(mod) in provided:
                continue  # installed by the generated Environment
            add(mod, "pypi", "import", "needs_review", "Imported by the code. Confirm it is in the Fabric runtime's library list, or add it to the Environment.")
        for mod in sorted({i for i in an.imports if i in ("dlt", "dbruntime", "dbutils")}):
            add(mod, "databricks_only", "import", "not_available_in_fabric", "Exists only on Databricks clusters.")
    return sorted(out, key=lambda l: (l.origin, l.name))


def _dist(text: str) -> str:
    """The distribution a requirement, a wheel file or an import names, normalised (humanize==4.9.0 / my_lib-0.1.0-py3-none-any.whl /
    my_lib -> humanize / my-lib). An import name that differs from its distribution's name is not matched (it stays for review)."""
    base = text.strip().rsplit("/", 1)[-1]
    base = re.split(r"[=<>!~\[ ]", base, maxsplit=1)[0]
    if base.lower().endswith(".whl"):
        base = base.split("-", 1)[0]
    return re.sub(r"[-_.]+", "-", base).lower()


def _parameters(spec: _Spec, an: Optional[analyzer.Analysis], tr: Optional[transform.Transformed]) -> list[ParameterContract]:
    names = list(spec.passed)
    declared = dict(an.widgets) if an is not None else {}
    for n in (tr.source_parameters if tr else ()):
        declared.setdefault(n, "")
    names += [w for w in declared if w not in names]
    in_cell = {n for n, _ in (tr.parameters if tr else [])}
    out = []
    for n in sorted(names):
        passed = n in spec.passed
        code_declares = n in declared
        mapped = n in in_cell
        note = ""
        if passed and an is not None and not code_declares:
            note = "The pipeline passes it but the code never reads it as a widget."
        elif code_declares and not mapped:
            note = "The code reads it, but it could not be turned into a parameter-cell variable (name clash or computed name)."
        out.append(ParameterContract(name=n, passed_by_pipeline=passed, declared_in_code=code_declares,
                                     has_default=declared.get(n) is not None, mapped=mapped, note=note))
    return out


def _outputs(spec: _Spec, d: AdfSemanticDiscovery) -> list[OutputContract]:
    out: list[OutputContract] = []
    for user in spec.used_by:
        pn, an_ = user.split("/", 1)
        p = next((x for x in d.pipelines if x.name == pn), None)
        if p is None:
            continue
        for a in walk(p.activities):
            for e in a.expressions:
                for r in e.references:
                    if r.kind == "activity_output" and (r.name or "").lower() == an_.lower():
                        path = r.path or ""
                        is_run_output = ".runoutput" in path.lower()
                        out.append(OutputContract(
                            consumer=f"{pn}/{a.name}", source_property=f"activity('{an_}'){path}",
                            fabric_property=(FABRIC_EXIT_PROPERTY if is_run_output and spec.kind is W.databricks_notebook else None),
                            action=("Rewrite the expression to read the notebook exit value from "
                                    f"activity('{an_}').{FABRIC_EXIT_PROPERTY}" + ("" if FABRIC_EXIT_PROPERTY_VERIFIED else
                                                                                   " (this path is not yet confirmed by a live run)") + ".")
                            if is_run_output and spec.kind is W.databricks_notebook else
                            f"The Fabric activity output has no documented '{path or '.output'}' equivalent: review this expression."))
    uniq: dict[tuple, OutputContract] = {(o.consumer, o.source_property): o for o in out}
    return [uniq[k] for k in sorted(uniq)]


# =====================================================================================================================
# alternatives
# =====================================================================================================================

_ALTERNATIVES: dict[str, AlternativeOption] = {
    "delta_live_tables": AlternativeOption(
        summary="Rewrite the pipeline as Fabric notebooks: Structured Streaming or batch reads, Delta MERGE/overwrite writes, orchestrated by a Fabric pipeline.",
        limitations=["Declarative expectations, automatic dependency ordering and the DLT event log are not reproduced.", "Each table needs explicit write logic and a trigger."]),
    "auto_loader": AlternativeOption(
        summary="Use Structured Streaming's file source with a checkpoint location, or trigger a batch notebook from a storage event / schedule.",
        limitations=["Auto Loader's schema inference/evolution and file-notification mode are not available.", "Listing very large folders is slower than Auto Loader's incremental listing."]),
    "task_values": AlternativeOption(
        summary="Return the value with notebookutils.notebook.exit(value) and read it from the pipeline activity output.",
        limitations=["Only one string value is returned per run; structured values must be serialised (for example JSON)."]),
    "synapsesql": AlternativeOption(
        summary="Copy the dedicated pool's tables into a lakehouse (a pipeline Copy activity) and read them as Delta.",
        limitations=["The data is copied, so it can drift from the source until the copy is scheduled.", "The Fabric connector is user-identity only."]),
    "adls_gen1_path": AlternativeOption(summary="Move the data to ADLS Gen2 (or OneLake) and change the path.", limitations=["Requires a data migration first."]),
    "databricks_ml_service": AlternativeOption(
        summary="Keep this notebook on Azure Databricks (the existing default): the Fabric pipeline's Azure Databricks activity calls it.",
        limitations=["The workload keeps running on, and being billed by, Databricks."]),
    "dotnet_for_spark": AlternativeOption(
        summary="Port the code to PySpark or Scala (a rewrite, not a conversion).", limitations=["No automated translation exists; behaviour must be re-tested."]),
}
_KEEP_ON_SOURCE = AlternativeOption(
    summary="Keep running it where it is: the converted pipeline calls Azure Databricks (reuse_externally) as it does today.",
    limitations=["No Fabric compute is used for this workload; Databricks keeps billing it."])


# =====================================================================================================================
# classification
# =====================================================================================================================


_MISSING_INPUT = {"incomplete_definition", "unreadable_notebook", "usql_script_unavailable", "usql_storage_unknown", "ssis_package_unavailable",
                  "ssis_package_unreadable"}  # blocker findings that mean "supply the input", not "no equivalent"


def _classify(entry: WorkloadEntry, an: Optional[analyzer.Analysis]) -> tuple[K, list[str]]:
    f = entry.findings
    blockers = [x for x in f if x.severity is S.blocker and x.code not in _MISSING_INPUT]
    if blockers:
        return K.unsupported, [f"{b.message}" for b in blockers[:3]]
    missing = [x for x in f if x.code in _MISSING_INPUT]
    if missing:
        return K.blocked, [m.message for m in missing[:3]]
    if entry.code.status not in _ANALYZABLE:
        if entry.code.status is C.binary:
            return (K.blocked if "jar_not_uploaded" in {x.code for x in f} else K.convertible_with_changes,
                    ["Compiled code cannot be scanned; it needs a Spark job definition pointing at an uploaded JAR."])
        if entry.kind in (W.synapse_spark_job, W.hdinsight_spark) and entry.code.status is C.unsupported_location:
            return K.convertible_with_changes, ["The job's code sits in storage and was not read; the Spark job definition can still reference it."]
        return K.blocked, [f"The code is not available ({entry.code.status.value}): {entry.code.detail or 'no detail'}".strip()]
    alts = [x for x in f if x.severity is S.alternative]
    if alts:
        return K.requires_alternative, sorted({x.message for x in alts})[:3]
    changes = [x for x in f if x.severity is S.change]
    if changes or entry.rewrites or any(l.decision in ("environment_custom_library", "not_available_in_fabric") for l in entry.libraries):
        return K.convertible_with_changes, [f"{len(changes)} construct(s) need a change" + (f", {sum(r.count for r in entry.rewrites)} rewritten automatically." if entry.rewrites else ".")]
    return K.directly_convertible, ["No construct needs a change; review items still apply."]


# =====================================================================================================================
# per-kind assessment
# =====================================================================================================================


def _finding(code: str, cat: F, sev: S, message: str, action: str = "", construct: str = "") -> Finding:
    return Finding(code=code, category=cat, severity=sev, message=message, construct=construct, action=action)


def _runtime_findings(env: ExecutionEnvironment, is_jvm: bool) -> list[Finding]:
    out = []
    if env.spark_version and env.fabric_runtime:
        out.append(_finding("runtime_spark_version", F.runtime, S.info,
                            f"The source runs Apache Spark {env.spark_version}; the suggested Fabric runtime is {env.fabric_runtime}. "
                            "Spark behaviour differs between versions: run the workload's tests on the Fabric runtime."))
    elif not env.runtime_version:
        out.append(_finding("runtime_unknown", F.runtime, S.review, "The source runtime version is not known, so runtime differences cannot be assessed.",
                            "Supply the cluster details with --compute-sources."))
    if is_jvm:
        out.append(_finding("scala_version", F.runtime, S.review,
                            "A JAR is only compatible with the Scala/Java version it was built for. Fabric Runtime 1.3 has Scala 2.12.17 and Java 11; "
                            "Runtime 2.0 has Scala 2.13.16 and Java 21 (Microsoft's runtime table).", "Confirm which Scala version the JAR targets and pick the runtime that matches."))
    for k in env.spark_conf:
        if k.lower().startswith("spark.databricks."):
            out.append(_finding("cluster_databricks_conf", F.spark_config, S.info, f"The source cluster sets '{k}', a Databricks-only setting; it is not carried.", construct=k))
    return out


def _assess_notebook(spec: _Spec, code: Code, env: ExecutionEnvironment, opts: Options) -> tuple[Optional[analyzer.Analysis], Optional[transform.Transformed], list[Finding], Optional[list]]:
    """(analysis, transformed notebook, extra findings, parsed cells)."""
    if code.text is None:
        return None, None, [], None
    platform = env.platform
    try:
        if code.data is not None:
            cells, _ = notebook_format.parse_ipynb(code.data)
        else:
            cells, _ = notebook_format.load(code.text, code.filename or "notebook.py")
    except ValueError as exc:
        return None, None, [_finding("unreadable_notebook", F.source, S.blocker, f"The notebook source cannot be read: {exc}.")], None
    an = analyzer.analyze(cells, platform, argv=spec.python_file)
    tr = transform.transform(cells, an, platform, opts.secret_map, spec.passed)
    findings = list(an.findings)
    # mark what the generator fixed
    counts = {r.code: r.count for r in tr.rewrites}
    for fnd in findings:
        if fnd.code == "dbutils_secrets" and counts.get("secrets_get") and "dbutils_secrets" not in tr.unrewritten:
            fnd.rewritten, fnd.action = True, ""
        if fnd.code in ("databricks_spark_conf", "synapse_spark_conf") and counts.get("source_only_spark_conf"):
            fnd.rewritten, fnd.action = True, ""
    if opts.storage_routes:
        _route_storage(tr, findings, opts.storage_routes)
    # parameters read but not convertible
    ok = {n for n, _ in tr.parameters}
    for w in an.widgets:
        if w not in ok:
            findings.append(_finding("widget_not_convertible", F.contract, S.change, f"Widget '{w}' cannot become a parameter-cell variable "
                                     "(its name is not a plain identifier, or the code assigns the same name).", "Rename the variable and read the parameter by name.", w))
    if "dbutils_fs_mv_args" in tr.unrewritten:
        findings.append(_finding("dbutils_fs_mv_args", F.filesystem, S.change, "dbutils.fs.mv is called with a third argument; Fabric's mv(src, dest, create_path, overwrite) "
                                 "means something different, so it was not rewritten.", "Port the call by hand."))
    return an, tr, findings, cells


def _route_storage(tr: transform.Transformed, findings: list[Finding], routes: Any) -> None:
    """Rewrite literal ADLS paths in the generated cells to the OneLake shortcut the storage map planned for them."""
    total, locations = 0, set()
    for cell in tr.cells:
        if cell.get("cell_type") != "code":
            continue
        r = routes.rewrite("".join(cell["source"]))
        if r.routed:
            cell["source"] = r.text.splitlines(keepends=True)
            total += r.routed
            locations |= set(r.routed_locations)
    if not total:
        return
    tr.rewrites.append(Rewrite(code="storage_routed", count=total,
                               description=f"ADLS paths -> OneLake shortcut paths ({', '.join(sorted(locations))}); the shortcuts must exist before the notebook runs"))
    remaining = "\n".join("".join(c["source"]) for c in tr.cells if c.get("cell_type") == "code")
    for fnd in findings:
        m = re.match(r"^abfss?://([\w.-]+)@([\w-]+)$", fnd.construct or "") if fnd.code == "adls_direct_path" else None
        if not m or f"{m.group(2).lower()}/{m.group(1).lower()}" not in locations:
            continue
        # marked rewritten only when no direct reference to that location is left anywhere in the generated code
        still = re.search(rf"abfss?://{re.escape(m.group(1))}@{re.escape(m.group(2))}\.dfs\.core\.windows\.net", remaining, re.I)
        if not still:
            fnd.rewritten, fnd.action = True, "Create the OneLake shortcut (storage-map / create-shortcut) before running."


def _synapse_session(code: Code, env: ExecutionEnvironment) -> list[Finding]:
    out = []
    props = (code.data or {}).get("properties", {}) if isinstance(code.data, dict) else {}
    sess = props.get("sessionProperties") if isinstance(props.get("sessionProperties"), dict) else {}
    if sess:
        keys = ", ".join(sorted(sess))
        out.append(_finding("synapse_session_properties", F.spark_config, S.review,
                            f"The notebook sets session properties ({keys}). Fabric sizes sessions through the pool and Environment, or a %%configure cell as the first cell.",
                            "Reproduce the sizes in the Environment/pool the plan proposes."))
    pool = props.get("bigDataPool") if isinstance(props.get("bigDataPool"), dict) else {}
    if pool.get("referenceName"):
        env.source_ref = env.source_ref or str(pool["referenceName"])
    return out


def _assess_synapse_job(code: Code, spec: _Spec, opts: Options) -> tuple[list[Finding], dict]:
    """Findings and the resolved job properties of a Synapse Spark job definition."""
    props = (code.data or {}).get("properties", {}) if isinstance(code.data, dict) else {}
    jp = props.get("jobProperties") if isinstance(props.get("jobProperties"), dict) else {}
    findings: list[Finding] = []
    info = {"file": jp.get("file"), "className": jp.get("className"), "args": [a for a in jp.get("args", []) if isinstance(a, str)] if isinstance(jp.get("args"), list) else [],
            "jars": [j for j in jp.get("jars", []) if isinstance(j, str)] if isinstance(jp.get("jars"), list) else [],
            "pyFiles": [j for j in jp.get("pyFiles", []) if isinstance(j, str)] if isinstance(jp.get("pyFiles"), list) else [],
            "language": props.get("language")}
    if not jp.get("file"):
        findings.append(_finding("incomplete_definition", F.source, S.blocker, "The Spark job definition does not say what to run: it has no jobProperties.file in the source.",
                                 "Re-export the definition from Synapse (the file in the repository is incomplete)."))
    if str(props.get("language") or "").lower() in ("csharp", "dotnet", "dotnetspark"):
        findings.append(_finding("dotnet_for_spark", F.language, S.blocker, ".NET for Spark is not supported in Fabric Spark.", "Port the job to PySpark or Scala."))
    conf = jp.get("conf") if isinstance(jp.get("conf"), dict) else {}
    for k in sorted(conf):
        if k.lower().startswith(("spark.synapse.", "spark.storage.synapse.")):
            findings.append(_finding("synapse_spark_conf", F.spark_config, S.change, "A Synapse linked-service Spark setting; Microsoft documents it as removed in Fabric.", "Remove it.", k))
    if info["file"] and str(info["file"]).startswith(("abfss://", "wasbs://", "abfs://")):
        m = analyzer._RE_ABFSS.search(str(info["file"]))
        if m:
            findings.append(_finding("adls_direct_path", F.data_access, S.review, "The job's files are in ADLS; the identity that runs the job in Fabric needs access to the account.",
                                     "Grant the running identity data access.", f"abfss://{m.group(1)}@{m.group(2)}"))
    return findings, info


# =====================================================================================================================
# generation
# =====================================================================================================================


def _check(name: str, ok: bool, detail: str = "") -> StaticCheck:
    return StaticCheck(name=name, passed=ok, detail=detail)


def _notebook_checks(tr: transform.Transformed, entry: WorkloadEntry, ipynb: dict, an: analyzer.Analysis) -> list[StaticCheck]:
    import ast as _ast

    checks = []
    cells = ipynb["cells"]
    checks.append(_check("valid_ipynb", isinstance(cells, list) and ipynb.get("nbformat") == 4, f"{len(cells)} cells"))
    bad = []
    left = []
    for i, c in enumerate(cells):
        if c["cell_type"] != "code":
            continue
        src = "".join(c["source"])
        if src.lstrip().startswith(("%%", "%")):
            continue
        text = "\n".join("" if l.lstrip().startswith(("%", "!")) else l for l in src.split("\n"))
        try:
            _ast.parse(text)
        except SyntaxError as exc:
            bad.append(f"cell {i}: line {exc.lineno}")
        for ln, l in enumerate(text.split("\n"), 1):
            if re.search(r"\bdbutils\.", l) and not l.lstrip().startswith("#"):
                left.append(f"cell {i}:{ln}")
    if an.syntax_errors:
        checks.append(_check("python_syntax", False, "the source itself did not parse: not checked"))
    else:
        checks.append(_check("python_syntax", not bad, ", ".join(bad[:5])))
    checks.append(_check("no_databricks_utils_left", not left, ("still present at " + ", ".join(left[:5])) if left else ""))
    for p in entry.parameters:
        if p.mapped:
            checks.append(_check(f"parameter_declared:{p.name}", any(n == p.name for n, _ in tr.parameters), ""))
    if tr.parameters:
        tagged = [c for c in cells if c["cell_type"] == "code" and transform.PARAMETERS_TAG in c.get("metadata", {}).get("tags", [])]
        checks.append(_check("parameter_cell_tagged", len(tagged) == 1, "the 'parameters' tag was confirmed by a live Fabric run (2026-10-22)" if tagged else "no parameter cell"))
    size = len(json.dumps(ipynb))
    checks.append(_check("size_under_limit", size < 8 * 1024 * 1024, f"{size} bytes"))
    return checks


def _write(project_dir: Path, rel: str, content: bytes) -> tuple[str, str]:
    path = project_dir / rel
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return rel.replace("\\", "/"), hashlib.sha256(content).hexdigest()


# =====================================================================================================================
# the entry point
# =====================================================================================================================


_READ = {C.retrieved, C.cached, C.in_project, C.supplied}
# the code was not offered or not reachable this run; unlike dynamic / binary / incomplete, nothing says the source changed
_NOT_READ_THIS_RUN = {C.not_requested, C.missing_credential, C.denied, C.not_found, C.unreachable, C.error}


def build_manifest(store: ProjectStore, project_id: str, opts: Optional[Options] = None, now: Optional[datetime] = None) -> WorkloadManifest:
    opts = opts or Options()
    now = now or datetime.now(timezone.utc)
    d = store.load_adf_semantic_discovery(project_id)
    plan = build_compute_plan(d, opts.pipelines, _sources(opts))
    if plan is None and any(a.type in ("ExecuteDataFlow", "ExecuteWranglingDataflow", "HDInsightSpark", "DataLakeAnalyticsU-SQL", "ExecuteSSISPackage") for p in d.pipelines for a in walk(p.activities)):
        plan = _NoCompute()  # data flows / HDInsight Spark only: nothing to size here, but each one is still translated or generated
    previous = store.load_workload_manifest(project_id) if store.has_workload_manifest(project_id) else None
    prior = {w.id: w for w in previous.workloads} if previous else {}
    entries: list[WorkloadEntry] = []
    notes: list[str] = []
    if plan is not None:
        project_dir = store.project_dir(project_id)
        resolver = SourceResolver(project_dir, opts.tokens, opts.fetch, dict(opts.local_files), opts.client_factory)
        used_names: dict[str, str] = {}
        specs_seen = _specs(d, plan, opts.pipelines, resolver.databricks_job)
        for spec in specs_seen:
            entry = _assess(spec, d, plan, resolver, opts, project_dir, used_names, now)
            old = prior.get(entry.id)
            if old is not None and entry.code.status in _NOT_READ_THIS_RUN and old.code.status in _READ and old.artifact.kind != "none":
                # code that was read before and simply not offered (or not reachable) this run is not new evidence: keep the record
                notes.append(f"{old.name}: its code could not be read this run ({entry.code.status.value}), so the earlier record "
                             f"(generated, approval {old.approval.status}) was kept. Pass the code again (--source or --fetch) to regenerate it.")
                entries.append(old)
                continue
            if old is not None and old.code.sha256 == entry.code.sha256:
                if not opts.generate and old.artifact.kind != "none" and entry.generation.status == "not_generated"                         and entry.classification in (K.directly_convertible, K.convertible_with_changes):
                    entry.artifact, entry.generation = old.artifact, old.generation  # an assessment does not forget what was generated
                if entry.artifact.sha256 is not None and entry.artifact.sha256 == old.artifact.sha256:
                    entry.approval, entry.artifact.fabric_item_id, entry.execution = old.approval, old.artifact.fabric_item_id, old.execution
                    entry.workspace_approvals = dict(old.workspace_approvals)  # per-workspace approvals hold for the same code (2026-12-07)
                    # the item per Fabric workspace too: without it Deploy thinks the notebook is not in the workspace and refuses to replace
                    # the one that is (found 2026-11-18, regenerating the UI-test project)
                    entry.artifact.fabric_item_ids = dict(old.artifact.fabric_item_ids)
            entries.append(entry)
    if opts.pipelines is not None and previous is not None:
        # a run for some pipelines only touches their workloads: every other record (generated code, approval, Fabric ids) is kept as it
        # was. Until 2026-11-24 a `--pipeline` run replaced the whole manifest with its own workloads, dropping the rest.
        done = {e.id for e in entries}
        kept = [w for w in previous.workloads if w.id not in done]
        if kept:
            entries += kept
            notes.append(f"Only the workloads of {', '.join(sorted(opts.pipelines))} were assessed; {len(kept)} other workload(s) were kept as they were.")
    envs: list = []
    if plan is not None:
        users: dict[str, list[str]] = {}
        for spec in specs_seen:
            if spec.environment:
                users.setdefault(spec.environment, []).append(spec.id)
        envs = environments.from_jobs(databricks_jobs.load_all(project_dir), users)
        read = _file_reader(resolver, d, specs_seen) if opts.generate and opts.fetch else None
        for e in envs:
            if opts.generate:
                environments.generate(e, project_dir, read)
        envs = environments.keep_decisions(envs, previous.environments if previous else [])
        if opts.pipelines is not None and previous is not None:  # a scoped run keeps the other workloads' Environments and their users
            have = {e.id: e for e in envs}
            for pe in previous.environments:
                if pe.id not in have:
                    envs.append(pe)
                else:
                    have[pe.id].used_by = sorted(set(have[pe.id].used_by) | set(pe.used_by))
        by_spec = {u: e.id for e in envs for u in e.used_by}
        assessed = {s.id for s in specs_seen}
        for entry in entries:
            if entry.id in assessed:  # a kept record keeps its own Environment link
                entry.fabric_environment = by_spec.get(entry.id)
    manifest = WorkloadManifest(project_id=project_id, source_commit_sha=d.source_commit_sha, created_at=previous.created_at if previous else now,
                                updated_at=now, workloads=sorted(entries, key=lambda e: e.id), environments=sorted(envs, key=lambda e: e.id))
    manifest.summary = summarize(manifest)
    manifest.notes.extend(notes)
    if plan is None:
        manifest.notes.append("The estate has no Databricks or Synapse Spark activity, so there are no workloads.")
    return manifest


def _file_reader(resolver: SourceResolver, d: AdfSemanticDiscovery, specs: list[_Spec]) -> Optional[Callable[[str], bytes]]:
    """Reads a workspace file (a job environment's .whl) from the Databricks workspace the jobs run in, only as authorised."""
    host = next((_workspace_host(d, s.activity.linked_service_refs[0]) for s in specs if s.environment and s.activity.linked_service_refs), None)
    if not host:
        return None
    return lambda path: resolver.databricks_workspace_file(host, path)


@dataclass
class _NoCompute:
    """The compute plan of an estate whose only Spark is ADF's own (data flows): nothing to size."""

    targets: list = field(default_factory=list)
    inventory: list = field(default_factory=list)
    gaps: list = field(default_factory=list)


def _dataflow_file(project_dir: Path, name: str) -> Optional[Path]:
    src = project_dir / "source"
    hits = sorted(src.glob(f"**/dataflow/{name}.json")) if src.is_dir() else []
    return hits[0] if hits else None


def _assess_dataflow(spec: _Spec, d: AdfSemanticDiscovery, project_dir: Path, opts: Options):
    """(code, analysis, notebook, findings) for a mapping data flow: its script, translated by fixed rules (dataflow.py). A step the rules
    do not map is a finding (and a cell that raises), never a guess; the flow is never left without a notebook because of it."""
    loc = f"dataflow/{spec.source_item}.json"
    path = _dataflow_file(project_dir, spec.source_item)
    if path is None:
        return Code(CodeSource(status=C.not_found, location=loc, detail="The data flow is not in the imported source.",
                               action="Import the source again with its dataflow/ folder (or the ARM template that holds it).")), None, None, []
    raw = json.loads(path.read_text(encoding="utf-8-sig"))
    props = raw.get("properties") or {}
    tp = props.get("typeProperties") or {}
    text = dataflow.script_text(tp) or ""
    source = CodeSource(status=C.in_project, location=loc, language="dataflow_script", sha256=hashlib.sha256(text.encode()).hexdigest(),
                        lines=text.count("\n") + 1 if text else 0)
    if props.get("type") != "MappingDataFlow":
        return Code(source, text), None, None, [_finding("dataflow_type", F.source, S.blocker, f"A {props.get('type')} is not a mapping data flow; "
                                                         "only mapping data flows are translated.", "Use Dataflow Gen2 (Power Query) for a wrangling data flow.")]
    datasets = {x.name.lower(): x.model_dump() for x in d.datasets}
    endpoints = {x.name.lower(): x.endpoint for x in d.linked_services if getattr(x, "endpoint", None)}
    from adf2fabric.agent.assist import dataflow_steps

    try:
        dtr = dataflow.translate(text, dataflow.nodes_of(tp), datasets, endpoints, dataflow_steps.accepted(project_dir, spec.source_item, text))
    except dataflow.ScriptError as exc:
        return Code(source, text), None, None, [_finding("unreadable_notebook", F.source, S.blocker, f"The data flow script cannot be read: {exc}.")]
    findings = [_finding("dataflow_untranslated", F.api, S.change, f"Data flow step {u} is not translated by the fixed rules.",
                         "Draft it with a model (assist) or write it by hand; until then its notebook cell raises NotImplementedError.", u.split(" ")[0])
                for u in dtr.untranslated]
    findings += [_finding("dataflow_review", F.contract, S.review, n, "Check it against the data flow.") for n in dtr.notes]
    findings += [_finding("dataflow_step_model_drafted", F.api, S.review, f"Data flow step {s} runs model-drafted code a person accepted.",
                          "Review the cell before approving the notebook; a run compared with ADF is the proof.", s.split(" ")[0])
                 for s in dtr.drafted]
    code_cells = [c for c in dtr.cells if c["cell_type"] == "code"]
    an = analyzer.analyze([notebook_format.Cell(i, "python", "".join(c["source"]), 1) for i, c in enumerate(code_cells)], "databricks")
    findings += an.findings
    tr = transform.Transformed(cells=dtr.cells, parameters=list(dtr.parameters), source_parameters={n for n, _ in dtr.parameters})
    if opts.storage_routes:
        _route_storage(tr, findings, opts.storage_routes)
    return Code(source, text), an, tr, findings


def _hdinsight_code(spec: _Spec, project_dir: Path, opts: Options) -> Optional[Code]:
    """An HDInsight Spark job's Python main file, when it can be read: a file the person supplied, one cached in the project, or (with
    ``fetch``) a read-only download with the signed-in Azure accounts' own storage access. None for a JVM job or when it cannot be read
    (the definition still references the file in place; its code is then simply not scanned)."""
    m = re.match(r"abfss://([^@/]+)@([^/]+)/(.+\.py)$", spec.main_file or "", re.I)
    if not m or spec.main_class:
        return None
    container, host, path = m.groups()
    cache = project_dir / "workloads" / "code" / "hdinsight" / container / Path(*path.split("/"))

    def found(text: str, status: C) -> Code:
        src = CodeSource(status=status, location=spec.main_file, language="python", sha256=hashlib.sha256(text.encode()).hexdigest(),
                         lines=text.count("\n") + 1, detail="Read for analysis; the job definition still references the file in place.")
        return Code(src, text)

    for key in (spec.main_file, path, path.rsplit("/", 1)[-1]):
        f = opts.local_files.get(key)
        if f and Path(f).is_file():
            return found(Path(f).read_text(encoding="utf-8", errors="replace"), C.supplied)
    if cache.is_file():
        return found(cache.read_text(encoding="utf-8", errors="replace"), C.cached)
    if not opts.fetch:
        return None
    text, _why = usql.fetch_script(host, container, path)
    if text is None:
        return None
    cache.parent.mkdir(parents=True, exist_ok=True)
    cache.write_text(text, encoding="utf-8")
    return found(text, C.retrieved)


def _usql_script(spec: _Spec, d: AdfSemanticDiscovery, project_dir: Path, opts: Options) -> tuple[Optional[str], CodeSource, str]:
    """(the U-SQL script, how it was obtained, the storage root its paths are read from). The script is a file in the storage of its
    ``scriptLinkedService``: a file the person supplied, one already cached in the project, or (with ``fetch``) a read-only download with
    the signed-in Azure accounts' own storage access. Never a guess."""
    path = spec.source_item
    ls = next((x for x in d.linked_services if x.name.lower() == (spec.script_ls or "").lower()), None)
    host = urlparse(ls.endpoint or "").hostname if ls is not None else None
    container, _, inner = (path or "").partition("/")
    root = f"abfss://{container}@{host}/" if host and host.endswith(".dfs.core.windows.net") and container else ""
    loc = f"usql/{path}"
    if not path or path.startswith("(dynamic"):
        return None, CodeSource(status=C.dynamic, location=path or "", detail="The script path is computed at run time.",
                                action="Give the activity a literal scriptPath."), root
    from adf2fabric.agent.assist.script_steps import cache_file

    cache = cache_file(project_dir, "usql", path)
    for key in (path, path.rsplit("/", 1)[-1]):
        f = opts.local_files.get(key)
        if f and Path(f).is_file():
            text = Path(f).read_text(encoding="utf-8", errors="replace")
            return text, CodeSource(status=C.supplied, location=path, language="usql", sha256=hashlib.sha256(text.encode()).hexdigest(),
                                    lines=text.count("\n") + 1), root
    if cache.is_file():
        text = cache.read_text(encoding="utf-8", errors="replace")
        return text, CodeSource(status=C.cached, location=path, language="usql", sha256=hashlib.sha256(text.encode()).hexdigest(),
                                lines=text.count("\n") + 1), root
    perm = "Storage: a data-plane read role (for example Storage Blob Data Reader) on the container"
    if not opts.fetch:
        return None, CodeSource(status=C.not_requested, location=path, permission=perm, detail="Retrieval was not requested.",
                                action="Generate with 'fetch code' on (it reads the script with your Azure sign-in), or pass the file with --source."), root
    if not host or not root:
        return None, CodeSource(status=C.error, location=path, detail="The script's linked service is not an ADLS Gen2 account with a literal URL.",
                                action="Pass the script file with --source."), root
    text, why = usql.fetch_script(host, container, inner)
    if text is None:
        return None, CodeSource(status=C.denied, location=path, permission=perm, detail=why,
                                action="Sign in (az login) with an account that can read the container, or pass the file with --source."), root
    cache.parent.mkdir(parents=True, exist_ok=True)
    cache.write_text(text, encoding="utf-8")
    return text, CodeSource(status=C.retrieved, location=path, language="usql", sha256=hashlib.sha256(text.encode()).hexdigest(),
                            lines=text.count("\n") + 1), root


def _assess_usql(spec: _Spec, d: AdfSemanticDiscovery, project_dir: Path, opts: Options):
    """(code, analysis, notebook, findings) for a U-SQL script, translated by fixed rules (usql.py). A statement the rules do not map is a
    finding (and a cell that raises), never a guess."""
    text, source, root = _usql_script(spec, d, project_dir, opts)
    if text is None:
        return Code(source), None, None, [_finding("usql_script_unavailable", F.source, S.blocker, f"The U-SQL script is not available ({source.status.value}).",
                                                   source.action or "Pass the script file with --source.")]
    if not root:
        return Code(source, text), None, None, [_finding("usql_storage_unknown", F.source, S.blocker, "The script's storage account is not known from the linked service.",
                                                         "Give the U-SQL activity a scriptLinkedService on ADLS Gen2 with a literal URL.")]
    from adf2fabric.agent.assist import script_steps

    tr_ = usql.translate(text, root, script_steps.accepted(project_dir, "usql", spec.source_item, text))
    findings = [_finding("usql_untranslated", F.api, S.change, f"U-SQL statement {u} is not translated by the fixed rules.",
                         "Draft it with a model (adf2fabric assist-script, a person accepts it) or write it by hand in the generated notebook; "
                         "until then its cell raises NotImplementedError.", u.split(":")[0])
                for u in tr_.untranslated]
    findings += [_finding("usql_statement_model_drafted", F.api, S.review, f"U-SQL statement {k} runs model-drafted code a person accepted.",
                          "Review the cell before approving the notebook; a run compared with an independent result is the proof.", k)
                 for k in tr_.drafted]
    findings += [_finding("usql_review", F.contract, S.review, n, "Check it against the U-SQL script and a run in ADF.") for n in tr_.notes]
    missing = [p for p in spec.script_params if p not in tr_.param_map]
    findings += [_finding("usql_parameter_not_declared", F.contract, S.review, f"The activity passes parameter '{p}', which the script does not declare (DECLARE EXTERNAL).",
                          "It is not passed to the notebook.", p) for p in missing]
    code_cells = [c for c in tr_.cells if c["cell_type"] == "code"]
    an = analyzer.analyze([notebook_format.Cell(i, "python", "".join(c["source"]), 1) for i, c in enumerate(code_cells)], "databricks")
    findings += an.findings
    tr = transform.Transformed(cells=tr_.cells, parameters=list(tr_.parameters), source_parameters={n for n, _ in tr_.parameters})
    if opts.storage_routes:
        _route_storage(tr, findings, opts.storage_routes)
    return Code(source, text), an, tr, findings


def cache_file_for(project_dir: Path, kind: str, item: str) -> Path:
    from adf2fabric.agent.assist.script_steps import cache_file

    return cache_file(project_dir, kind, item)


def _ssis_package(spec: _Spec, project_dir: Path, opts: Options) -> tuple[Optional[str], CodeSource, tuple[str, ...]]:
    """(the package XML, how it was obtained, the project connection manager files). An inline package is its own text; otherwise a file the
    person supplied (``--source <path>=<file.dtsx>``), one cached in the project (``workloads/code/ssis/``), or (with ``fetch``, for an ADLS Gen2
    path) a read-only download with the signed-in Azure accounts' own storage access. An SSISDB package lives in the SSISDB catalog database: export
    it (``.dtsx``) and supply it. Never a guess."""
    path = spec.source_item
    conmgrs = tuple(Path(f).read_text(encoding="utf-8", errors="replace") for k, f in opts.local_files.items() if k.lower().endswith(".conmgr") and Path(f).is_file())
    if path.startswith("inline:"):
        cached = cache_file_for(project_dir, "ssis", path)
        if cached.is_file():
            text = cached.read_text(encoding="utf-8-sig", errors="replace")
            return text, CodeSource(status=C.cached, location=path, language="ssis", sha256=hashlib.sha256(text.encode()).hexdigest(), lines=text.count("\n") + 1), conmgrs
        for key in (path, f"{spec.pipeline}/{spec.activity.name}", spec.activity.name):  # an inline package's text is redacted in the discovery record (it can hold secrets): supply the file
            f = opts.local_files.get(key)
            if f and Path(f).is_file():
                text = Path(f).read_text(encoding="utf-8-sig", errors="replace")
                return text, CodeSource(status=C.supplied, location=path, language="ssis", sha256=hashlib.sha256(text.encode()).hexdigest(), lines=text.count("\n") + 1), conmgrs
        text = ssis.package_location(spec.activity.raw_properties)[1]
        if text.lstrip().startswith("<"):
            return text, CodeSource(status=C.in_project, location=path, language="ssis", sha256=hashlib.sha256(text.encode()).hexdigest(), lines=text.count("\n") + 1), conmgrs
        return None, CodeSource(status=C.not_requested, location=path, detail="The package is embedded in the activity, and discovery does not keep its text.",
                                action=f"Pass the package file with --source '{spec.pipeline}/{spec.activity.name}'=<file.dtsx>."), conmgrs
    if path.startswith("(dynamic"):
        return None, CodeSource(status=C.dynamic, location=path, detail="The package path is computed at run time.", action="Give the activity a literal packagePath."), conmgrs

    def found(text: str, status: C) -> tuple[str, CodeSource, tuple[str, ...]]:
        return text, CodeSource(status=status, location=path, language="ssis", sha256=hashlib.sha256(text.encode()).hexdigest(), lines=text.count("\n") + 1), conmgrs

    for key in (path, re.split(r"[\\/]", path)[-1]):
        f = opts.local_files.get(key)
        if f and Path(f).is_file():
            return found(Path(f).read_text(encoding="utf-8-sig", errors="replace"), C.supplied)
    from adf2fabric.agent.assist.script_steps import cache_file

    cache = cache_file(project_dir, "ssis", path)
    if cache.is_file():
        return found(cache.read_text(encoding="utf-8-sig", errors="replace"), C.cached)
    perm = "Storage: a data-plane read role (for example Storage Blob Data Reader) on the container"
    m = re.match(r"^(?:abfss://([^@/]+)@([^/]+)|https://([^/]+\.dfs\.core\.windows\.net)/([^/]+))/(.+)$", path, re.I)
    if not opts.fetch or m is None:
        action = ("Pass the package file with --source <packagePath>=<file.dtsx> (an SSISDB package: export it from the catalog first)."
                  if m is None else "Generate with 'fetch code' on (it reads the package with your Azure sign-in), or pass the file with --source.")
        return None, CodeSource(status=C.not_requested, location=path, permission=perm if m else None,
                                detail="The package file is not available to the tool." if m is None else "Retrieval was not requested.", action=action), conmgrs
    host, container = (m.group(2), m.group(1)) if m.group(1) else (m.group(3), m.group(4))
    text, why = usql.fetch_script(host, container, m.group(5))
    if text is None:
        return None, CodeSource(status=C.denied, location=path, permission=perm, detail=why,
                                action="Sign in (az login) with an account that can read the container, or pass the file with --source."), conmgrs
    cache.parent.mkdir(parents=True, exist_ok=True)
    cache.write_text(text, encoding="utf-8")
    return found(text, C.retrieved)


def _assess_ssis(spec: _Spec, d: AdfSemanticDiscovery, project_dir: Path, opts: Options):
    """(code, analysis, notebook, findings) for an SSIS package, translated by fixed rules (ssis.py). A task or component the rules do not map is a
    finding (and a cell that raises), never a guess."""
    text, source, conmgrs = _ssis_package(spec, project_dir, opts)
    if text is None:
        return Code(source), None, None, [_finding("ssis_package_unavailable", F.source, S.blocker, f"The SSIS package is not available ({source.status.value}).",
                                                   source.action or "Pass the package file with --source.")]
    from adf2fabric.agent.assist import script_steps

    try:
        tr_ = ssis.translate(text, "Files/ssis/", script_steps.accepted(project_dir, "ssis", spec.source_item, text), conmgrs)
    except ssis.Untranslated as exc:
        return Code(source, text), None, None, [_finding("ssis_package_unreadable", F.source, S.blocker, f"The SSIS package cannot be read: {exc}.",
                                                         "Pass a valid .dtsx file (not a .ispac or a .dtsx protected by a password).")]
    findings = [_finding("ssis_untranslated", F.api, S.change, f"SSIS step {u} is not translated by the fixed rules.",
                         "Draft it with a model (adf2fabric assist-script, a person accepts it) or write it by hand in the generated notebook; "
                         "until then its cell raises NotImplementedError.", u.split(": ")[0])
                for u in tr_.untranslated]
    findings += [_finding("ssis_step_model_drafted", F.api, S.review, f"SSIS step {k} runs model-drafted code a person accepted.",
                          "Review the cell before approving the notebook; a run compared with an independent result is the proof.", k) for k in tr_.drafted]
    findings += [_finding("ssis_review", F.contract, S.review, n, "Check it against the package and a run.") for n in tr_.notes]
    missing = [p for p in spec.script_params if not _ssis_param_known(p, tr_.param_map)]
    findings += [_finding("ssis_parameter_not_declared", F.contract, S.review,
                          f"The activity sets '{p}', which the package does not declare (or sets something a notebook cannot take).", "It is not passed to the notebook.", p)
                 for p in missing]
    code_cells = [c for c in tr_.cells if c["cell_type"] == "code"]
    an = analyzer.analyze([notebook_format.Cell(i, "python", "".join(c["source"]), 1) for i, c in enumerate(code_cells)], "databricks")
    findings += an.findings
    tr = transform.Transformed(cells=tr_.cells, parameters=list(tr_.parameters), source_parameters={n for n, _ in tr_.parameters})
    return Code(source, text), an, tr, findings


def _ssis_param_known(name: str, param_map: dict[str, str]) -> bool:
    if name in param_map or f"$Package::{name}" in param_map:
        return True
    target = ssis.variable_param(name)
    return bool(target and target in param_map.values())


def _sources(opts: Options) -> ComputeSources:
    from adf2fabric.agent.conversion.compute_plan import load_sources

    return load_sources(opts.compute_sources)


def summarize(m: WorkloadManifest) -> WorkloadSummary:
    s = WorkloadSummary(total=len(m.workloads))
    for w in m.workloads:
        s.by_classification[w.classification.value] = s.by_classification.get(w.classification.value, 0) + 1
        s.by_kind[w.kind.value] = s.by_kind.get(w.kind.value, 0) + 1
        s.generated += w.generation.status == "generated"
        s.generated_with_open_issues += w.generation.status == "generated_with_open_issues"
        s.not_generated += w.generation.status == "not_generated"
        s.executed_in_fabric += w.execution.status == "succeeded"
        s.approved += w.approval.status == "approved"
    s.by_classification, s.by_kind = dict(sorted(s.by_classification.items())), dict(sorted(s.by_kind.items()))
    return s


def _assess(spec: _Spec, d: AdfSemanticDiscovery, plan: Any, resolver: SourceResolver, opts: Options, project_dir: Path,
            used_names: dict[str, str], now: datetime) -> WorkloadEntry:
    env = _environment(spec, d, plan)
    raw = spec.activity.raw_properties
    findings: list[Finding] = []
    an: Optional[analyzer.Analysis] = None
    tr: Optional[transform.Transformed] = None
    job: dict = {}
    jar_uri: Optional[str] = None
    # 1. the code
    if spec.kind is W.databricks_job:
        return _assess_job(spec, env, d)
    if spec.kind is W.adf_wrangling:
        return _assess_wrangling(spec, env, project_dir, opts, used_names, now)
    cells = None
    if spec.kind is W.adf_dataflow:
        code, an, tr, fs = _assess_dataflow(spec, d, project_dir, opts)
        findings += fs
    elif spec.kind is W.adf_usql:
        code, an, tr, fs = _assess_usql(spec, d, project_dir, opts)
        findings += fs
    elif spec.kind is W.adf_ssis:
        code, an, tr, fs = _assess_ssis(spec, d, project_dir, opts)
        findings += fs
    elif spec.kind is W.databricks_notebook:
        code = (resolver.databricks_python(env.workspace, spec.notebook_path) if spec.dbfs_file else
                resolver.databricks_notebook(env.workspace, spec.notebook_path or _text(raw.get("notebookPath")), file=spec.python_file))
    elif spec.kind is W.databricks_python:
        code = resolver.databricks_python(env.workspace, _text(raw.get("pythonFile")))
    elif spec.kind is W.databricks_jar:
        code = resolver.jar(spec.source_item)
        jar_uri = opts.artifacts.get(spec.source_item) or next((opts.artifacts[k] for k in opts.artifacts if k.lower() == spec.source_item.lower()), None)
        if jar_uri is None:  # a JAR library already in ADLS / OneLake is referenced in place (through its OneLake shortcut when routed)
            jar_uri = next((str(lib["jar"]) for lib in spec.libraries if isinstance(lib.get("jar"), str)
                            and str(lib["jar"]).startswith("abfss://")), None)
            if jar_uri and opts.storage_routes:
                jar_uri = opts.storage_routes.rewrite(jar_uri).text
    elif spec.kind is W.synapse_notebook:
        code = resolver.synapse_artifact("notebook", _ref(raw.get("notebook")))
    elif spec.kind is W.hdinsight_spark:
        code = Code(CodeSource(status=C.unsupported_location if spec.main_file else C.incomplete_definition, location=spec.source_item,
                               detail=("The job's file is referenced in place by the Spark job definition; its code is not read."
                                       if spec.main_file else f"The main file is not known: {spec.file_reason}."),
                               action="" if spec.main_file else "Give the activity a literal rootPath / entryFilePath on an ADLS Gen2 linked service."))
        read = _hdinsight_code(spec, project_dir, opts)  # a Python main file is read (cached, or with fetch) so it can be scanned like any Spark job
        if read is not None:
            code = read
        if spec.main_file and opts.storage_routes:  # the file, and any storage path among its arguments, go through the OneLake shortcut
            routed = opts.storage_routes.rewrite(spec.main_file)
            if routed.routed:
                spec.main_file = routed.text
            spec.args = [opts.storage_routes.rewrite(x).text for x in spec.args]
    else:
        code = resolver.synapse_artifact("sparkJobDefinition", _ref(raw.get("sparkJob")))
    # 2. analysis
    if spec.kind in (W.adf_dataflow, W.adf_usql, W.adf_ssis):
        pass  # translated above
    elif spec.kind in (W.databricks_notebook, W.synapse_notebook):
        an, tr, fs, cells = _assess_notebook(spec, code, env, opts)
        findings += fs
        if spec.kind is W.synapse_notebook and code.data is not None:
            findings += _synapse_session(code, env)
    elif spec.kind in (W.databricks_python, W.hdinsight_spark) and code.text is not None:
        an = analyzer.analyze([notebook_format.Cell(0, "python", code.text, 1)], "databricks")
        findings += an.findings
        if any(f.code.startswith(("dbutils", "mssparkutils")) or f.code == "dbutils_secrets" for f in an.findings):
            findings.append(_finding("utils_in_job", F.api, S.change, "A Spark job cannot use dbutils/notebookutils (Microsoft: notebook utilities do not apply to Spark job definitions).",
                                     "Pass values as arguments and read secrets with the Azure SDK."))
    elif spec.kind is W.synapse_spark_job and code.data is not None:
        fs, job = _assess_synapse_job(code, spec, opts)
        findings += fs
        if job.get("file") and not str(job["file"]).startswith(("abfss://", "https://")):
            code.source = CodeSource(status=C.unsupported_location, location=str(job["file"]), detail="The job's file is not at an abfss:// location this tool can reference.")
        elif job.get("file"):
            code.source = CodeSource(status=C.unsupported_location, location=str(job["file"]),
                                     permission="Storage: a data-plane read role (for example Storage Blob Data Reader) on the container",
                                     detail="The job's code is in storage and was not read; the definition still references it.",
                                     action="Grant a read role and pass the file with --source to have its code scanned.")
    if spec.kind is W.databricks_jar and jar_uri is None:
        findings.append(_finding("jar_not_uploaded", F.source, S.change, "The JAR must be uploaded to OneLake/ADLS: a Fabric Spark job definition stores a reference to it.",
                                 "Upload it and pass --artifact <main class>=<abfss URI>."))
    if spec.kind not in (W.adf_dataflow, W.adf_usql, W.adf_ssis):
        findings += _runtime_findings(env, spec.kind is W.databricks_jar)
    libs = _resolve_libraries(spec, an, env)
    params = _parameters(spec, an, tr)
    outputs = _outputs(spec, d)
    # unresolved callee notebooks
    deps = (an.run_targets + an.notebook_run_targets) if an is not None else []
    entry = WorkloadEntry(
        id=spec.id, kind=spec.kind, name=spec.name, source_item=spec.source_item, used_by=sorted(spec.used_by), environment=env, code=code.source,
        classification=K.blocked, findings=sorted(findings, key=lambda f: (f.line or 0, f.code, f.construct)), rewrites=tr.rewrites if tr else [],
        libraries=libs, parameters=params, outputs=outputs)
    for target in sorted(set(deps)):
        entry.required_resources.append(RequiredResource(kind="notebook", name=target, reason="Called by this workload; it must be migrated and deployed too, and referenced by NAME."))
    if an is not None and an.accounts:
        for acct in dict.fromkeys(an.accounts):
            direct = [f for f in entry.findings if f.code == "adls_direct_path" and f.construct.lower().endswith("@" + acct)]
            if direct and all(f.rewritten for f in direct):  # every path to it now goes through a planned OneLake shortcut
                entry.required_resources.append(RequiredResource(kind="shortcut", name=f"OneLake shortcut to {acct}", reason="The code's paths to this account were routed through the shortcut; it must exist before the notebook runs."))
            else:
                entry.required_resources.append(RequiredResource(kind="identity_access", name=acct, reason="The code reads this storage account directly; the identity running the item needs data access (or use a shortcut)."))
    if any(f.code == "metastore_tables" for f in entry.findings):
        entry.required_resources.append(RequiredResource(kind="lakehouse", name="default lakehouse", reason="Metastore tables resolve against the notebook's default lakehouse."))
    if any(f.code in ("mount_point", "dbfs_path", "uc_volume") for f in entry.findings):
        entry.required_resources.append(RequiredResource(kind="shortcut", name="OneLake shortcut(s)", reason="Replace mounts / DBFS / volumes with shortcuts to the same storage."))
    if any(l.decision in ("environment_public_library", "environment_custom_library") for l in entry.libraries) or env.fabric_runtime:
        entry.required_resources.append(RequiredResource(kind="environment", name=f"runtime {env.fabric_runtime}", reason="Libraries and runtime version are set through a Fabric Environment."))
    if (an is not None and any(f.code == "dbutils_secrets" for f in entry.findings)) or tr and counts_has(tr, "secrets_get"):
        entry.required_resources.append(RequiredResource(kind="key_vault", name="Key Vault secrets", reason="Secrets are read with notebookutils.credentials.getSecret; the running identity needs secret access."))
    if spec.kind in (W.databricks_jar, W.databricks_python, W.synapse_spark_job, W.hdinsight_spark):
        entry.required_resources.append(RequiredResource(kind="lakehouse", name="default lakehouse", reason="Every Fabric Spark job definition needs at least one lakehouse.",
                                                         status="provided" if opts.lakehouse_id else "needed"))
        if spec.kind not in (W.synapse_spark_job, W.hdinsight_spark):
            entry.required_resources.append(RequiredResource(kind="file_upload", name=spec.source_item, reason="The main file must be in OneLake/ADLS; the definition stores only its URI.",
                                                             status="provided" if (jar_uri or opts.artifacts.get(spec.source_item)) else "needed"))
    entry.classification, entry.classification_reasons = _classify(entry, an)
    # alternatives
    if entry.classification in (K.requires_alternative, K.unsupported, K.blocked):
        for code in sorted({f.code for f in entry.findings if f.severity in (S.alternative, S.blocker)}):
            if code in _ALTERNATIVES:
                entry.alternatives.append(_ALTERNATIVES[code])
        if spec.kind.value.startswith("databricks"):
            entry.alternatives.append(_KEEP_ON_SOURCE)
    # 3. generation
    _generate(entry, spec, code, tr, an, cells, job, jar_uri, opts, project_dir, used_names, now)
    entry.unresolved = _unresolved(entry)
    return entry


def _assess_wrangling(spec: _Spec, env: ExecutionEnvironment, project_dir: Path, opts: Options, used_names: dict[str, str],
                      now: datetime) -> WorkloadEntry:
    """A wrangling data flow: its Power Query script becomes a Fabric Dataflow Gen2 definition (wrangling.py), approved by a person and
    created by Deploy. The connections' sign-in and the output destination are open items: Microsoft documents neither format."""
    from adf2fabric.agent.workloads import wrangling

    loc = f"dataflow/{spec.source_item}.json"
    path = _dataflow_file(project_dir, spec.source_item)
    entry = WorkloadEntry(id=spec.id, kind=spec.kind, name=spec.name, source_item=spec.source_item, used_by=sorted(spec.used_by), environment=env,
                          code=CodeSource(status=C.not_found, location=loc, detail="The data flow is not in the imported source."),
                          classification=K.blocked)
    if path is None:
        entry.classification_reasons = ["The data flow is not in the imported source."]
        entry.generation.status, entry.generation.reason = "not_generated", "Blocked: the data flow is not in the imported source."
        return entry
    raw = json.loads(path.read_text(encoding="utf-8-sig"))
    tp = (raw.get("properties") or {}).get("typeProperties") or {}
    text = tp.get("script") or ""
    entry.code = CodeSource(status=C.in_project, location=loc, language="power_query", sha256=hashlib.sha256(text.encode()).hexdigest(),
                            lines=text.count("\n") + 1 if text else 0)
    try:
        parts, todo = wrangling.definition(spec.name, tp)
    except ValueError as exc:
        entry.classification, entry.classification_reasons = K.blocked, [str(exc)]
        entry.generation.status, entry.generation.reason = "not_generated", f"Blocked: {exc}."
        return entry
    entry.classification, entry.classification_reasons = K.convertible_with_changes, ["The Power Query script is carried as the Dataflow Gen2 mashup."]
    entry.required_resources = [RequiredResource(kind="connection", name="source sign-in", reason=todo[0]),
                                RequiredResource(kind="file_upload", name="output destination", reason=todo[1])]
    if not opts.generate:
        entry.generation.status, entry.generation.reason = "not_generated", "Assessment only: run workloads-generate to write the Fabric artifact."
        return entry
    base = f"workloads/artifacts/{_slug(spec.name)}"
    rel_m, _ = _write(project_dir, f"{base}/mashup.pq", parts["mashup.pq"].encode("utf-8"))
    rel_d, sha = _write(project_dir, f"{base}/dataflow-definition.json", json.dumps({"parts": parts}, indent=2, ensure_ascii=False).encode("utf-8"))
    entry.artifact = GeneratedArtifact(kind="fabric_dataflow", file=rel_m, definition_file=rel_d, sha256=sha, display_name=spec.name,
                                       configuration={"queries": str(len(wrangling.query_names(text)))})
    entry.generation.generated_at = now
    entry.generation.checks = [_check("power_query_sections", True, f"{len(wrangling.query_names(text))} shared quer(ies)"),
                               _check("connections_signed_in", False, todo[0]), _check("output_destination_set", False, todo[1])]
    entry.generation.status, entry.generation.reason = "generated_with_open_issues", "Generated; the sign-in and output destination are set in Fabric."
    entry.unresolved = todo
    return entry


def _assess_job(spec: _Spec, env: ExecutionEnvironment, d: AdfSemanticDiscovery) -> WorkloadEntry:
    """A Databricks job that was not read, or whose tasks Fabric notebooks cannot all run: no artifact, the reasons, the alternatives."""
    code = spec.job_code or CodeSource(status=C.not_requested, location=spec.source_item)
    findings = [_finding("databricks_job_task", F.contract, S.blocker, f"The job cannot run as Fabric notebooks: {r}.",
                         "Keep the job on Databricks, or change it in Databricks and assess again.") for r in spec.job_reasons]
    entry = WorkloadEntry(id=spec.id, kind=spec.kind, name=spec.name, source_item=spec.source_item, used_by=sorted(spec.used_by),
                          environment=env, code=code, classification=K.blocked, findings=findings, outputs=_outputs(spec, d))
    if findings:
        entry.classification, entry.classification_reasons = K.unsupported, [f.message for f in findings[:3]]
    else:
        entry.classification_reasons = [f"The job's definition is not available ({code.status.value})" + (f": {code.detail}" if code.detail else ".")]
    entry.alternatives.append(_KEEP_ON_SOURCE)
    entry.generation.status = "not_generated"
    entry.generation.reason = ("Classified unsupported: no Fabric artifact is generated; see the alternatives." if findings
                               else "Blocked: " + entry.classification_reasons[0])
    entry.unresolved = _unresolved(entry)
    return entry


def counts_has(tr: transform.Transformed, key: str) -> bool:
    return any(r.code == key for r in tr.rewrites)


def _unresolved(e: WorkloadEntry) -> list[str]:
    out: list[str] = []
    if e.code.status not in _ANALYZABLE:
        out.append(f"Source code not available ({e.code.status.value}): {e.code.detail}".strip() + (f" Needs: {e.code.permission}." if e.code.permission else ""))
    groups: dict[str, list[Finding]] = {}
    for f in e.findings:
        if f.severity in (S.change, S.alternative, S.blocker) and not f.rewritten:
            groups.setdefault(f.code, []).append(f)
    for code, fs in sorted(groups.items()):
        lines = sorted({str(f.line) for f in fs if f.line})
        out.append(f"{fs[0].message}" + (f" (lines {', '.join(lines[:6])})" if lines else "") + (f" Action: {fs[0].action}" if fs[0].action else ""))
    for p in e.parameters:
        if p.note:
            out.append(f"Parameter '{p.name}': {p.note}")
    for o in e.outputs:
        out.append(f"Output contract: {o.consumer} reads {o.source_property}. {o.action}")
    for r in e.required_resources:
        if r.status == "needed" and r.kind in ("notebook", "file_upload", "lakehouse", "identity_access", "key_vault"):
            out.append(f"Needs {r.kind} '{r.name}': {r.reason}")
    for l in e.libraries:
        if l.decision in ("environment_custom_library", "not_available_in_fabric"):
            out.append(f"Library '{l.name}': {l.note}")
    for c in e.generation.checks:
        if not c.passed:
            out.append(f"Static check '{c.name}' failed. {c.detail}".strip())
    return out


def _generate(entry: WorkloadEntry, spec: _Spec, code: Code, tr: Optional[transform.Transformed], an: Optional[analyzer.Analysis],
              cells: Optional[list], job: dict, jar_uri: Optional[str], opts: Options, project_dir: Path, used_names: dict[str, str],
              now: datetime) -> None:
    ev = entry.generation
    if entry.classification in (K.requires_alternative, K.unsupported):
        ev.status, ev.reason = "not_generated", f"Classified {entry.classification.value}: no Fabric artifact is generated; see the alternatives."
        return
    if entry.classification is K.blocked:
        ev.status, ev.reason = "not_generated", "Blocked: " + (entry.classification_reasons[0] if entry.classification_reasons else "an input is missing.")
        return
    if not opts.generate:
        ev.status, ev.reason = "not_generated", "Assessment only: run workloads-generate to write the Fabric artifact."
        return
    slug = _slug(entry.name)
    display = entry.name
    if used_names.get(display.lower(), entry.id) != entry.id:  # two workloads with one display name
        display = f"{display}_{hashlib.sha1(entry.id.encode(), usedforsecurity=False).hexdigest()[:6]}"
        entry.unresolved.append(f"Two source workloads are named '{entry.name}'; this one is deployed as '{display}'.")
    used_names[display.lower()] = entry.id
    base = f"workloads/artifacts/{slug}"
    try:
        if spec.kind in (W.databricks_notebook, W.synapse_notebook, W.adf_dataflow, W.adf_usql, W.adf_ssis) and tr is not None and an is not None:
            ipynb = transform.to_ipynb(tr.cells)
            rel, sha = _write(project_dir, f"{base}/{display}.ipynb", json.dumps(ipynb, indent=1, ensure_ascii=False).encode("utf-8"))
            entry.artifact = GeneratedArtifact(kind="fabric_notebook", file=rel, sha256=sha, display_name=display,
                                               configuration={"runtime": entry.environment.fabric_runtime or "", "parameter_cell": "yes" if tr.parameters else "none"})
            ev.checks = _notebook_checks(tr, entry, ipynb, an)
        else:
            _generate_job(entry, spec, code, job, jar_uri, opts, project_dir, base, display)
    except DeployError as exc:
        ev.status, ev.reason = "not_generated", str(exc)
        entry.classification = K.blocked
        entry.classification_reasons = [str(exc)]
        return
    ev.generated_at = now
    ev.status = "generated"  # downgraded below when anything is still open
    open_items = [c for c in ev.checks if not c.passed]
    if open_items or _unresolved_pre(entry):
        ev.status = "generated_with_open_issues"
        ev.reason = "The artifact was written, but items remain open (see unresolved)."


def _unresolved_pre(e: WorkloadEntry) -> bool:
    return bool(_unresolved(e))


def _generate_job(entry: WorkloadEntry, spec: _Spec, code: Code, job: dict, jar_uri: Optional[str], opts: Options, project_dir: Path,
                  base: str, display: str) -> None:
    if spec.kind is W.databricks_jar:
        if jar_uri is None:
            raise DeployError("The JAR has not been uploaded: pass --artifact <main class>=<abfss URI>.")
        props = sjd_deploy.build_properties(language="scala", executable_file=jar_uri, main_class=spec.source_item, arguments=spec.args,
                                            lakehouse_id=opts.lakehouse_id, library_uris=[opts.artifacts[l.name] for l in entry.libraries if l.name in opts.artifacts])
    elif spec.kind is W.databricks_python:
        uri = opts.artifacts.get(spec.source_item) or opts.artifacts.get(spec.source_item.rsplit("/", 1)[-1])
        if code.text is None or uri is None:
            raise DeployError("The Python file's code or its uploaded URI is missing: pass --source <file> and --artifact <file>=<abfss URI>.")
        _write(project_dir, f"{base}/{display}.py", code.text.encode("utf-8"))
        props = sjd_deploy.build_properties(language="python", executable_file=uri, main_class=None, arguments=spec.args,
                                            lakehouse_id=opts.lakehouse_id, library_uris=[])
    elif spec.kind is W.hdinsight_spark:  # the HDInsight job's own file, in place (or through its OneLake shortcut)
        file = spec.main_file or ""
        props = sjd_deploy.build_properties(language="python" if file.lower().endswith(".py") else "scala", executable_file=file,
                                            main_class=spec.main_class, arguments=spec.args, lakehouse_id=opts.lakehouse_id, library_uris=[])
    else:  # synapse spark job definition: reuse the definition's own file reference
        file, lang = job.get("file"), job.get("language") or ""
        if not file:
            raise DeployError("The Spark job definition has no main file.")
        props = sjd_deploy.build_properties(language=lang or "python", executable_file=str(file), main_class=job.get("className"),
                                            arguments=job.get("args", []), lakehouse_id=opts.lakehouse_id,
                                            library_uris=[u for u in job.get("jars", []) + job.get("pyFiles", []) if u.startswith(("abfss://", "https://"))])
    definition = sjd_deploy.build_definition(props)
    rel_def, sha = _write(project_dir, f"{base}/sjd-definition.json", json.dumps(definition, indent=2).encode("utf-8"))
    rel_props, _ = _write(project_dir, f"{base}/sjd-properties.json", json.dumps(props, indent=2).encode("utf-8"))
    entry.artifact = GeneratedArtifact(kind="fabric_spark_job_definition", file=rel_props, definition_file=rel_def, sha256=sha, display_name=display,
                                       configuration={"language": props["language"], "lakehouse": "set" if props["defaultLakehouseArtifactId"] else "missing"})
    entry.generation.checks = [_check("definition_valid", True, "passed the documented constraints"),
                               _check("lakehouse_attached", bool(props["defaultLakehouseArtifactId"]), "every Fabric Spark job definition needs a lakehouse"),
                               _check("main_file_is_abfss", props["executableFile"].startswith("abfss://") or props["executableFile"].startswith("https://"))]
