"""Compute and transformation activity conversions.

For every runtime-bound activity the converter states its DISPOSITION:

* ``reuse_externally`` - the same external runtime (Databricks, HDInsight, Azure Batch, Azure ML,
  Azure Data Explorer) is called from Fabric through a Fabric activity + connection.
* ``replace``          - the work moves to a Fabric component (notebook, Spark job, Dataflow Gen2).
  The target item must be authored/migrated; the pipeline gets a bound scaffold.
* ``redesign``         - Fabric has no equivalent (SSIS, retired services); the activity is blocked
  with documented alternatives and a fail-fast placeholder.

Fabric items that do not exist yet (notebooks, dataflows, Spark job definitions) are referenced by
a placeholder id and listed as prerequisites; this tool never invents an item id.
"""

from __future__ import annotations

import json
import re
from typing import Any, Optional

from adf2fabric.agent.conversion.context import ActivityBuilder
from adf2fabric.agent.conversion.handlers._common import block, carry
from adf2fabric.agent.conversion.registry import register, rule_from_catalog
from adf2fabric.agent.workloads import databricks_jobs
from adf2fabric.project.conversion import ConversionStrategy
from adf2fabric.project.discovery import AdfOperationKind as Op


def _block(cx: ActivityBuilder, code: str, reason: str, *alts: str, disposition: str = "redesign") -> None:
    block(cx, code, reason, *alts, disposition=disposition)


def _ref(v: Any) -> Optional[str]:
    return v.get("referenceName") if isinstance(v, dict) and isinstance(v.get("referenceName"), str) else None


def _ls(cx: ActivityBuilder) -> Optional[str]:
    return cx.act.linked_service_refs[0] if cx.act.linked_service_refs else None


# --- Databricks ----------------------------------------------------------------------------------------------------


def _bound_notebook_name(cx: ActivityBuilder, path: Any) -> Optional[str]:
    """The notebook's name when it was deployed to Fabric and bound in the resolutions file (``notebook:<name>``), where
    ``<name>`` is the last part of the Databricks notebook path. None when it was not, so nothing is registered."""
    name = databricks_jobs.notebook_name(path)  # a Python file task's notebook drops the .py
    resolutions = cx.pc.project.resolutions
    return name if name and f"notebook:{name}".lower() in resolutions.items else None


def _bound_fabric_notebook(cx: ActivityBuilder) -> Optional[str]:
    return _bound_notebook_name(cx, cx.act.raw_properties.get("notebookPath"))


# Confirmed by a live Fabric run on 2026-10-22 (docs/workload-migration.md): the `parameters` cell tag, the {value, type} shape and
# an Expression value all reached the notebook. Set False to restore the warning if a later change breaks that.
PARAMETER_PASSING_VERIFIED = True


def _workload(cx: ActivityBuilder) -> Any:
    """The approved, deployed workload manifest entry for this activity's notebook, if the user opted in."""
    path = cx.act.raw_properties.get("notebookPath")
    return cx.pc.project.workloads.get(path.lower()) if isinstance(path, str) else None


def _parameters_mapped(entry: Any, passed: dict) -> bool:
    """True when the generated notebook reads every parameter this activity passes (so passing them keeps the contract)."""
    by = {p.name: p for p in entry.parameters}
    return all(k in by and (by[k].mapped or not by[k].declared_in_code) for k in passed)


def _databricks_notebook_as_fabric_notebook(cx: ActivityBuilder, name: str, entry: Any = None) -> None:
    """Run the same code as a Fabric notebook instead of calling Databricks.

    Only for a notebook with no ``baseParameters`` and no ``libraries``: the parameter and library settings of the two
    activities do not map one to one, and nothing is guessed.
    """
    a, raw = cx.act, cx.act.raw_properties
    tp = {"notebookId": cx.item("notebook", name, f"The Fabric notebook that runs the code of Databricks notebook '{name}'."),
          "workspaceId": cx.workspace()}
    cx.mapping("typeProperties.notebookPath", "typeProperties.notebookId", "notebook_bound")
    passed = raw.get("baseParameters")
    if isinstance(passed, dict) and passed:
        read = {p.name for p in (entry.parameters if entry is not None else []) if p.mapped}
        tp["parameters"] = {k: {"value": cx.tree(v, f"typeProperties.baseParameters.{k}", f"typeProperties.parameters.{k}.value"),
                                "type": "string"} for k, v in passed.items() if k in read}
        for k in passed:
            if k in read:
                cx.mapping(f"typeProperties.baseParameters.{k}", f"typeProperties.parameters.{k}", "base_parameter_to_parameter")
            else:
                cx.dropped(f"typeProperties.baseParameters.{k}", "the migrated notebook never reads this parameter")
        if not tp["parameters"]:
            del tp["parameters"]
        elif not PARAMETER_PASSING_VERIFIED:
            cx.manual("notebook_parameters_unverified",
                      "Microsoft documents the notebook activity's 'parameters' object only as 'Object', and does not name the cell tag that "
                      "marks a parameter cell, so passing values this way has not been confirmed by a Fabric run.",
                      "Run the pipeline once and check the notebook received the values (docs/workload-migration.md has the probe).")
    for o in (entry.outputs if entry is not None else []):
        cx.manual("notebook_output_contract", f"{o.consumer} reads {o.source_property}, which the Fabric notebook activity does not produce.",
                  o.action)
    for key in raw:
        if key not in ("notebookPath", "baseParameters"):
            cx.dropped(f"typeProperties.{key}", "a Databricks notebook setting with no Fabric notebook activity equivalent")
    out = cx.add(cx.envelope(a.name, "TridentNotebook", tp))
    cx.cover(Op.external_execution, out)
    cx.strategy = ConversionStrategy.alternative
    cx.disposition = "replace"
    cx.summary = (f"DatabricksNotebook '{a.name}' -> Fabric Notebook activity bound to the deployed notebook {tp['notebookId']}; "
                  "check its storage access, lakehouse and environment.")


def _cluster_settings(cx: ActivityBuilder, ls_name: str) -> tuple[dict, list[str]]:
    """The Fabric cluster properties for the cluster a Databricks linked service describes, and why any part of it
    still needs a person (empty when the whole cluster was taken over).

    Fabric keeps a job cluster flat in the activity's typeProperties under the ADF linked-service names: a pipeline saved
    in the Fabric portal on 2026-10-27 read back with newClusterNodeType, newClusterNumOfWorker, newClusterVersion,
    clusterOption and newClusterInitScripts. Only values discovery read as literals are used; nothing is guessed.
    """
    ls = cx.pc.project.linked_services.get(ls_name.lower())
    c = ls.compute if ls else None
    if c is None or c.mode == "unspecified":
        return {}, ["the linked service names no cluster"]
    problems = [f"'{f}' is an expression or a linked-service parameter" for f in c.unresolved_fields]
    if c.mode == "existing_cluster":
        return {"existingClusterId": c.existing_cluster_id}, problems
    if c.mode == "instance_pool":
        return {}, problems + ["it runs on an instance pool, which has no documented Fabric setting"]
    tp: dict[str, Any] = {}
    if c.runtime_version and c.node_type:
        tp["newClusterVersion"], tp["newClusterNodeType"] = c.runtime_version, c.node_type
    else:
        problems.append("its Spark version or node type is not set")
    if c.min_workers is None:
        problems.append("its number of workers is not set")
    elif c.min_workers == c.max_workers:
        tp["newClusterNumOfWorker"], tp["clusterOption"] = str(c.min_workers), "Fixed"
    else:
        tp["newClusterNumOfWorker"] = f"{c.min_workers}:{c.max_workers}"
        problems.append("it autoscales, and how Fabric stores autoscaling has not been confirmed")
    if c.driver_node_type:
        tp["newClusterDriverNodeType"] = c.driver_node_type
    if c.policy_id:
        tp["policyId"] = c.policy_id
    if any(v == "[masked]" for v in c.spark_conf.values()):
        problems.append("a Spark setting looks like a secret and is not copied")
    elif c.spark_conf:
        tp["newClusterSparkConf"] = dict(c.spark_conf)
    if c.spark_env_var_names:
        problems.append("its Spark environment variables are not read")
    if c.init_script_count:
        problems.append("its init scripts are not read")
    else:
        tp["newClusterInitScripts"] = []
    if c.custom_tag_names:
        cx.dropped(f"linkedService {ls_name}.newClusterCustomTags",
                   f"the tag values ({', '.join(c.custom_tag_names)}) are not read from the linked service",
                   manual="Add the tags on the Fabric Azure Databricks activity if billing or a cluster policy needs them.")
    return tp, problems


def convert_databricks_notebook(cx: ActivityBuilder) -> None:
    a = cx.act
    bound = _bound_fabric_notebook(cx)
    entry = _workload(cx)
    passed = cx.act.raw_properties.get("baseParameters")
    params_ok = not passed or (entry is not None and isinstance(passed, dict) and _parameters_mapped(entry, passed))
    chosen = cx.choice("spark")  # the project's activity mapping: databricks | fabric | None (follow what is approved and bound)
    if chosen != "databricks" and bound and params_ok and not cx.act.raw_properties.get("libraries"):
        return _databricks_notebook_as_fabric_notebook(cx, bound, entry)
    if chosen == "fabric":
        return _block(cx, "databricks_notebook_pending",
                      "the activity mapping chose a Fabric notebook for it, but its migrated notebook is not approved and in this workspace "
                      "yet, or the activity passes libraries or parameters the notebook does not read.",
                      "Generate the notebook (Convert > Translate the code), approve it on the Deploy step (Deploy creates it), then convert again.",
                      "Set 'chosen' to databricks in the activity mapping to keep it running on Azure Databricks.", disposition="replace")
    ls = _ls(cx)
    if not ls:
        return _block(cx, "databricks_no_linked_service", "it has no Databricks linked service.",
                      "Add the Databricks linked service in the source and re-convert.", disposition="reuse_externally")
    tp = carry(cx, ("notebookPath", "baseParameters", "libraries"))
    cluster, problems = _cluster_settings(cx, ls)
    tp.update(cluster)
    for key in cluster:
        cx.mapping(f"linkedService {ls}.{key}", f"typeProperties.{key}", "linked_service_cluster")
    name = cx.add(cx.envelope(a.name, "DatabricksNotebook", tp, connection=cx.connection(ls)))
    cx.mapping("linkedServiceName", "externalReferences.connection", "linked_service_to_connection")
    cx.cover(Op.external_execution, name)
    cx.strategy = ConversionStrategy.transformed
    cx.disposition = "reuse_externally"
    if problems:
        cx.manual("databricks_cluster",
                  f"The cluster of linked service '{ls}' cannot be taken over completely: {'; '.join(problems)}.",
                  "Complete the cluster on the Fabric Azure Databricks activity (Settings > Cluster).")
    cx.summary = (f"DatabricksNotebook '{a.name}' -> Fabric Azure Databricks activity running notebook "
                  f"{tp.get('notebookPath')!r} on the same workspace (reused externally).")


def _python_as_fabric_notebook(cx: ActivityBuilder) -> bool:
    """A Databricks Python activity whose file was migrated (generated as a notebook, approved, in this workspace): a Fabric Notebook
    activity; ``parameters[i]`` (the script's sys.argv[i+1]) become the notebook parameters ``argv_<i+1>`` it reads. False when the
    notebook is not bound yet (the caller says what is pending)."""
    a, raw = cx.act, cx.act.raw_properties
    path = raw.get("pythonFile")
    name = _bound_notebook_name(cx, path)
    if not name:
        return False
    entry = cx.pc.project.workloads.get(path.lower()) if isinstance(path, str) else None
    read = {p.name for p in (entry.parameters if entry is not None else []) if p.mapped}
    tp: dict[str, Any] = {"notebookId": cx.item("notebook", name, f"The Fabric notebook migrated from Databricks Python file '{path}'."),
                          "workspaceId": cx.workspace()}
    params: dict[str, Any] = {}
    for i, v in enumerate(raw.get("parameters") or []):
        key = f"argv_{i + 1}"
        if key not in read:
            cx.dropped(f"typeProperties.parameters[{i}]", "the migrated notebook never reads this argument")
            continue
        params[key] = {"value": cx.tree(v, f"typeProperties.parameters[{i}]", f"typeProperties.parameters.{key}.value"), "type": "string"}
        cx.mapping(f"typeProperties.parameters[{i}]", f"typeProperties.parameters.{key}", "python_argument_to_parameter")
    if params:
        tp["parameters"] = params
    for key in raw:
        if key not in ("pythonFile", "parameters"):
            cx.dropped(f"typeProperties.{key}", "a Databricks setting with no Fabric notebook activity equivalent (libraries go to a Fabric Environment)")
    out = cx.add(cx.envelope(a.name, "TridentNotebook", tp))
    cx.cover(Op.external_execution, out)
    cx.strategy, cx.disposition = ConversionStrategy.alternative, "replace"
    cx.summary = f"DatabricksSparkPython '{a.name}' -> Fabric Notebook activity running the migrated file {name}."
    return True


def _jar_as_spark_job(cx: ActivityBuilder) -> bool:
    """A Databricks JAR activity whose Spark job definition was generated (the JAR is in OneLake / ADLS), approved and created in this
    workspace: a Spark job definition activity. False when it is not bound yet."""
    a, raw = cx.act, cx.act.raw_properties
    main = raw.get("mainClassName")
    if not isinstance(main, str) or not main:
        return False
    name = main.rsplit(".", 1)[-1]
    sjd = cx.item("sparkjob", name, f"The Fabric Spark job definition that runs JAR main class '{main}'.")
    if sjd.startswith("<"):
        return False
    out = cx.add(cx.envelope(a.name, "FabricSparkJobDefinition", {"sparkJobDefinitionId": sjd, "workspaceId": cx.workspace()}))
    cx.mapping("typeProperties.mainClassName", "sparkJobDefinition.mainClass", "jar_to_sjd")
    for key in raw:
        if key not in ("mainClassName", "parameters", "libraries"):
            cx.dropped(f"typeProperties.{key}", "a Databricks setting with no Spark job definition equivalent")
    cx.cover(Op.external_execution, out)
    cx.strategy, cx.disposition = ConversionStrategy.alternative, "replace"
    cx.summary = f"DatabricksSparkJar '{a.name}' -> Fabric Spark job definition activity running {main}."
    return True


def convert_databricks_other(cx: ActivityBuilder) -> None:
    t = cx.act.type
    python = "Python" in (t or "")
    if cx.choice("spark") != "databricks":  # migrated to Fabric unless the activity mapping keeps it on Databricks
        if (_python_as_fabric_notebook(cx) if python else _jar_as_spark_job(cx)):
            return
        if cx.choice("spark") == "fabric" or cx.pc.project.workloads:
            what = ("its Python file runs as a Fabric notebook" if python else "its JAR runs as a Fabric Spark job definition")
            how = ("Generate it (Convert > Translate the code, reading the file from DBFS), approve it on the Deploy step (Deploy creates it), then convert again."
                   if python else "Put the JAR in OneLake / ADLS (or name its abfss:// library), generate and approve the Spark job definition; "
                   "Deploy creates it, then convert again.")
            return _block(cx, "databricks_python_pending" if python else "databricks_jar_pending",
                          f"{what}, which is not approved and in this Fabric workspace yet.", how,
                          "Set 'chosen' to databricks in the activity mapping to recreate the task on the Fabric Azure Databricks activity.",
                          disposition="replace")
    _block(cx, "databricks_jar_python",
           f"the structure of Fabric's Databricks {'Spark JAR' if 'Jar' in (t or '') else 'Python'} task settings is "
           "not documented, so a faithful configuration cannot be generated.",
           "Create the equivalent task on the Fabric Azure Databricks activity (it supports Notebook, Jar and Python) "
           "using the original main class / python file and parameters.",
           "Wrap the job as a Databricks notebook and use the notebook mapping.", disposition="reuse_externally")


register(rule_from_catalog("databricks_notebook", convert_databricks_notebook))
_JOB_NOT_GENERATED = ("Fabric's Azure Databricks activity has a Job type, but only its portal settings are documented (a job "
                      "picked from a list, plus job parameters), not the JSON property names, so a faithful configuration "
                      "cannot be generated")


def _reads_output_of(cx: ActivityBuilder, name: str) -> list[str]:
    """The other activities of this pipeline whose properties read ``activity('<name>')``."""
    from adf2fabric.agent.discovery.adf_semantic.pipeline_analysis import walk

    pattern = re.compile(r"activity\(\s*'" + re.escape(name) + r"'\s*\)", re.IGNORECASE)
    return sorted({a.name for a in walk(cx.pc.pipeline.activities)
                   if a.name != name and pattern.search(json.dumps(a.raw_properties, default=str))})


def _task_parameters(cx: ActivityBuilder, shape: Any, t: dict) -> dict:
    """What the task's Fabric notebook receives: each parameter its generated notebook reads, with the value the job gives it
    (a literal, or the job parameter's value as the ADF activity passes it, converted like any expression). The shape is the one
    a live Fabric run confirmed on 2026-10-22 (``{value, type}``, an Expression value reaching the notebook)."""
    passed = cx.act.raw_properties.get("jobParameters")
    entry = cx.pc.project.workloads.get((databricks_jobs.code_path(t) or "").lower())
    read = {p.name for p in (entry.parameters if entry is not None else []) if p.mapped}
    out: dict = {}
    for name, source in (shape.parameters.get(t["key"]) or {}).items():
        origin = f"job {source[1]}" if source[0] == "job" else f"task '{t['key']}' {'argument' if name.startswith('argv_') else 'parameter'} {name}"
        if name not in read:
            if source[0] != "job":  # a job parameter reaches every notebook task; only one the task is given explicitly is a drop
                cx.dropped(f"databricks job {origin}", "the migrated notebook never reads this parameter")
            continue
        value = databricks_jobs.fabric_value(source, shape, passed)
        if source[0] == "job" and isinstance(passed, dict) and source[1] in passed:
            out[name] = {"value": cx.tree(value, f"typeProperties.jobParameters.{source[1]}", f"typeProperties.parameters.{name}.value"),
                         "type": "string"}
            cx.mapping(f"typeProperties.jobParameters.{source[1]}", f"typeProperties.parameters.{name}", "job_parameter_to_parameter")
        else:  # a literal: a leading @ would make Fabric read it as an expression, so it is escaped as @@ (ADF's own escape)
            out[name] = {"value": "@" + value if isinstance(value, str) and value.startswith("@") else value, "type": "string"}
            cx.mapping(f"databricks job {origin}", f"typeProperties.parameters.{name}", "job_definition_value_to_parameter",
                       "the value is in the Databricks job's definition, read by workloads-assess")
    return out


def _databricks_job_as_fabric_notebooks(cx: ActivityBuilder, shape: Any, struct: dict) -> None:
    """Run the job's notebook and Python file tasks as Fabric Notebook activities, in the job's task order, instead of calling Databricks.

    One task keeps the activity's name. Several tasks become ``<activity>_<task key>``, wired as the job wires them
    (``ALL_SUCCESS`` -> Succeeded, ``ALL_DONE`` -> Completed); the activity's own dependencies attach to the tasks that
    start the job, and what depended on the activity waits for the tasks that end it. Each notebook receives its task's
    parameters (``_task_parameters``).
    """
    a = cx.act
    single = len(shape.tasks) == 1
    comp_of: dict[str, str] = {}
    first: Optional[dict] = None
    for t in shape.tasks:
        comp_of[t["key"]] = databricks_jobs.task_activity_name(a.name, t["key"], single)
        if not single:
            cx.pc.reserve(comp_of[t["key"]])
    for t in shape.tasks:
        path = databricks_jobs.code_path(t)
        nb = _bound_notebook_name(cx, path)
        what = "Python file" if t.get("kind") == "spark_python" else "notebook"
        tp = {"notebookId": cx.item("notebook", nb, f"The Fabric notebook that runs task '{t['key']}' (Databricks {what} "
                                                    f"'{path}') of Databricks job {struct.get('job_id')}."),
              "workspaceId": cx.workspace()}
        params = _task_parameters(cx, shape, t)
        if params:
            tp["parameters"] = params
        cfg = cx.envelope(comp_of[t["key"]], "TridentNotebook", tp, primary=first is None)
        if first is None:
            first = cfg
        else:
            for k in ("policy", "state", "onInactiveMarkAs"):
                if k in first:
                    cfg[k] = json.loads(json.dumps(first[k]))
        cond = databricks_jobs.RUN_IF_CONDITION[t["run_if"]]
        cfg["dependsOn"] = [{"activity": comp_of[d["task_key"]], "dependencyConditions": [cond]} for d in t.get("depends_on") or []]
        cx.add(cfg)
    cx.entry = [comp_of[t["key"]] for t in shape.tasks if not t.get("depends_on")]
    cx.exit = [comp_of[k] for k in databricks_jobs.terminal_tasks(shape)]
    cx.mapping("typeProperties.jobId", "typeProperties.notebookId", "job_notebook_tasks_bound",
               f"job {struct.get('job_id')}: {len(shape.tasks)} notebook / Python file task(s), read from the job's definition")
    cx.cover(Op.external_execution, *comp_of.values())
    readers = _reads_output_of(cx, a.name)
    if readers:
        cx.manual("databricks_job_output",
                  f"{', '.join(readers)} read the output of '{a.name}' (a Databricks job run); "
                  + ("a Fabric notebook activity's output has a different shape." if single
                     else f"'{a.name}' is now {len(shape.tasks)} notebook activities, so that reference no longer resolves."),
                  "Point those expressions at the notebook activity whose output they need "
                  "(its exit value is activity('<name>').output.result.exitValue).")
    cx.strategy = ConversionStrategy.alternative if single else ConversionStrategy.composite
    cx.disposition = "replace"
    cx.summary = (f"DatabricksJob '{a.name}' (job {struct.get('job_id')}) -> "
                  + (f"Fabric Notebook activity '{a.name}'" if single else
                     f"{len(shape.tasks)} Fabric Notebook activities ({', '.join(comp_of.values())}) wired as the job's tasks")
                  + " bound to the deployed notebooks; check their storage access, lakehouse and environment.")


def convert_databricks_job(cx: ActivityBuilder) -> None:
    raw = cx.act.raw_properties
    if cx.choice("spark") == "databricks":
        return _block(cx, "databricks_job", f"{_JOB_NOT_GENERATED}, and the activity mapping chose to keep it on Azure Databricks.",
                      "Create the Job task on the Fabric Azure Databricks activity (Settings > Job) with the original job and job parameters.",
                      "Set 'chosen' to fabric in the activity mapping to run the job's tasks as Fabric notebooks.", disposition="reuse_externally")
    job_id = databricks_jobs.job_id_of(raw)
    struct = cx.pc.project.databricks_jobs.get(job_id) if job_id else None
    if struct is None:
        why = ("its jobId is an expression or missing, so the job it runs is not known" if not job_id else
               f"the definition of job {job_id} has not been read (workloads-assess with a Databricks credential reads it)")
    else:
        shape = databricks_jobs.fabric_shape(struct, raw.get("jobParameters"))
        unbound = [t["key"] for t in shape.tasks if not _bound_notebook_name(cx, databricks_jobs.code_path(t))]
        single = len(shape.tasks) == 1
        clash = [n for n in (databricks_jobs.task_activity_name(cx.act.name, t["key"], single) for t in shape.tasks)
                 if not single and n.lower() in cx.pc.names]
        # which parameters a task's notebook reads is known only from its approved, deployed workload record
        unknown = [t["key"] for t in shape.tasks if shape.parameters.get(t["key"])
                   and (databricks_jobs.code_path(t) or "").lower() not in cx.pc.project.workloads]
        if shape.reasons:
            why = f"Fabric notebooks cannot run job {job_id}: " + "; ".join(shape.reasons)
        elif clash:
            why = (f"the activity name(s) {', '.join(clash)} its tasks would get are already used in the pipeline, and the "
                   "notebooks' run evidence is matched by that name")
        elif unbound:
            # not a missing feature: the job DOES run as Fabric notebooks once they are in this workspace. Say that, and list each notebook
            # as an item this workspace needs (the Convert step offers to create a generated one there, and Deploy creates approved ones).
            for t in shape.tasks:
                if t["key"] in unbound:
                    cx.item("notebook", databricks_jobs.notebook_name(databricks_jobs.code_path(t)),
                            f"The Fabric notebook that runs task '{t['key']}' of Databricks job {job_id}; it is not in this workspace yet.")
            return _block(cx, "databricks_job_notebooks_pending",
                          f"job {job_id} runs as Fabric notebooks, but the notebook of task(s) {', '.join(unbound)} is not in this Fabric "
                          "workspace yet (notebook ids are kept per workspace).",
                          "Deploy creates the generated, approved notebooks in this workspace first and converts again; or create or bind "
                          "them on the Convert / Deploy step, then convert again.",
                          disposition="replace")
        elif unknown:
            why = (f"task(s) {', '.join(unknown)} of job {job_id} pass parameters, and the notebook is not an approved, deployed "
                   "workload of this project, so which parameters it reads is not known")
        else:
            return _databricks_job_as_fabric_notebooks(cx, shape, struct)
    _block(cx, "databricks_job", f"{_JOB_NOT_GENERATED}, and {why}.",
           "Create the Job task on the Fabric Azure Databricks activity (Settings > Job) with the original job and "
           "job parameters.",
           "Migrate the job's notebook tasks to Fabric notebooks (workloads-assess / -generate / -approve / -deploy) "
           "and convert again.", disposition="reuse_externally")


register(rule_from_catalog("databricks_job", convert_databricks_job))
register(rule_from_catalog("databricks_jar_python", convert_databricks_other))


# --- HDInsight -------------------------------------------------------------------------------------------------------


def _hdinsight_spark_job_name(cx: ActivityBuilder) -> str:
    """The Fabric Spark job definition's name for this HDInsight Spark activity: its generated workload's display name when there is one
    (the workload engine names it after the entry file), else the entry file's stem."""
    me = f"{cx.pc.pipeline.name}/{cx.act.name}".lower()
    for w in cx.pc.project.workloads.values():
        if getattr(w.kind, "value", w.kind) == "hdinsight_spark" and me in {u.lower() for u in w.used_by}:
            return w.artifact.display_name or w.name
    entry = str(cx.act.raw_properties.get("entryFilePath") or cx.act.name)
    return entry.rstrip("/").rsplit("/", 1)[-1].rsplit(".", 1)[0] or cx.act.name


def _hdinsight_spark_as_sjd(cx: ActivityBuilder) -> None:
    """HDInsight Spark -> a Fabric Spark job definition that runs the same file (generated by the workload engine, approved by a person,
    created by workloads-deploy). Until its id is bound in this workspace, a fail-fast placeholder names what is missing."""
    a, raw = cx.act, cx.act.raw_properties
    job = _hdinsight_spark_job_name(cx)
    sjd = cx.item("sparkjob", job, f"The Fabric Spark job definition that runs HDInsight Spark job '{job}' (rootPath + entryFilePath).")
    if sjd.startswith("<"):
        return _block(cx, "hdinsight_spark_job_pending",
                      f"its job runs as the Fabric Spark job definition '{job}', which is not in this Fabric workspace yet.",
                      "Generate it (workloads-generate, or Convert > Translate the code > Generate Fabric notebooks), have a person approve it, create it "
                      "with workloads-deploy --resolutions conversion/resolutions.json, then convert again.",
                      "Recreate the job on the Fabric HDInsight activity using the original program settings.", disposition="replace")
    tp: dict[str, Any] = {"sparkJobDefinitionId": sjd, "workspaceId": cx.workspace()}
    cx.mapping("typeProperties.rootPath/entryFilePath", "sparkJobDefinition.executableFile", "hdinsight_file_to_sjd",
               "the main file is referenced in place by the Spark job definition")
    for src, dst in (("className", "mainClass"), ("arguments", "commandLineArguments")):
        if src in raw:
            cx.mapping(f"typeProperties.{src}", f"sparkJobDefinition.{dst}", "hdinsight_to_sjd")
    for key in raw:
        if key not in ("rootPath", "entryFilePath", "className", "arguments", "sparkJobLinkedService"):
            cx.dropped(f"typeProperties.{key}", "an HDInsight cluster setting (sparkConfig, proxyUser, getDebugInfo) with no Spark job "
                       "definition equivalent; set Spark properties in a Fabric Environment")
    name = cx.add(cx.envelope(a.name, "FabricSparkJobDefinition", tp))
    cx.cover(Op.external_execution, name)
    cx.strategy = ConversionStrategy.alternative
    cx.disposition = "replace"
    cx.summary = f"HDInsightSpark '{a.name}' -> Fabric Spark job definition activity running '{job}' (the same file, on Fabric Spark)."


def convert_hdinsight(cx: ActivityBuilder) -> None:
    a = cx.act
    kind = {"hdinsighthive": "Hive", "hdinsightpig": "Pig", "hdinsightmapreduce": "MapReduce",
            "hdinsightstreaming": "Streaming", "hdinsightspark": "Spark"}[(a.type or "").lower()]
    if kind == "Spark":
        return _hdinsight_spark_as_sjd(cx)
    ls = _ls(cx)
    if kind in ("MapReduce", "Streaming", "Spark") or not ls:
        return _block(
            cx, "hdinsight_program_settings",
            f"the {kind} program settings (jar/class, mapper/reducer, entry file) have no documented Fabric "
            "property, so the job cannot be configured faithfully." if kind != "Hive" and kind != "Pig"
            else "it has no HDInsight linked service.",
            "Recreate the job on the Fabric HDInsight activity using the original program settings.",
            "Move Spark workloads to a Fabric notebook or Spark job definition.", disposition="reuse_externally")
    raw = a.raw_properties
    tp: dict[str, Any] = {"hdiActivityType": kind}
    for key in ("arguments", "getDebugInfo", "defines", "variables", "queryTimeout"):
        if key in raw:
            tp[key] = cx.tree(raw[key], f"typeProperties.{key}", f"typeProperties.{key}")
            cx.mapping(f"typeProperties.{key}", f"typeProperties.{key}", "passthrough")
    script_ls = _ref(raw.get("scriptLinkedService"))
    if "scriptPath" in raw or script_ls:
        settings: dict[str, Any] = {}
        if "scriptPath" in raw:
            settings["scriptPath"] = cx.tree(raw["scriptPath"], "typeProperties.scriptPath",
                                             "typeProperties.scriptSettings.scriptPath")
        if script_ls:
            settings["externalReferences"] = {"connection": cx.connection(script_ls, "HDInsight script storage")}
        tp["scriptSettings"] = settings
        cx.mapping("typeProperties.scriptPath/scriptLinkedService", "typeProperties.scriptSettings", "script_settings")
    for key in raw:
        if key not in ("arguments", "getDebugInfo", "defines", "variables", "queryTimeout", "scriptPath",
                       "scriptLinkedService"):
            cx.dropped(f"typeProperties.{key}", "not a documented Fabric HDInsight property")
    name = cx.add(cx.envelope(a.name, "AzureHDInsight", tp, connection=cx.connection(ls)))
    cx.cover(Op.external_execution, name)
    cx.strategy = ConversionStrategy.transformed
    cx.disposition = "reuse_externally"
    cx.summary = f"HDInsight{kind} '{a.name}' -> Fabric HDInsight activity (type {kind}) on the same cluster."


register(rule_from_catalog("hdinsight", convert_hdinsight))


# --- Custom (Azure Batch) ----------------------------------------------------------------------------------------------


def convert_custom(cx: ActivityBuilder) -> None:
    a, raw = cx.act, cx.act.raw_properties
    batch = _ls(cx)
    if not batch or "command" not in raw:
        return _block(cx, "custom_incomplete", "it has no Azure Batch linked service or no command.",
                      "Complete the activity in the source and re-convert.", disposition="reuse_externally")
    conn = cx.connection(batch, "Azure Batch")
    tp = carry(cx, ("command", "folderPath", "extendedProperties", "retentionTimeInDays", "autoUserSpecification"),
               skip=("resourceLinkedService", "referenceObjects"))
    tp["externalReferences"] = {"connection": conn}
    extra: dict[str, Any] = {}
    res = _ref(raw.get("resourceLinkedService"))
    if res:
        extra["staging"] = {"externalReferences": {"connection": cx.connection(res, "Azure Batch resource storage")}}
        cx.mapping("typeProperties.resourceLinkedService", "staging.externalReferences.connection",
                   "linked_service_to_connection")
    if "referenceObjects" in raw:
        cx.dropped("typeProperties.referenceObjects", "linked services/datasets passed to the custom activity do not "
                   "exist in Fabric", manual="Pass the needed values through extendedProperties or parameters.")
    name = cx.add(cx.envelope(a.name, "Custom", tp, connection=conn, extra=extra))
    cx.cover(Op.external_execution, name)
    cx.strategy = ConversionStrategy.transformed
    cx.disposition = "reuse_externally"
    cx.summary = f"Custom '{a.name}' -> Fabric Azure Batch (Custom) activity running {tp.get('command')!r}."


register(rule_from_catalog("custom", convert_custom))


# --- Azure ML / Kusto ----------------------------------------------------------------------------------------------------


def convert_aml_pipeline(cx: ActivityBuilder) -> None:
    a = cx.act
    ls = _ls(cx)
    if not ls:
        return _block(cx, "aml_no_linked_service", "it has no Azure ML linked service.", disposition="reuse_externally")
    tp = carry(cx, ("mlPipelineId", "mlPipelineEndpointId", "version", "experimentName", "mlPipelineParameters",
                    "dataPathAssignments", "mlParentRunId", "continueOnStepFailure"))
    cfg = cx.envelope(a.name, "AzureMLExecutePipeline", tp, connection=cx.connection(ls))
    cfg.setdefault("policy", {})  # the Fabric table marks policy required for this type
    name = cx.add(cfg)
    cx.cover(Op.external_execution, name)
    cx.strategy = ConversionStrategy.transformed
    cx.disposition = "reuse_externally"
    cx.summary = f"AzureMLExecutePipeline '{a.name}' -> Fabric Azure Machine Learning activity (same published pipeline)."


def convert_aml_deprecated(cx: ActivityBuilder) -> None:
    _block(cx, "aml_deprecated", f"{cx.act.type} is deprecated in ADF and not available in Fabric.",
           "Publish the model as an Azure ML pipeline or batch endpoint and call it with the Fabric Azure Machine "
           "Learning activity.", disposition="redesign")


def convert_kusto(cx: ActivityBuilder) -> None:
    a = cx.act
    ls = _ls(cx)
    if not ls or "command" not in a.raw_properties:
        return _block(cx, "kusto_incomplete", "it has no linked service or no command.", disposition="reuse_externally")
    tp = carry(cx, ("command", "commandTimeout"))
    name = cx.add(cx.envelope(a.name, "KustoQueryLanguage", tp, connection=cx.connection(ls)))
    cx.cover(Op.transform, name)
    cx.strategy = ConversionStrategy.transformed
    cx.disposition = "reuse_externally"
    cx.manual("kusto_database", "The database is part of the ADF linked service, which is not read.",
              "Set the database on the Fabric KQL activity.")
    cx.summary = f"AzureDataExplorerCommand '{a.name}' -> Fabric KQL activity running the same control command."


register(rule_from_catalog("azure_ml", convert_aml_pipeline))
register(rule_from_catalog("azure_ml_deprecated", convert_aml_deprecated))
register(rule_from_catalog("kusto", convert_kusto))


# --- Fabric-item scaffolds: Synapse notebook, Spark job, data flows ------------------------------------------------------------


def convert_synapse_notebook(cx: ActivityBuilder) -> None:
    a, raw = cx.act, cx.act.raw_properties
    nb = _ref(raw.get("notebook")) or "notebook"
    params: dict[str, Any] = {}
    for k, v in (raw.get("parameters") or {}).items():
        params[k] = cx.tree(v, f"typeProperties.parameters.{k}", f"typeProperties.parameters.{k}")
        cx.mapping(f"typeProperties.parameters.{k}", f"typeProperties.parameters.{k}", "passthrough")
    notebook_id = cx.item("notebook", nb, f"The Fabric notebook migrated from Synapse notebook '{nb}'.")
    bound = not notebook_id.startswith("<")  # a real id came from the resolutions file: the notebook is already in Fabric
    tp: dict[str, Any] = {
        "notebookId": notebook_id,
        "workspaceId": cx.workspace(),
    }
    if params:
        tp["parameters"] = params
    for key in raw:
        if key not in ("notebook", "parameters"):
            cx.dropped(f"typeProperties.{key}", "Spark pool / executor / configuration settings do not map to the "
                       "Fabric notebook activity (they belong to a Fabric environment)")
    name = cx.add(cx.envelope(a.name, "TridentNotebook", tp))
    cx.cover(Op.external_execution, name)
    cx.strategy = ConversionStrategy.alternative
    cx.disposition = "replace"
    if bound:
        cx.summary = (f"SynapseNotebook '{a.name}' -> Fabric Notebook activity bound to the deployed notebook "
                      f"{notebook_id}; check its content, lakehouse and environment.")
        return
    cx.manual("synapse_notebook_migrate", f"Synapse notebook '{nb}' must be migrated to a Fabric notebook.",
              f"Import '{nb}' into the Fabric workspace, attach a lakehouse/environment, then bind its item id.")
    cx.alternative("Run the notebook content as a Spark job definition if it is a packaged job.")
    cx.summary = f"SynapseNotebook '{a.name}' -> Fabric Notebook activity (scaffold) for '{nb}'; the notebook must be migrated."


def convert_spark_job(cx: ActivityBuilder) -> None:
    a, raw = cx.act, cx.act.raw_properties
    job = _ref(raw.get("sparkJob")) or "sparkjob"
    tp: dict[str, Any] = {
        "sparkJobDefinitionId": cx.item("sparkjob", job, f"The Fabric Spark job definition migrated from '{job}'."),
        "workspaceId": cx.workspace(),
    }
    for src, dst in (("file", "executableFile"), ("className", "mainClass")):
        if src in raw:
            tp[dst] = cx.tree(raw[src], f"typeProperties.{src}", f"typeProperties.{dst}")
            cx.mapping(f"typeProperties.{src}", f"typeProperties.{dst}", "renamed")
    if isinstance(raw.get("args"), list):
        tp["commandLineArguments"] = " ".join(str(x) for x in raw["args"] if not isinstance(x, (dict, list)))
        cx.mapping("typeProperties.args", "typeProperties.commandLineArguments", "joined")
    for key in raw:
        if key not in ("sparkJob", "file", "className", "args"):
            cx.dropped(f"typeProperties.{key}", "pool/executor/configuration settings belong to the Fabric Spark job "
                       "definition and environment")
    name = cx.add(cx.envelope(a.name, "FabricSparkJobDefinition", tp))
    cx.cover(Op.external_execution, name)
    cx.strategy = ConversionStrategy.alternative
    cx.disposition = "replace"
    if not tp["sparkJobDefinitionId"].startswith("<"):  # migrated (generated from the Synapse definition, approved, created by Deploy) and bound
        cx.summary = f"SparkJob '{a.name}' -> Fabric Spark job definition activity bound to the migrated definition '{job}'."
        return
    cx.manual("spark_job_migrate", f"Spark job definition '{job}' must be recreated in Fabric.",
              "Generate it from the Synapse definition (Convert > Translate the code), approve it on the Deploy step (Deploy creates it), or create it by "
              "hand and bind its item id.")
    cx.summary = f"SparkJob '{a.name}' -> Fabric Spark job definition activity (scaffold) for '{job}'."


def _dataflow_parameter(cx: ActivityBuilder, name: str, v: Any) -> Any:
    """A data flow parameter the activity passes, as the notebook activity takes it: a pipeline expression stays an expression; a data
    flow literal ('text', 12, true) becomes its plain value. Anything else (a data flow expression) is not translated: None."""
    if isinstance(v, dict) and v.get("type") == "Expression" and isinstance(v.get("value"), str):
        text = v["value"].strip()
        if text.startswith("@"):
            return cx.tree(v, f"typeProperties.dataflow.parameters.{name}", f"typeProperties.parameters.{name}.value")
        m = re.fullmatch(r"'((?:[^'\\]|\\.)*)'|(-?\d+(?:\.\d+)?)[lL]?|(true|false)", text)
        if m:
            return m.group(1) if m.group(1) is not None else (m.group(2) or m.group(3))
        return None
    return v if isinstance(v, (str, int, float, bool)) else None


def convert_dataflow(cx: ActivityBuilder) -> None:
    a, raw = cx.act, cx.act.raw_properties
    df = a.configuration.get("dataflow") or _ref(raw.get("dataflow")) or "dataflow"
    if a.type == "ExecuteDataFlow" and cx.choice("dataflow") != "dataflow_gen2":  # the activity mapping may choose Dataflow Gen2
        return _dataflow_as_notebook(cx, df)
    return _dataflow_gen2(cx, df)


def _dataflow_as_notebook(cx: ActivityBuilder, df: str) -> None:
    """A mapping data flow runs as the Fabric notebook its script was translated into (agent/workloads/dataflow.py), once a person has
    approved it and it is in this workspace; until then that notebook is an item the workspace needs and Deploy creates it."""
    a, raw = cx.act, cx.act.raw_properties
    entry = cx.pc.project.workloads.get(df.lower())
    bound = _bound_notebook_name(cx, df)
    if not bound:
        cx.item("notebook", df, f"The Fabric notebook translated from data flow '{df}'; it is not in this workspace yet.")
        return _block(cx, "dataflow_notebook_pending",
                      f"data flow '{df}' runs as the Fabric notebook translated from its script, which is not in this Fabric workspace yet.",
                      "Translate it (workloads-generate), have a person approve the notebook (workloads-approve), then Deploy: it creates the "
                      "notebook in this workspace first and converts again.", disposition="replace")
    tp: dict[str, Any] = {"notebookId": cx.item("notebook", df, f"The Fabric notebook translated from data flow '{df}'."),
                          "workspaceId": cx.workspace()}
    dfraw = raw.get("dataflow") if isinstance(raw.get("dataflow"), dict) else {}
    read = {p.name for p in (entry.parameters if entry is not None else []) if p.mapped}
    params: dict[str, Any] = {}
    for k, v in (dfraw.get("parameters") or {}).items():
        value = _dataflow_parameter(cx, k, v)
        if k not in read:
            cx.dropped(f"typeProperties.dataflow.parameters.{k}", "the translated notebook has no parameter of that name")
        elif value is None:
            cx.manual("dataflow_parameter_expression", f"Data flow parameter '{k}' is passed as a data flow expression, which is not translated.",
                      f"Pass '{k}' as a pipeline expression or a literal on the Notebook activity.")
        else:
            params[k] = {"value": value, "type": "string"}
            cx.mapping(f"typeProperties.dataflow.parameters.{k}", f"typeProperties.parameters.{k}", "dataflow_parameter_to_parameter")
    if params:
        tp["parameters"] = params
    for key in raw:
        if key != "dataflow":
            cx.dropped(f"typeProperties.{key}", "the data flow's own Spark compute, staging and trace settings do not apply to a Fabric "
                       "notebook (its compute is the workspace's Spark runtime or Environment)")
    name = cx.add(cx.envelope(a.name, "TridentNotebook", tp))
    cx.mapping("typeProperties.dataflow.referenceName", "typeProperties.notebookId", "dataflow_translated_to_notebook")
    cx.cover(Op.transform, name)
    cx.strategy = ConversionStrategy.alternative
    cx.disposition = "replace"
    cx.summary = f"ExecuteDataFlow '{a.name}' -> Fabric Notebook activity running the notebook translated from data flow '{df}'."


def _dataflow_gen2(cx: ActivityBuilder, df: str) -> None:
    a, raw = cx.act, cx.act.raw_properties
    params = {}
    dfraw = raw.get("dataflow") if isinstance(raw.get("dataflow"), dict) else {}
    for k, v in (dfraw.get("parameters") or {}).items():
        params[k] = cx.tree(v, f"typeProperties.dataflow.parameters.{k}", f"typeProperties.parameters.{k}")
        cx.mapping(f"typeProperties.dataflow.parameters.{k}", f"typeProperties.parameters.{k}", "passthrough")
    tp: dict[str, Any] = {
        "dataflowId": cx.item("dataflow", df, f"The Fabric Dataflow Gen2 that replaces data flow '{df}'."),
        "workspaceId": cx.workspace(),
    }
    if params:
        tp["parameters"] = params
    for key in raw:
        if key not in ("dataflow",):
            cx.dropped(f"typeProperties.{key}", "Spark compute/staging/trace settings of a mapping data flow do not "
                       "apply to a Dataflow Gen2 refresh")
    name = cx.add(cx.envelope(a.name, "RefreshDataFlow", tp))
    cx.cover(Op.transform, name)
    cx.strategy = ConversionStrategy.alternative
    cx.disposition = "replace"
    if not tp["dataflowId"].startswith("<"):  # the Dataflow Gen2 generated from this data flow's Power Query script is in the workspace
        cx.manual("dataflow_destination", f"Dataflow Gen2 '{df}' was generated from the data flow's Power Query script; its sign-in and output "
                  "destination are not part of a generated definition (Microsoft documents neither).",
                  "Open the Dataflow Gen2 in Fabric, sign in its source connections and set the output destination the ADF sink wrote to.")
        cx.summary = f"{a.type} '{a.name}' -> Fabric Dataflow activity refreshing the Dataflow Gen2 generated from '{df}'."
        return
    cx.manual("dataflow_reauthor",
              f"Data flow '{df}' is not converted automatically: its transformation graph is not part of the pipeline.",
              "Upgrade it with Fabric's built-in Mapping Data Flow upgrade (Dataflow Gen2 with MDF transforms, "
              "preview) or re-author it, then bind the Dataflow item id.")
    cx.alternative("Re-implement the transformation as a Fabric notebook (Spark).")
    cx.alternative("Use Power Query in Dataflow Gen2 as a redesign option.")
    cx.summary = f"{a.type} '{a.name}' -> Fabric Dataflow activity (scaffold) refreshing a Dataflow Gen2 for '{df}'."


def convert_ssis(cx: ActivityBuilder) -> None:
    """An Execute SSIS package activity runs as the Fabric notebook its package was translated into (agent/workloads/ssis.py), once a person has
    approved it and it is in this workspace; until then that notebook is an item the workspace needs and Deploy creates. Fabric's own Invoke
    SSIS package activity has no documented JSON, so the package is translated instead (the user's decision, 2026-11-18)."""
    from adf2fabric.agent.workloads import ssis

    a, raw = cx.act, cx.act.raw_properties
    ltype, path = ssis.package_location(raw)
    inline = ltype == "InlinePackage" or path.lstrip().startswith("<")
    if not path and not inline:
        return _block(cx, "ssis_unsupported", "The Execute SSIS package activity names no literal package path (or computes it at run time).",
                      "Give the activity a literal packageLocation path so its package can be translated to a Fabric notebook.", disposition="redesign")
    base = a.name if inline else re.split(r"[\\/]", path)[-1]
    name = re.sub(r"\.dtsx$", "", base or a.name, flags=re.I)
    entry = cx.pc.project.workloads.get(("inline:" + cx.pc.pipeline.name + "/" + a.name if inline else path).lower())
    if not _bound_notebook_name(cx, name):
        cx.item("notebook", name, f"The Fabric notebook translated from SSIS package '{path if not inline else a.name}'; it is not in this workspace yet.")
        return _block(cx, "ssis_notebook_pending",
                      f"SSIS package '{path if not inline else a.name}' runs as the Fabric notebook translated from it, which is not in this Fabric workspace yet "
                      "(Fabric's Invoke SSIS package activity has no documented JSON).",
                      "Translate it (workloads-generate with the .dtsx supplied), have a person approve the notebook (workloads-approve), then Deploy: it creates the "
                      "notebook in this workspace first and converts again.", disposition="replace")
    tp: dict[str, Any] = {"notebookId": cx.item("notebook", name, f"The Fabric notebook translated from SSIS package '{path}'."), "workspaceId": cx.workspace()}
    read = {p.name for p in (entry.parameters if entry is not None else []) if p.mapped}
    params: dict[str, Any] = {}

    def give(adf_name: str, target: Optional[str], v: Any, source: str) -> None:
        value = v.get("value") if isinstance(v, dict) and "value" in v else v
        if isinstance(value, dict) and value.get("type") == "Expression":
            value = cx.tree(value, source, f"typeProperties.parameters.{target}.value")
        if target is None or target not in read:
            cx.dropped(source, "the translated notebook has no parameter for it (the package does not declare it, or a notebook cannot take it)")
        elif isinstance(value, dict) and value.get("type") in ("SecureString", "AzureKeyVaultSecret"):
            cx.manual("ssis_secret_parameter", f"'{adf_name}' is a secret; it cannot be passed as a notebook parameter value from the pipeline.",
                      f"Pass '{target}' from Azure Key Vault when the notebook runs (notebookutils.credentials.getSecret).")
        elif not isinstance(value, (str, int, float, bool, dict)):
            cx.manual("ssis_parameter_value", f"'{adf_name}' has a value the converter cannot pass.", f"Pass '{target}' on the Notebook activity.")
        else:
            params[target] = {"value": value, "type": "string"}
            cx.mapping(source, f"typeProperties.parameters.{target}", "ssis_parameter_to_parameter")

    for key in ("packageParameters", "projectParameters"):
        for k, v in (raw.get(key) or {}).items():
            give(k, ssis.package_param(k), v, f"typeProperties.{key}.{k}")
    for k, v in (raw.get("propertyOverrides") or {}).items():
        give(k, ssis.variable_param(k), v, f"typeProperties.propertyOverrides.{k}")
    for key in ("packageConnectionManagers", "projectConnectionManagers"):
        for cmname, props in (raw.get(key) or {}).items():
            for prop, v in (props or {}).items():
                give(f"{cmname}.{prop}", ssis.cm_param(cmname, prop), v, f"typeProperties.{key}.{cmname}.{prop}")
    if params:
        tp["parameters"] = params
    handled = ("packageLocation", "packageParameters", "projectParameters", "propertyOverrides", "packageConnectionManagers", "projectConnectionManagers")
    for key in raw:
        if key not in handled:
            cx.dropped(f"typeProperties.{key}", "the Azure-SSIS integration runtime's own settings (runtime, logging level, execution credential, environment, log "
                       "location) do not apply to a Fabric notebook")
    if a.linked_service_refs:
        cx.dropped("connectVia", "the Azure-SSIS integration runtime is not used by the notebook")
    name_ = cx.add(cx.envelope(a.name, "TridentNotebook", tp))
    cx.mapping("typeProperties.packageLocation", "typeProperties.notebookId", "ssis_translated_to_notebook")
    cx.cover(Op.external_execution, name_)
    cx.strategy = ConversionStrategy.alternative
    cx.disposition = "replace"
    cx.summary = f"ExecuteSSISPackage '{a.name}' -> Fabric Notebook activity running the notebook translated from SSIS package '{path if not inline else a.name}'."


def convert_usql(cx: ActivityBuilder) -> None:
    """A U-SQL activity runs as the Fabric notebook its script was translated into (agent/workloads/usql.py), once a person has approved
    it and it is in this workspace; until then that notebook is an item the workspace needs and Deploy creates. Azure Data Lake Analytics
    itself is retired, so nothing else can run the script."""
    from adf2fabric.agent.workloads import usql

    a, raw = cx.act, cx.act.raw_properties
    path = raw.get("scriptPath") if isinstance(raw.get("scriptPath"), str) else None
    if not path:
        return _block(cx, "usql_retired", "Azure Data Lake Analytics (U-SQL) is retired and this activity's script path is computed at run time.",
                      "Give the activity a literal scriptPath so its script can be translated to a Fabric notebook.", disposition="redesign")
    name = re.sub(r"\.usql$", "", databricks_jobs.notebook_name(path) or a.name, flags=re.I)
    entry = cx.pc.project.workloads.get(path.lower())
    if not _bound_notebook_name(cx, name):
        cx.item("notebook", name, f"The Fabric notebook translated from U-SQL script '{path}'; it is not in this workspace yet.")
        return _block(cx, "usql_notebook_pending",
                      f"U-SQL script '{path}' runs as the Fabric notebook translated from it, which is not in this Fabric workspace yet "
                      "(Azure Data Lake Analytics is retired).",
                      "Translate it (workloads-generate), have a person approve the notebook (workloads-approve), then Deploy: it creates the "
                      "notebook in this workspace first and converts again.", disposition="replace")
    tp: dict[str, Any] = {"notebookId": cx.item("notebook", name, f"The Fabric notebook translated from U-SQL script '{path}'."),
                          "workspaceId": cx.workspace()}
    read = {p.name for p in (entry.parameters if entry is not None else []) if p.mapped}
    params: dict[str, Any] = {}
    for k, v in (raw.get("parameters") or {}).items():
        target = usql.param_name(k)
        value = v if isinstance(v, (str, int, float, bool)) else (cx.tree(v, f"typeProperties.parameters.{k}", f"typeProperties.parameters.{target}.value")
                                                                 if isinstance(v, dict) and v.get("type") == "Expression" else None)
        if target not in read:
            cx.dropped(f"typeProperties.parameters.{k}", "the translated notebook has no parameter of that name (the script does not declare it)")
        elif value is None:
            cx.manual("usql_parameter_expression", f"U-SQL parameter '{k}' has a value the converter cannot pass.",
                      f"Pass '{k}' as a literal or a pipeline expression on the Notebook activity.")
        else:
            params[target] = {"value": value, "type": "string"}
            cx.mapping(f"typeProperties.parameters.{k}", f"typeProperties.parameters.{target}", "usql_parameter_to_parameter")
    if params:
        tp["parameters"] = params
    for key in raw:
        if key not in ("scriptPath", "scriptLinkedService", "parameters"):
            cx.dropped(f"typeProperties.{key}", "Azure Data Lake Analytics' own settings (degree of parallelism, priority, runtime version, "
                       "compilation mode) do not apply to a Fabric notebook")
    if a.linked_service_refs:
        cx.dropped("linkedServiceName", "the retired Data Lake Analytics account is not used by the notebook; the script's storage is read "
                   "through the OneLake shortcut")
    name_ = cx.add(cx.envelope(a.name, "TridentNotebook", tp))
    cx.mapping("typeProperties.scriptPath", "typeProperties.notebookId", "usql_translated_to_notebook")
    cx.cover(Op.external_execution, name_)  # discovery reads a U-SQL activity as external execution (not as a transform)
    cx.strategy = ConversionStrategy.alternative
    cx.disposition = "replace"
    cx.summary = f"DataLakeAnalyticsU-SQL '{a.name}' -> Fabric Notebook activity running the notebook translated from U-SQL script '{path}'."


for _rule in (
    rule_from_catalog("synapse_notebook", convert_synapse_notebook),
    rule_from_catalog("spark_job", convert_spark_job),
    rule_from_catalog("dataflow", convert_dataflow),
    rule_from_catalog("ssis", convert_ssis),
    rule_from_catalog("usql", convert_usql),
):
    register(_rule)
