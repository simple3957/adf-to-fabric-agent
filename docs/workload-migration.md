# Workload migration and compatibility assessment

Moves Spark workloads (Databricks notebooks, Python files and JARs; Synapse notebooks and Spark job definitions) toward Fabric
compute. **It is opt-in, approval-gated, and never the default**: without it `convert` keeps calling Azure Databricks
(`reuse_externally`) exactly as before.

```
adf2fabric workloads-assess   --project P [--databricks-token-env NAME | --source /Shared/x=file.py ...]   # read-only analysis
adf2fabric workloads-generate --project P [--secret-map SCOPE=https://vault.vault.azure.net/] [--artifact KEY=abfss://...] [--lakehouse-id GUID]
adf2fabric workloads-approve  --project P --workload <id|path|name> --by "<name>"                          # a person decides
adf2fabric workloads-deploy   --project P --workspace-id GUID [--resolutions file] [--apply]               # approved only; dry run by default
adf2fabric workloads-record-run --project P --workspace-id GUID --pipeline NAME --workload <id>            # evidence from a real run
```

Code: `src/adf2fabric/agent/workloads/` (`source.py` retrieval, `databricks_jobs.py` Databricks job structure, `notebook_format.py`, `analyzer.py`, `transform.py`, `engine.py`,
`lifecycle.py`, `report.py`), `agent/deployment/sjd_deploy.py`, persisted contract `project/workloads.py`
(`projects/<name>/workloads/manifest.yaml` + `report.md` + `artifacts/<name>/`).

## Pipeline, step by step

1. **Inventory.** The compute plan (`agent/conversion/compute_plan.py`) gives each Databricks / Synapse Spark activity and the
   compute it runs on. One manifest entry per distinct workload (notebook path, Python file, main class, Synapse item).
2. **Environment.** Platform, workspace host, cluster mode, runtime and Spark version, libraries, Spark setting NAMES, and the
   suggested Fabric runtime. What cannot be resolved is listed in `environment.gaps`.
3. **Code, only as authorised.** Nothing is fetched unless a credential was offered (`--databricks-token-env NAME`, or
   `--allow-az-tokens` for the Databricks audience): an `az` login does not grant Databricks access, so no token means
   `missing_credential` plus the permission needed (for example *Databricks workspace: CAN READ on the notebook*). Code already
   in the project (an earlier export, a Synapse notebook from the imported repository, a file passed with `--source`) is used
   without any call. A denied/not-found/unreachable call reports its status and the permission category, never the token. A
   JAR has no source (`binary`); a script in a cloud store is `unsupported_location` and names the storage role needed.
4. **Analysis.** Python is parsed with `ast`; other languages by line patterns. Findings carry a construct name and line, never
   the line itself (it can hold a credential). Categories: language, runtime, library, spark_config, data_access,
   authentication, networking, external_dependency, filesystem, api, contract, source.
5. **Classification** (worst finding wins): `directly_convertible`, `convertible_with_changes`, `requires_alternative`
   (Delta Live Tables, Auto Loader, `dbutils.jobs.taskValues`, `synapsesql` against a dedicated pool, ADLS Gen1),
   `blocked` (an input is missing: code, a dynamic path, an incomplete Spark job definition, a JAR with no upload location),
   `unsupported` (.NET for Spark).
6. **Generation** (`workloads-generate` only). Notebook: an `.ipynb` with a parameter cell and the rewrites below. Spark job:
   a `SparkJobDefinitionV1` definition. `requires_alternative`, `blocked` and `unsupported` workloads get **no artifact**: they
   get alternatives with their limitations (keeping the source compute is always offered for Databricks), never a placeholder.
   A cell that cannot run in Fabric (`%%csharp`, `%sh`, `%fs`) is kept as comments followed by `raise NotImplementedError`.
7. **Manifest.** Per workload: environment, code status, findings, rewrites, libraries (resolved to Environment public/custom
   library or flagged), parameter contract, output contract, artifact, required resources, open issues, static checks,
   approval, execution evidence.

## Automatic rewrites (only where the Fabric target is documented and the meaning is unchanged)

| Source | Fabric |
|---|---|
| `dbutils.widgets.text/dropdown/...` + `dbutils.widgets.get("x")` | a variable `x` in the notebook's parameter cell, default kept (a pipeline parameter named `x` overrides it) |
| `x = int(dbutils.widgets.get("x"))` (any expression around the read) | `x = int(x)`, only when it is the code's single read of widget `x` and the only place `x` is bound (assignment, loop, argument, import ...); otherwise a later read would see the converted value, so it stays `widget_not_convertible` (since 2026-11-13) |
| `sys.argv[N]` in a Python file task (literal N >= 1) | a variable `argv_N` in the parameter cell (default `""`); any other use of the argument list is `argv_other` |
| `dbutils.notebook.exit(v)` | `notebookutils.notebook.exit(v)` |
| `dbutils.fs.{ls,mkdirs,cp,mv,rm,put,head,append}` | `notebookutils.fs.*` (`mv` only with two arguments) |
| `dbutils.secrets.get(scope, key)` | `notebookutils.credentials.getSecret("<vault URL>", key)` only with `--secret-map scope=url` |
| `mssparkutils.{fs,notebook,runtime}`, `credentials.{getToken,getSecret,putSecret,isValidToken}` | `notebookutils.*` (alias is "to be retired") |
| `spark.conf.set("spark.databricks.*" / "spark.synapse.*", ...)` | `pass` with a comment naming the setting |
| `%md` / `%sql` / `%scala` / `%r` cells | markdown / `%%sql` / `%%spark` / `%%sparkr` |

Everything else stays as written and is listed as an open issue (mounts, DBFS, volumes, `%run`, `dbutils.notebook.run`,
credentials in code, `getSecretWithLS`, ...).

## Creating the notebook in Fabric from the UI

On the Convert step, "Things you need to set" offers **Create it in Fabric from the generated notebook** for each notebook a pipeline runs
that the tool generated (`lifecycle.create_notebook`). Without confirmation it only says whether Fabric would create a notebook or replace
the content of the one with that name. Confirmed, it creates (or replaces) it in the chosen workspace from the generated file (refused if
the file changed since generation), records the person as accepting the generated notebook, records the id on the workload and as
`ItemToId notebook:<name>` in `conversion/resolutions.json`; the next Convert points the pipeline's notebook activity at it. A notebook
whose content was replaced keeps no earlier run as evidence. Same Fabric calls as `workloads-deploy --apply`.

A Databricks notebook (or a Databricks job's notebook task) is referred to by the converted pipeline only once it exists in Fabric, so
it never appears in that Convert list. For those, the Deploy step's **Notebooks the pipelines run** offers the same **Create it in
Fabric from the generated notebook** for every generated notebook that is not bound yet (added 2026-11-10; before that only
`workloads-deploy` could create them). Then Convert again.

Since 2026-11-10 the UI's **Deploy** also does this for you: approved generated notebooks the chosen workspace lacks are created there first, Convert runs again with their ids, and the pipelines deploy in the same action (the dry run lists them; see [deploy.md](deploy.md)). On the Deploy step, **Bind** is pre-filled only with an id from the workspace being deployed to: another workspace's notebook id is never offered (found live: Bind in a second workspace was pre-filled with the first one's notebook and could only be refused).

## One copy per workspace (notebooks and Spark job definitions)

A generated notebook's or Spark job definition's storage paths name a workspace and a lakehouse, **by id**
(`abfss://<ws-guid>@onelake.dfs.fabric.microsoft.com/<lh-guid>/Files/<shortcut>/...`) **or by name**
(`abfss://<ws-name>@onelake.dfs.fabric.microsoft.com/<lh-name>.Lakehouse/Files/...`), in the `abfss://` or `https://onelake...` form.
Deploying to a workspace (`agent/workloads/retarget.py`, `lifecycle.workspace_cells` / `workspace_sjd`):

* every lakehouse path that does not name **that** workspace's lakehouse (the storage map's name) is pointed at it by id. What is below the
  lakehouse stays the same, because the plan makes the shortcuts with the same names. A path naming that lakehouse, by id or by name, is
  left as written; a warehouse or other non-lakehouse path is never touched.
* a Spark job definition's main file and arguments are re-pointed the same way, and its default lakehouse becomes that workspace's;
* the copy is written beside the generated file (`workspaces/<workspace>.ipynb` / `.json`) and is what Deploy sends and validation compares;
* a workspace without that lakehouse is **refused at the dry run**: "Run Plan target for this workspace first". Code is never sent pointing
  at another workspace.

Until 2026-12-07 only id-form paths were re-pointed and Spark job definitions never were, and a path naming the right workspace with another
workspace's lakehouse was kept. Deploying to the workspaces `test_Adf` and `tra` showed it: their copies still read `adf-fabric-test1`'s
lakehouse, and a Spark job definition generated with a mismatched pair failed with `FileNotFound`. The id of each workspace's item is kept per
workspace (`artifact.fabric_item_ids`), so binding or creating it in one workspace does not unbind it in another; the generated file itself
is never changed.

### Approved per workspace (2026-12-07)

Each workspace gets its own copy, so a person approves the code **for each workspace** (`workspace_approvals`, `project.workloads.approved_for`):

* The Deploy step lists every generated notebook, Spark job definition and Environment with its status **for the chosen workspace**
  ("approved", "pending", or "approved for another workspace"), with **Select all** and **Approve N selected**. The API records the approval
  for the session's workspace; the CLI takes `workloads-approve --workspace-id`.
* Deploy creates an item in a workspace only when it is approved for that workspace. An Environment is checked the same way.
* An approval given before approvals were per workspace, or with no workspace named, still covers the workspaces the item is already in
  and the first workspace it goes to; any other workspace needs its own. A rejection for one workspace leaves the others alone.
* Regenerating with the same code keeps the per-workspace approvals; changed code resets them all, as before.

## What is in Fabric now (live view, 2026-12-07)

The Deploy step used to say "bound / not bound" from the project's own records. It now asks Fabric itself (`agent/workloads/live.py`,
`GET /projects/{id}/workloads/live`): read-only, started by the page without a click, for any workspace the person may use (its own picker; it
does not change the workspace chosen for Deploy). For each generated notebook, Spark job definition and Environment it reads:

* **In Fabric:** the item exists in that workspace by name and type.
* **Bound:** the deployed pipeline's activity (read from the pipeline's live definition) points at this item. A placeholder, an item that is not
  in the workspace, another item (named), a pipeline that is not deployed and an activity that is missing each say so.
* **Validated:** the item's definition read back equals the copy generated for that workspace (the same comparison as the deployment check);
  a changed item shows what changed, or who explained it.
* **Parameters** (notebooks): the names the pipeline passes against the names the notebook declares in its `parameters` cell. Fabric ignores a
  name the notebook does not declare, so a misnamed one is reported.
* **Approved** for that workspace (who, when), **made by** ("fixed rules", or "a model option a person chose"), and the pipeline's **latest run**
  as Fabric lists it. Environments show their publish state and the notebooks they are attached to.

A **next step** names what to do for each item. The page shows two tables, **bound** and **not bound**, and an Environments table.

Fabric is read **when it is required, never on a timer**: when the step is opened, and again after anything changed (a deploy, convert,
validation or run finished, or a change was made). Reading all items takes about a minute (Fabric's definition calls are slow), so the server
reads in the background and returns the last answer with its time and `state: "reading"` until the new one is ready. Only while a read is under
way does the page ask the server for it every few seconds (the server's kept answer: no Fabric call), and it stops by itself when the read is
ready. A call without `refresh=true` never reads Fabric. The last read is kept in `validation/live-items.json` (no ids, paths or secrets), so
after a restart or a deploy the page still shows what was completed and when. Nothing is written to Fabric and no run is started; starting one
stays on the Report step.
Checked live on 2026-12-07 against `adf-fabric-test1` (10 of 10 bound, the one hand-changed Spark job definition shown as changed) and `tra`
(10 of 10 bound).

## Binding a notebook that is already deployed

A notebook that reached the workspace another way (`deploy-notebook`, by hand, an earlier `workloads-deploy`) can be recorded as the
workload's item without `workloads-approve` + `workloads-deploy`: the UI's Deploy step lists the generated notebooks the pipelines run, with
the id each pipeline runs filled in (`GET /projects/{id}/workloads/notebooks`).

- **Check** (`POST .../workloads/notebooks/bind`, `plans:generate`) reads the notebook from the chosen workspace (`getDefinition`, ipynb)
  and compares its code cells with the generated notebook. Read-only.
- **Bind** (the same with `confirm: true`, also `provision:approve`) does the same check and, only if the code is equal, records the id
  in the manifest and `ItemToId notebook:<name>` in `conversion/resolutions.json`, and records the signed-in person as accepting the
  generated notebook (the approval, with the id in its note). Audited as `workload.bind`. Nothing in Fabric is changed.
- An id that is not a notebook in the workspace, or a notebook whose code differs, is refused. Static validation then passes the
  notebook check (`compute.fabric_compute`). Binding also takes the execution evidence from the run-and-compare record when a current,
  completed Fabric run of a pipeline that runs this notebook has the step bound to that id and succeeded (`lifecycle.recorded_run`; the
  run id and the pipeline are in its detail); otherwise execution evidence is `workloads-record-run`'s.
- Code: `agent/workloads/lifecycle.py` (`check_deployed`, `bind_deployed`), `agent/deployment/notebook_deploy.read_cells`. Live-checked on
  2026-11-04 against the two notebooks in `Practise` (equal) and a mismatched id (refused).

## Running generate again

- Each `workloads-generate` run rewrites the workloads it covers. A new artifact needs a new `workloads-approve`, and its `execution` and
  `fabric_item_id` start empty until `workloads-deploy --apply` and `workloads-record-run`.
- Run without the code (no `--source`, no `--fetch`, nothing cached under `databricks/notebooks/`), or with code that cannot be reached
  this time (`not_requested`, `missing_credential`, `denied`, `not_found`, `unreachable`, `error`), a workload whose code was read before
  and which has an artifact keeps its earlier record whole: artifact, approval, Fabric id and run evidence. The manifest gets a note
  naming it, and the CLI prints the note. Pass the code again to regenerate it. (Fixed 2026-11-05; before that the record was replaced
  with `blocked; code not_requested`.)
- In Git Bash on Windows, `--source /Shared/x=file.py` has its `/Shared/...` rewritten into a Windows path and is silently not matched.
  Set `MSYS_NO_PATHCONV=1`, or key by the notebook's name alone: `--source x=file.py`.

## Generated is not verified

| Evidence | Meaning |
|---|---|
| `generation.status` | the artifact was written and passed **static** checks (valid ipynb, Python cells parse, no `dbutils` left, parameters declared, size). `generated_with_open_issues` when something remains open. |
| `approval` | a person accepted the CURRENT artifact (tied to its hash; changed output resets it). |
| `artifact.fabric_item_id` | it was deployed. Not proof that it runs. |
| `execution.status` | **only** `workloads-record-run` sets it, from a real Fabric pipeline run whose activity is bound to the deployed item. |

The report prints "Verified executing in Fabric: N" separately from "generated".

## Pipeline conversion

`convert` binds a Databricks notebook activity to a Fabric notebook only when the notebook was deployed (resolutions file).
With `baseParameters` it additionally requires an approved, deployed workload whose parameters the generated notebook reads;
passed-but-unread parameters are dropped visibly. Downstream expressions that read `runOutput` get a manual-step warning with
the Fabric location of the exit value. Libraries still keep the activity on Databricks.

## Databricks Job activities

An ADF `DatabricksJob` activity holds only a `jobId`: what the job runs is defined in Databricks. Fabric's Azure Databricks
activity has a Job type, but Microsoft documents only its portal settings, not its JSON, so without migration the activity stays a
Fail placeholder (`databricks_job`). With migration:

1. **Read the job, only when allowed.** `workloads-assess` / `workloads-generate` with a Databricks credential
   (`--databricks-token-env NAME` or `--allow-az-tokens`) call `GET /api/2.2/jobs/get` for each literal `jobId` (every page of
   tasks) and keep the job's structure in `projects/<p>/databricks/jobs/<id>.json` (`agent/workloads/databricks_jobs.py`):
   task keys and types, notebook and Python file paths, dependencies, `run_if`, library names, and the VALUES of job parameters
   (defaults), notebook `base_parameters` and Python file arguments. Values are kept since 2026-11-13 (the user's decision: they cannot
   be mapped without them). A value that references a Databricks secret (`{{secrets/...}}`) or looks like a key, token, SAS or
   password (or is named like one) is never stored: it is listed under `withheld` and the job is not migrated. No cluster or compute
   settings are kept. A job read once is reused from that file (a file written before 2026-11-13 has names only: a job with
   parameters must be read again); without a credential nothing is called and the job is `not_requested` / `missing_credential`
   with the permission it needs (*CAN VIEW on job &lt;id&gt;*). A `jobId` that is an expression is `dynamic`, never guessed.
   `/Workspace/Shared/x` and `/Shared/x` are one notebook.
2. **Notebook and Python file tasks become workloads.** When Fabric notebooks can run the whole job (below), each task becomes an
   ordinary `databricks_notebook` workload (code export, analysis, generation, approval, deploy, run evidence are unchanged), `used_by`
   the Fabric activity that will run it. A **Python file task** (`spark_python_task`, a `.py` file in the workspace) is exported as a
   workspace file and becomes a notebook named after the file without `.py`; `sys.argv[N]` (a literal N >= 1) becomes the
   parameter-cell variable `argv_N` (default `""`), and any other use of the argument list (`len(sys.argv)`, slices, a computed index,
   `from sys import argv`) is a finding (`argv_other`), never a guess. Its compute is `job_defined` in the compute plan: the job, not
   the linked service, sizes it, so the size is reported as not available. Otherwise the job is ONE `databricks_job` entry with no
   artifact: `blocked` when it was not read, `unsupported` with each reason when it was. Its notebooks are not half-migrated.
3. **Conversion.** `convert` replaces the activity only when the job's definition is in the project and every task's notebook is
   deployed and bound (`notebook:<name>`, as for a notebook activity). One task: a Fabric Notebook activity with the activity's own
   name. Several tasks: one Notebook activity per task named `<activity>_<task key>`, wired as the job wires them
   (`ALL_SUCCESS` -> `Succeeded`, `ALL_DONE` -> `Completed` on each upstream task); the activity's dependencies attach to the tasks
   that start the job, and what depended on the activity waits for the tasks that end it. If one of those names is already used in
   the pipeline, the job stays blocked (it is never renamed, because run evidence is matched by that name). Policy and state are
   copied to every task activity. A downstream expression that reads the job activity's output becomes a manual step.
   When the only thing missing is the task notebooks in the workspace chosen for this conversion (notebook ids are kept per
   workspace), the finding is `databricks_job_notebooks_pending` (since 2026-11-15; it used to read "a Databricks job has no Fabric
   equivalent"): each notebook is listed as an item this workspace needs, and Deploy creates the approved ones there first.
4. **Parameters.** Each Notebook activity gets `parameters` in the `{value, type}` shape a live run confirmed (2026-10-22, below):
   * **job parameters** reach every notebook task by name (Databricks pushes them to tasks that take key-value parameters; the live
     run of 2026-11-13 showed the value the ADF activity passed reaching the notebook's widget). The value is what the ADF
     activity's `jobParameters` passes (an expression is converted like any other), else the job's default;
   * **notebook base parameters** and **Python file arguments** (as `argv_1`, `argv_2` ...) come from the job's definition; a value
     that is exactly `{{job.parameters.x}}` takes x's value as above;
   * only parameters the generated notebook reads are passed (its approved, deployed workload record says which); one the task is
     given explicitly but never reads is reported as not carried over. A literal that starts with `@` is escaped as `@@`, so
     Fabric never reads it as an expression. A job whose tasks pass parameters stays blocked until each task's notebook is an
     approved, deployed workload, because otherwise which parameters it reads is not known.

**Fabric cannot run the job as notebooks** (each is a stated reason, and the placeholder stays) when it has: a task other than a
notebook or a workspace Python file (SQL, JAR, wheel, dbt, pipeline, run-job, condition, for-each ...), code from Git or DBFS, a
withheld (secret) value, a parameter value with any other `{{...}}` reference (or a reference inside a longer text), a base
parameter named like a job parameter (which one wins is not mapped), `jobParameters` on the activity that is one expression or names
a parameter the job does not define, task (cluster) libraries, a job environment dependency that is not a PyPI requirement or a
workspace `.whl` (Volumes, DBFS, URLs, requirements files, pip options), a `run_if` other than `ALL_SUCCESS` / `ALL_DONE`, a
dependency on a condition outcome or on a missing task, or a dependency cycle.

### Libraries of a job environment (Fabric Environments)

A serverless Databricks job installs packages through a job **environment** (`environments[].spec.dependencies`), which a task
names with `environment_key` (`agent/workloads/environments.py`, since 2026-11-13):

1. **Read.** `jobs/get` keeps each environment's dependencies (a dependency with credentials in it, for example
   `--index-url https://user:pw@...`, is withheld like a secret value). Only PyPI requirements (`humanize==4.9.0`) and `.whl` files
   in the workspace (`/Workspace/...`) are migrated.
2. **One Fabric Environment per job environment** (the user's decision), named `<job name>_<environment key>`, recorded in the
   workload manifest under `environments`. `workloads-generate` with a Databricks credential reads each wheel (workspace export,
   kept in `projects/<p>/databricks/files/`) and writes the definition `workloads/environments/<name>/definition.json`:
   `Libraries/CustomLibraries/<file>.whl` and `Libraries/PublicLibraries/environment.yml` (`dependencies: - pip: [...]`), hashed.
   The task's notebook lists those libraries as `in_generated_environment` (nothing for a person to upload).
3. **Approved on its own** (the user's decision): `adf2fabric workloads-approve --workload <environment name> --by <name>`. The
   approval holds only for that definition's hash: a changed wheel or package list needs approving again.
4. **Deploy** (the Deploy step, `lifecycle.create_notebook`) creates the Environment in the workspace before the notebook that uses
   it, publishes it (`staging/publish?beta=false`, waits for `Success`; about 5 minutes live), records its id per workspace, and
   attaches it to the notebook's copy for that workspace with `metadata.dependencies.environment {environmentId, workspaceId}`.
   An unapproved or changed Environment stops the notebook with the reason; an Environment of that name already in the workspace
   that this project did not create is never changed (bind it, or rename or remove it). Nothing is deleted.

**Checked live (fabric-demo, 2026-11-13).** Microsoft documents the Environment definition parts and publish call, but not the notebook
key that attaches an Environment. A probe (items `zz_env_probe`, `zz_env_probe_nb`, `zz_env_probe_pl`, left for you to delete) created
an Environment with a wheel and a PyPI package, published it, created a notebook with `metadata.dependencies.environment`, read the
definition back (Fabric keeps it, and shows it in the `# META` block of its .py format) and ran the notebook from a pipeline: it
imported both libraries (exit value `high|low|1,234,567`).

## Mapping data flows

Since 2026-11-15 an ADF *Execute data flow* activity is a workload like a notebook (kind `adf_dataflow`, one per data flow), even in an
estate with no other Spark: the data flow's script (`typeProperties.script` / `scriptLines`, read from the imported source; nothing
is fetched) is translated to a PySpark notebook by fixed rules (`agent/workloads/dataflow.py`, the user's decision: fixed rules, and
a model draft only for what they cannot map).

* **Sources and sinks** read and write the dataset each one names (`typeProperties.sources|sinks`): DelimitedText (header, delimiter,
  quote, escape, encoding from the dataset), Parquet, Json, on ADLS Gen2 or Blob at the dataset's literal location; a source's declared
  `output(...)` columns become its schema; a wildcard path is kept; a sink with `truncate: true` overwrites, otherwise appends. The
  paths then go through the storage map's OneLake shortcuts like any generated notebook.
* **Transformations:** filter, derive, select (`mapColumn`), aggregate (`groupBy`), join (inner, left, right, outer, cross), lookup (a
  left join; a lookup that keeps one match per row is a review item), exists (semi / anti join), union (by name), conditional split
  (first match unless `disjoint: true`, the last output takes what matched none), sort, window (`over`, `asc` / `desc`), surrogate key.
* **Expressions:** about 70 functions (`iif`, `case`, `isNull`, `toString` / `toInteger` / `toDate` ..., string, date, math and
  aggregate functions), operators including `===` (null-safe) and string `+`; `$name` parameters become the notebook's parameter
  cell (with the defaults the `parameters{}` block declares).
* **Not mapped, never guessed:** any other transformation (pivot, unpivot, alter row, flatten, rank, assert, parse, flowlets ...),
  column patterns (`each`, `match`, `$$`), an unknown function, an inline dataset, a sink with row-level writes. Each such step is a
  finding (`dataflow_untranslated`) and its cell raises `NotImplementedError` naming it, so the flow still has a notebook.
* **A model draft for such a step (optional, 2026-11-17, `agent/assist/dataflow_steps.py`).** With `ADF2FABRIC_LLM=on`,
  `adf2fabric assist-dataflow --project <p> --dataflow <name>` lists the untranslated transformation steps (never a source or a
  sink: storage I/O is never model-written), `--draft <step>` asks Claude (the Claude Code CLI with no tools) for that one step's
  PySpark, given the script, the input DataFrame variable(s) and the output variable, and stores it under
  `projects/<p>/assist/dataflow/<data flow>/<step>.json`; `--show <step>` prints it and `--accept <step>` records the person who
  accepted it. A draft the model says is incomplete (`unconverted`) is refused, and a draft is pinned to a hash of the script, so a
  changed data flow stops using it. The next `workloads-generate` puts an accepted draft in place of the raising cell, marked
  `MODEL-DRAFTED` with who accepted it and when, and reports a review finding (`dataflow_step_model_drafted`); the notebook still
  needs its normal approval before Deploy, and only a run compared with ADF proves it. What leaves the machine: the data flow script
  and the step's name.

The notebook is approved by a person and created in the workspace by Deploy, like any generated notebook. Conversion then runs it
from the pipeline: the *Execute data flow* activity becomes a Notebook activity (`notebook:<data flow>`), and the parameters it
passes become notebook parameters (a pipeline expression stays an expression; a data flow literal such as `'west'` becomes its
value; another data flow expression is a manual step). Until the notebook is in the workspace the activity is a stand-in that
names it (`dataflow_notebook_pending`), so the Convert step lists it. Wrangling (Power Query) data flows still become a Dataflow
Gen2 refresh. The data flow's own compute, staging and trace settings do not apply to a notebook and are reported as dropped.

## U-SQL scripts (2026-11-17)

Azure Data Lake Analytics is retired, but the script an ADF *U-SQL* activity runs is still a file in storage (`scriptPath` in
`scriptLinkedService`). Each script is a workload (kind `adf_usql`) translated to a PySpark notebook by fixed rules
(`agent/workloads/usql.py`, the user's decision), generated, approved and created by Deploy like a data flow notebook; the activity
becomes a Notebook activity with its parameters.

* **Getting the script:** a file you pass (`--source <path>=<file>`), one already cached in the project (`workloads/code/usql/`), or, with
  *fetch code* on (UI: Convert > Translate the code) / `--fetch`, a read-only download with the token of each account signed in to `az` (your own
  storage access; the script is cached, never changed). A script that cannot be read is a blocker finding naming the permission.
* **Translated:** `DECLARE EXTERNAL @p type = literal` (a notebook parameter the activity's `parameters` override by name; a Python keyword
  such as `in` becomes `in_`, and the pipeline passes it under that name; typed parameters are cast), `EXTRACT ... FROM path USING
  Extractors.Csv/Tsv/Text` (`skipFirstNRows` 0 or 1, `delimiter`, `silent`, `quoting`, `encoding`; a bad row fails as in U-SQL, or is
  dropped with `silent: true`), `SELECT [DISTINCT]` with `WHERE`, `GROUP BY`, `HAVING` (on aliases), `ORDER BY`, `FETCH n`, and
  `INNER` / `LEFT` / `RIGHT` / `FULL [OUTER]` / `CROSS JOIN ... ON`, and `OUTPUT ... TO path USING Outputters.Csv/Tsv/Text` (one file, as
  U-SQL writes; the Spark part file is moved to the path). Expressions: `? :`, `??`, `==`, `&&` / `||` / `AND` / `OR` / `NOT`, `IS [NOT]
  NULL`, `IN`, `LIKE`, `+` (string concatenation when an operand is a string), `SUM` / `COUNT` / `COUNT(*)` / `COUNT(DISTINCT)` / `MIN` /
  `MAX` / `AVG`, `ToUpper` / `ToLower` / `Trim` / `Contains` / `StartsWith` / `EndsWith` / `Length` / literal `Substring` / `Replace`,
  `string.IsNullOrEmpty`.
* **Also translated since 2026-11-18:** window functions (`ROW_NUMBER` / `RANK` / `DENSE_RANK`, and `SUM` / `COUNT` / `MIN` / `MAX` / `AVG ... OVER (PARTITION BY ... ORDER BY ...)`) and
  `UNION [ALL | DISTINCT]` (by column name).
* **Not translated, never guessed:** `PROCESS` / `REDUCE` / `COMBINE`, user-defined extractors, outputters and assemblies, `CREATE TABLE` and other DDL, other window
  functions (`NTILE`, `LAG` ...), casts, `DateTime` and other .NET calls, a select expression without `AS`. Each is a finding (`usql_untranslated`, keyed `@rowset` or
  `OUTPUT#n`) and its cell raises `NotImplementedError` naming it, so the script still has a notebook. `adf2fabric assist-script --kind usql --item <scriptPath>
  [--draft <key> | --show <key> | --accept <key>]` lists them and, with `ADF2FABRIC_LLM=on`, drafts one statement that a person reads and accepts (pinned to the
  script's hash; marked `MODEL-DRAFTED` in the notebook; the same rules as data flow steps).
* **Review items (always listed):** paths in a U-SQL script are relative to the ADLA account's default store, which is not in the ADF
  source: the notebook reads them from the script's own container, so check the data is there; empty fields read as null in Spark and as
  empty strings in U-SQL; `/` is C# integer division on integers; OUTPUT quoting follows Spark's rules.
* **The pipeline:** until the notebook is in the workspace the activity is a stand-in naming it (`usql_notebook_pending`); a script path
  that is an expression stays blocked (`usql_retired`).
* **Proven live (2026-11-18, workspace adf2fabric-ui-check):** the real `sales_by_product.usql` ran as a notebook from `PL_USQL_Test`; its output file
  (4 product / band groups) equals an independent computation from the input CSV, row for row. The first run failed in the last step
  (`notebookutils.fs.rm` raises on a path that is not there): the output step now checks `notebookutils.fs.exists` first. ADF never ran this script
  successfully (the account is retired), so there is no ADF baseline: the run is recorded as `no_baseline`, and the correctness evidence is the
  independent computation. **A stronger check, 2026-11-18:** the script's header says it gives the same result as the data flow `DF_Sales_By_Product`, which ADF
  did run, so `output_check` compared the notebook's CSV with ADF's own Parquet output (read cross-format: rows, column names and an order-independent
  hash): `matches`, 4 rows, the same content. It is recorded for `PL_USQL_Test`, and validation's runtime stage accepts it as the pipeline's evidence
  ("vouched for by its output").

## SSIS packages (2026-11-18)

An ADF *Execute SSIS package* activity is a workload (kind `adf_ssis`): its package (`.dtsx`) is translated to a Fabric notebook by fixed rules
(`agent/workloads/ssis.py`, expressions in `ssis_expr.py`), generated, approved and created by Deploy like a data flow or U-SQL notebook, and the
activity becomes a Notebook activity. Why not Fabric's own *Invoke SSIS package* activity: Microsoft's pipeline definition page lists the type
`ExecuteSSISPackage` and property names (`packageLocation`, `packageName`, `runtime`, parameters, connection managers, `propertyOverrides`, `logLocation`)
but no values. A live probe on 2026-11-18 (a removable pipeline, a minimal `.dtsx` in the lakehouse) showed that Fabric accepts that type and no other
spelling, takes the SSIS runtime to be the workspace itself (error 2109: the runtime named by the workspace id "can't be found"), validates a File
location's `accessCredential` at create time (`'Domain' cannot be null`, so the schema follows ADF's), and then fails every location shape tried
(File with an abfss or relative OneLake path, OneLake, SSISDB, an activity-level connection) with `Value cannot be null. Parameter name: o`. The JSON is
therefore not built; the package is translated instead (the user's decision).

* **Getting the package:** a file you supply (Review > Compute > *Supply the file*, or `--source <packagePath>=<file.dtsx>`; for an inline package
  `--source '<pipeline>/<activity>'=<file>`), one already kept in the project (`workloads/code/ssis/`), or, for an ADLS Gen2 path with *fetch code* on, a
  read-only download with the signed-in Azure accounts' own storage access. A package in the SSISDB catalog must be exported as `.dtsx` first. A project
  connection manager (`{GUID}:external`) is defined in the project's `.conmgr` file: supply it too (`--source x.conmgr=<file>`). The file is parsed as XML
  with entities and DOCTYPE refused.
* **Control flow translated:** Sequence container, Foreach Loop over files (classic and modern forms, the file into a variable, the folder may be an
  expression), For Loop, Execute SQL Task (direct statement, no parameter or result bindings), Expression Task, precedence constraints (order, and an
  expression as a condition; a failure constraint is named).
* **Data flow translated:** Flat File Source and Destination (delimited), OLE DB Source (table or SQL command) and Destination (table), Derived Column,
  Conditional Split, Aggregate, Sort, Union All, Lookup (reference query, match / no-match / fail), Multicast, Data Conversion, Row Count.
* **Variables and parameters:** a literal variable or a package parameter is a notebook parameter (`v_<name>`, `p_<name>`), a variable with an
  expression is computed, each connection string is a parameter (`cm_<name>`), the SQL user and password are `cm_user` / `cm_password` (never stored). The
  activity's `packageParameters`, `projectParameters`, variable `propertyOverrides` and `packageConnectionManagers` overrides are passed by name; a secret is
  not passed from the pipeline (a manual step: Key Vault), and an override of something a notebook cannot take (an engine setting) is dropped and listed.
* **Not translated, never guessed:** Script Task and Script Component, Execute Process / Package / Web Service / FTP / Send Mail / File System tasks, other
  enumerators, Merge Join, Fuzzy components, Excel and other sources and destinations, a task bound to a result set, a failure constraint. Each is a
  finding (`ssis_untranslated`) and its cell raises, so the package still has a notebook; `adf2fabric assist-script --kind ssis ...` lists them and, with
  `ADF2FABRIC_LLM=on`, drafts one step that a person accepts (the same rules as data flow steps).
* **Review items:** paths in a package are paths on the machine that ran it: the notebook reads them under the parameter `ssis_root` (folders kept, drive
  dropped); SQL connections go through JDBC and Windows authentication has no equivalent; flat file empty fields and code pages; `/` on integers.
* **Evidence:** the translator was run against 15 real packages from public repositories (SSIS tutorial and learning projects) and the generated Python
  compiles for every one; each non-translated step is named (mostly Excel sources, Script Tasks and project connection managers). One package in the
  format SQL Server Data Tools writes (`tests/fixtures/ssis/orders_etl.dtsx`: flat file, derived columns, split, aggregate, sort, two destinations) was
  translated, created in the test workspace and run in Fabric; both output files equal an independent computation, row for row and in order.
  The translator has not run a package that reads or writes SQL (no SQL source in the test tenant), a Foreach loop, or a Lookup in Fabric.

## An HDInsight Spark job's Python file is read and scanned (2026-11-18)

The Spark job definition generated for an HDInsight Spark activity only references its main file. A Python main file is now also read (a file
you pass, one cached under `workloads/code/hdinsight/`, or with *fetch code* a read-only download with the signed-in Azure accounts' own storage
access) and scanned like any Spark job (for `dbutils` / `notebookutils`, which a Spark job definition cannot use). Before, its record said
"source code not available", which kept it "generated with open issues" and held validation's compute check at BLOCKED although nothing was open.
A JVM job or an unreadable file is still only referenced.

## What Microsoft documents, and what is still unverified

Verified against Microsoft Learn (2026-10-22): notebookutils `fs`, `notebook.run/exit`, `credentials.getSecret(<vault URL>, name)`,
`getToken`, `runtime.context`; `mssparkutils` alias; `%run <name>` (same workspace, depth 5); `%%configure`; `%pip`; runtimes
1.3 (Spark 3.5, Scala 2.12.17, Java 11) and 2.0 (Spark 4.1, Scala 2.13.16, Java 21); Spark Job Definition `SparkJobDefinitionV1`
definition and `POST /workspaces/{id}/items`; every SJD needs a lakehouse; no .NET for Spark; linked services, DMTS-in-jobs and
Synapse linked-service Spark settings are removed; `synapsesql` is not compatible with dedicated SQL pools.

**Not documented, but confirmed by a live run (2026-10-22, workspace `adf-migration-test`).** A notebook whose first cell is tagged
`parameters` (`p = "default"`, `q = "default"`) and whose last cell is `notebookutils.notebook.exit(p + "|" + q)` was run from a
pipeline Notebook activity passing `p = {"value": "override", "type": "string"}` and `q = {"value": {"value": "@pipeline().parameters.x",
"type": "Expression"}, "type": "string"}`. The activity output was `result.exitValue = "override|from_expression"`. So:

* the `parameters` cell tag marks the parameter cell;
* `{value, type}` is the parameter shape, and an Expression value works inside it;
* the notebook's exit value is `activity('<name>').output.result.exitValue` (replaces Databricks `output.runOutput`).

Probe items left in the workspace for you to delete in the portal: notebook `zz_wl_probe_nb`, pipeline `zz_wl_probe_pl`.

**Still not documented, so unverified** (surfaced, never asserted):

* the `ipynb` metadata keys that attach a default lakehouse / Environment (so none are generated: the lakehouse is a required resource);
* `language` values for R Spark jobs (none is generated);
* a Databricks-to-Fabric dbutils mapping (Microsoft has no such guide: the rewrite table is limited to documented names);
* ~~running a Spark Job Definition created by `workloads-deploy`~~ verified 2026-11-17: the generated SJD `hdi_sales_summary` was created and
  run directly through the Job Scheduler (Completed; 9 of 9 rows equal an independent calculation). Running it from the converted pipeline's
  `FabricSparkJobDefinition` activity is described below (2026-11-19) but has no local evidence file yet.

## Limits

* Library compatibility is not checked against the Fabric runtime's package list (only: PyPI libraries go to the Environment,
  JAR/wheel files need uploading, Maven coordinates need review, `dlt`/`dbruntime` do not exist).
* A JAR is binary: its code is not scanned, and its Scala version must match the runtime.
* Spark job code in storage is read only if you pass it with `--source` (the exact storage role is reported otherwise).
* DBFS retrieval (`dbfs/read`) and the Databricks export call were exercised with fakes in tests until 2026-11-11, when those tests were removed; the export call matches the
  one proven live for notebooks, the DBFS call has not run against a real workspace.
* Databricks Job activities: only notebook and workspace Python file tasks migrate, and only the parameter forms listed above (see
  [Databricks Job activities](#databricks-job-activities)). `jobs/get` and the workspace-file export were run against the real
  workspace on 2026-11-13 (az login, Entra ID token), and a job converted with parameters ran in Fabric the same day with outputs
  equal to Databricks ([status-briefing.md](status-briefing.md)). `verify` compares the job's one ADF activity with its task
  activities together (status and runs only: the ADF activity reports no counts).

## The Spark job definition activity's type is `FabricSparkJobDefinition` (2026-11-19)

The converter wrote the activity type `SparkJobDefinition` (the name of the *item*). Fabric accepts that at create but the pipeline fails to start with
`BadRequest` ("Failed to run the Pipeline"), before any activity runs and whatever the ids or connection (found live: bad ids, connection variants,
`defaultLakehouse` shapes, a role for the workspace identity, a `linkedService` block, all identical). A pipeline saved in the Fabric portal showed the real
type: `FabricSparkJobDefinition`, with `typeProperties.sparkJobDefinitionId` (a string or an Expression object), `workspaceId`, and an optional
`externalReferences.connection`. With that type and no connection the pipeline `PL_HDInsightSpark_Test` ran to `Completed` in Fabric (the converted HDInsight Spark
activity; its Spark job definition runs the same file). The connection is optional: a Workspace Identity connection (type SparkJobDefinition) made the run fail
with `UserAccessTokenException` because that identity had no role on the workspace, so the converter does not add one; the run uses the person who saved
the pipeline. All Spark job definition activities (HDInsight Spark, Synapse Spark job, Databricks JAR) use the new type; validation, the catalog's
`fabric_schema` and the connection-needs text were renamed with it. The portal also writes a longer default timeout (`0.12:00:00`); the converter keeps the
source activity's.

**Same check for every other activity type (2026-11-19).** A pipeline with an unknown activity type is accepted at create and then fails to start with
`BadRequest` and no activity run, so create-time acceptance proves nothing. The signature that does: a known type gets a "cannot be null" error for a missing field,
or an activity run when started. Run against Fabric for 22 types, every type the converter writes was recognised except `AzureFunction`, whose type is
`AzureFunctionActivity` (renamed in the handler, catalog and test; a run with a real function app has not been done).

**Run in Fabric 2026-11-19 (converter output, test workspace).** GetMetadata, a Validation (Until + Get Metadata + If + Wait; the loop saw the file, the
Delete then removed it, checked in storage) and Delete ran to Completed. A Web activity ran to Completed and returned the page with a connection of type
**WebForPipeline** (creation method `WebForPipeline.Contents`, parameter `baseUrl`, anonymous); a `Web` connection fails ("The datasetSettings are required for the
connection 'Web'") and a `RestService` one fails ("RestService Connector kind is not valid for WebActivity Activity"). The tool still leaves the Web connection to a
person (a free connection named `web:<host>`, now described with the right type); creating it automatically is not built. A Script activity against the Synapse
connection was accepted by Fabric and reached the connection step, which failed because the dedicated pool is paused: the shape is accepted, execution is not proven.

## Conversion options: several versions of each step, tested in Fabric, a person chooses (2026-11-23)

Data flows, U-SQL scripts and SSIS packages are still translated by the fixed rules first. With the model switched on for the project (Consult:
*Should a model propose other ways to write the translated code, tested in Fabric?*, recommended *No* since 2026-11-26 because *Yes* sends the code to the model, so a person must choose it; or `ADF2FABRIC_LLM=on`), each step can also
get **options** (`agent/assist/options.py`):

* a step the rules translate: the rules' version (`rules`) and one model-written alternative in the DataFrame API (`model-dataframe`);
* a step the rules cannot translate: one model-written version per approach: DataFrame API, Spark SQL over temporary views, and the most literal;
* sources and sinks: none (a model never writes storage I/O).

Each option is checked before it runs (`flags`: Python UDFs, row loops, collecting to the driver, other imports, file I/O in a transform, parts the
model says it could not convert, invalid Python). Then **every option runs in Fabric** (`agent/assist/trial.py`): the notebook
`adf2fabric_option_trials` is created or updated in the chosen workspace and run; each source gets rows generated from its declared schema (nulls,
empty and padded strings, zero and negative numbers, repeated values; **no client data**), each option of a step runs on the same inputs in its own
namespace, and the notebook writes, per option, whether it ran, its columns, rows, time and an order-free hash of its rows to
`Files/adf2fabric_trials/<run>.json` in the lakehouse, read back with the person's own storage sign-in. The ranking puts first the options that give
**the rules' result** (or, with no rules version, the result most options agree on), then those without a blocking flag, fewer flags, faster. A
person reads the code and **chooses** one: the rules option keeps the translation; another becomes an accepted draft (`over_rules` when it replaces
the rules), which the translators use at the next *Generate*, marked `CHOSEN OPTION` in the notebook. An option that failed or gave a different
result cannot be chosen; the notebook is approved again on the Deploy step as before, and only a run compared with ADF proves it.

Where: Convert > *Translate the code* > *Conversion options* (on Review > Compute until 2026-11-25) (Ask the model, Test them in Fabric, read each option, Choose), the API
(`GET /projects/{id}/workloads/options`; `POST .../options/propose` `plans:generate`, `.../options/trial` `migration:execute`, `.../options/choose`
`provision:approve`; audited as `options.propose` / `options.trial` / `options.choose`) and the CLI `adf2fabric translate-options --project P --kind
usql|ssis|dataflow --item X [--propose] [--trial --workspace W --lakehouse L [--apply]] [--choose STEP=OPTION --by NAME] [--show STEP]`.

Checked live on 2026-11-23: the model wrote a DataFrame-API alternative for both steps of the test U-SQL script (29 s). Not yet run: the trial in
Fabric (the Fabric sign-in had expired), so no ranking from real runs exists yet. Every translator now lists its steps with their roles
(`workloads/steps.py`): U-SQL `EXTRACT`/`SELECT`/`OUTPUT`, data flow sources/transforms/sinks, SSIS data flow components and control-flow tasks
(SSIS control-flow steps get options but are not tested on sample data: they have no DataFrame to compare).

**Model options on the SSIS sample and the data flow (2026-11-24).** The model wrote an alternative for all 4 SSIS transform steps
(`orders_etl.dtsx`) and all 3 data flow steps (`DF_Sales_By_Product`). Read side by side (the Fabric trial could not run: the sign-in had
expired): the data flow versions and three SSIS versions mean the same as the rules'. The fourth taught three things:

* **A real bug in the rules, fixed:** the SSIS Aggregate mapped `AggregationType` 6 to `max` and 7 to `min`. Microsoft's table
  (*Transformation custom properties*, read 2026-11-24) says Minimum is 6 and Maximum is 7. Every package using Minimum or Maximum was
  translated backwards until then (`tests/test_ssis.py::test_aggregate_minimum_and_maximum_follow_microsofts_numbers`).
* **The model was wrong once:** it claimed `AggregationType` 2 means Count (non-null) and "corrected" the rules' count of all rows. Microsoft
  says 2 is Count all, so the rules were right; the trial would have caught it (the generated rows hold empty Regions, so the results differ and
  the option cannot be chosen).
* **The prompt named the wrong variables** for components with several outputs (a Conditional Split's `__Big`, an Aggregate's
  `__Aggregate_Output_1`): steps now record every variable they assign (`Step.outputs`) and the model is told them; asked again, its versions
  matched the rules. Its other point is a review note now: an SSIS Sort orders text by the package's locale, Spark by bytes.

### Making the model's answers more deterministic (2026-11-24)

The user's decision: *reference facts + checks* and *same input, same answer* (not a majority of three, not the API at temperature 0).

* **Reference facts** (`agent/assist/reference.py`, files in `agent/assist/reference/`): every request carries the documentation that decides
  the step, quoted, each with its address and the date read: for SSIS the component type's section of *Transformation custom properties* and
  the package's rows of *Integration Services data types*; for U-SQL its simple built-in types and the C# operators its expressions follow
  (integer division, remainder, string `+`, lifted operators, `??`); for data flows the reference entry of every function the statement calls; for
  every kind Apache Spark's *NULL semantics*. The model is told to follow them over memory. Refresh by fetching the same pages again.
* **Shape check** (`options.structure`): an answer must assign every DataFrame variable the rules' version assigns and read only what exists
  at that point (earlier steps' variables, the notebook's parameters, the Spark names the notebook provides). A wrong answer is asked for once
  more with the reason; still wrong, it is kept with the blocking flag `wrong_variables` and cannot be chosen.
* **Pinned model and stored answers**: options are asked of `claude-sonnet-5-5` (`options.PINNED_MODEL`; `ADF2FABRIC_LLM_MODEL` overrides),
  and each answer is stored in `projects/<p>/assist/cache/<sha256>.json`, keyed by the model, the system prompt and the whole request (script,
  step, approach, reference facts, wording). The same request returns the stored answer; a changed script, step, fact or prompt is a new request.
  The answer records the model that wrote it (the CLI also runs a small helper model, which was recorded by mistake until this change).

Live, 2026-11-24, all three scripts (SSIS sample, `DF_Sales_By_Product`, the U-SQL script): 9 answers in 79 s, none rejected by the shape
check; asked again, the same 9 answers in 4 s. With Microsoft's table in the request, the SSIS Aggregate answer counts all rows (`Count all`, 2)
and uses the rules' variable names; the day before, without it, the model had "corrected" both wrongly.

**Conversion options tested in Fabric (2026-11-24).** The trial ran live in the test workspace for all three scripts (`adf2fabric_option_trials`,
about 1.5 minutes per run including the Spark session): U-SQL 2 steps, SSIS 4 steps, data flow 3 steps; every model-written option gave the same
result as the rules on the generated rows (36 source rows; 27, 9 and 1 to 36 rows per step). Thin spot: the SSIS Aggregate and Sort saw a single group
above the package's threshold, so those two comparisons say little. The CLI now takes `--item` in the workload's own spelling when the path given
differs only in slashes (Git Bash rewrote `\fileshare\...` to `\fileshare\...`, which stored the options under a name Generate and the UI did not use).
