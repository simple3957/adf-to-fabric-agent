# Status briefing (written 2026-11-04, last updated 2026-11-27)

Replaces the briefing of 2026-10-16, which predated `verify`, `deploy-notebook`, `git-commit`, provisioning, workloads, validation and
`output-check`. Command list: CLAUDE.md. What a person must supply, and where: [manual-inputs.md](manual-inputs.md).

Since 2026-11-24 (details in [consultation.md](consultation.md), [deploy.md](deploy.md), [connections.md](connections.md)):

- **CDC**: ADF change data capture converts to a Fabric Copy job in CDC mode (live 2026-11-19; the snapshot equal to ADF's target, the
  incremental round equal to the source).
- **Consultation**: a production question asked first and never pre-answered; real runs need a validation depth of "run", a non-production
  workspace and a stated test-run write target; model-proposed options off by default; a Spark question for Databricks Job / HDInsight
  activities; selected pipelines bring the pipelines they call; Pilot only with dependency waves; honest Key Vault and typed-secret wording.
- **Deploy safety**: a pipeline holding a converter Fail placeholder is always refused; a same-name pipeline this project did not deploy is
  refused until a person confirms overwriting it; the CLI's `deploy --apply` and `verify --apply` follow the same rules as the API.
- **Tenants**: each linked service's Entra tenant is found (stated, resource id, Resource Graph, managed identity) instead of assumed.
- **Validate** runs the checks the approved brief agreed (it ran the static check only).

## Proven live

On the real sample project `adf-data-migration-7593` (10 pipelines, 56 activities), moved to the Fabric workspace `Practise` on
2026-11-03/04: all 10 pipelines converted, deployed and run. 8 match their last successful ADF run (status, copy counts, lookup results);
`PL_Rig_Orchestrator` and `PL_Rig_Child_FileToParquet` match their previous Fabric run, because the ADF baseline was taken on other data
and the ADF original now fails on the 5,000-row Lookup cap. Validation: API, deployment and runtime PASS; static BLOCKED on two notebook
records (below). Also live: notebook deploy, schedules, a Spark pool and an environment created by provisioning, OneLake shortcuts,
Lakehouse repointing of CSV/Parquet datasets.

On 2026-11-13, project `adf2fabricv1`, workspace `fabric-demo`: the Databricks job behind `PL_DatabricksJob_Params_Test` (job parameter
`run_date` passed by the ADF activity, a notebook task with base parameter `min_amount`, then a Python file task with two arguments)
was read with `jobs/get` (az login, Entra ID token), its two tasks generated as notebooks, approved by a person, created in the
workspace by the Deploy step and converted to two Notebook activities with their parameters. The Fabric run completed and both
outputs equal the Databricks run's row for row (4 rows; 3 product totals). `verify` first reported `no_baseline` (one ADF activity,
two Fabric ones); it now compares the job activity with its task activities together and reports `matches` (status and runs;
a Databricks Job activity has no counts, so the outputs were compared by hand).

Also on 2026-11-13, `PL_DatabricksJob_Lib_Test`: a serverless job whose environment installs a custom wheel and a PyPI package. The
tool read the wheel from Databricks, generated the Fabric Environment `ADF_Migration_Lib_Job_libs` (approved separately by a person),
and Deploy created and published it (about 5 minutes), then created the notebook attached to it. The Fabric run matches ADF and its
output equals Databricks row for row (the wheel's bands and `humanize`'s text). The read-back does not list Environments yet.

On 2026-11-16, ADF global parameters were tested with `PL_GlobalParams_Test` (factory `adf2fabricv1`; `env` is a String, `threshold`
an Int). The converted pipeline reads both from the factory's Variable Library `adf2fabricv1_globals` ([conversion.md](conversion.md#global-parameters-the-factorys-variable-library)).
Deploy created the library in `fabric-demo` and used the existing one in `adf2fabric-package-test` without changing it. Both Fabric
runs returned the ADF baseline: `dev-50000` and `true`. The live read-back (`validate` API stage) does not list Variable Libraries yet.
On 2026-11-18, Float, Array and Object global parameters followed (`PL_GlobalParams_Types_Test`): held in the library as JSON text and
read back with `float()` / `json()`. Deploy refused while the existing library lacked them; a person added the three variables in the
Fabric UI, deploy then used the library, and all eight Fabric values equal the ADF run. ADF refuses SecureString global parameters.

## Where each area stands

| Area | Status | What is missing |
|---|---|---|
| Discovery (Git, ZIP, live ARM, `adf_publish`) | Done | Sovereign-cloud storage suffixes are public-cloud only, and the endpoints are untested |
| Activities | Done for about 35 types | AzureML classic blocked on purpose; SSIS packages are translated to notebooks by fixed rules (2026-11-18, `ssis.py`; flat-file package run live, SQL and loop paths tested only); U-SQL scripts are translated to notebooks by fixed rules (2026-11-17, `usql.py`, run live 2026-11-18: output equal to an independent computation); `SqlPoolStoredProcedure` converts to a Fabric Stored procedure (connection bound by pool name; binding it to the warehouse `warehouse-migrate` made is not built: Fabric's Stored procedure-on-Warehouse JSON is undocumented and no sample or Synapse source exists to check it, 2026-11-17), other Synapse-only types have no rule. Catalog workarounds the tool now does itself (2026-11-17): the 120-activity split, the Copy activity log, a dynamic Validation minimumSize |
| Datasets | Done | Inlined as `datasetSettings` |
| Data flows | Built 2026-11-15; a translated notebook ran in Fabric on 2026-11-17 with output identical to ADF's (filter, derive, aggregate; 10 rows) | A mapping data flow's script is translated to a PySpark notebook by fixed rules and run from a Notebook activity; untranslated steps (pivot, alter row, column patterns ...) raise and are listed, and with `ADF2FABRIC_LLM=on` a person can accept a model draft for one (`assist-dataflow`, built 2026-11-17, no live model call yet); wrangling data flows are generated as a Dataflow Gen2 definition (built 2026-11-17, no live test source) |
| Triggers | Partial | Schedule and tumbling window convert (created disabled). A real tumbling window trigger was never read correctly before 2026-11-18 (fixed); its window parameters now read Fabric's interval-based schedule (`pipeline()?.TriggerEvent?.windowStartTimeUtc`), which is portal-only (no public API), and the window values were equal to ADF in a live run. Storage and custom event triggers become an event bridge (2026-11-19): an Event Grid subscription with the same filters and a Logic App that starts the Fabric pipeline with the same parameters; the tool writes the ARM template (`deploy --triggers`), a person deploys it. Run live 2026-11-19 (service principal mode): the parameters a storage and a custom event produced in Fabric equal ADF's, and Event Grid filtered as ADF did. It replaced the Activator form of 2026-11-18 |
| Connections | Partial | Auto-create for SQL/Synapse, ADLS Gen2, Blob, REST, Databricks; about 50 other types get a verdict only; OAuth and gateway are manual. Each data source's tenant is looked up (2026-11-27, `connections/tenancy.py`); a resource in a tenant whose Azure CLI sign-in expired stays unknown until the person signs in again |
| Storage | Partial | ADLS Gen2 shortcuts and CSV/Parquet repointing; other stores, `wasbs://` and computed paths stay as written |
| Spark workloads | Built; in the UI since 2026-11-16 (generate on Convert, approve and create on Deploy); recording a run is CLI only (`workloads-record-run`) | Generate, approve, deploy, record-run for Databricks notebooks, and for the notebook and Python file tasks of a Databricks Job activity (job read with `jobs/get`, live 2026-11-13; job parameters, base parameters and Python arguments mapped to notebook parameters, run live in Fabric 2026-11-13 with outputs equal to Databricks; other task types stay blocked); a job environment's PyPI packages and workspace wheels become a Fabric Environment (live 2026-11-13); cluster (task) libraries, JARs, Volumes/DBFS files are not migrated |
| Compute (pools, environments) | Built | `compute-deploy` creation not tested (its fake-only test was removed 2026-11-11; provisioning created the same items live) |
| Provisioning | Partial live | Pool and environment live; workspace, capacity, roles, lakehouse, ARM capacity never run live, and their fake-only tests were removed 2026-11-11 |
| Run and compare (`verify`) | Done, live | Compares by activity facts; needs a baseline run |
| Output check (`output-check`) | Built 2026-11-04; on the Report step since 2026-11-05 | For pipelines with no baseline; CSV/Parquet; the paths are given by hand |
| Validation | Done, live | |
| `git-commit` | Built | Never run against a Git-connected workspace (none exists) |
| CDC -> Copy job | Done, live 2026-11-19 | Generated for native CDC Azure SQL -> Azure SQL (merge by keys, disabled schedule); other stores and settings are manual with the reason |
| UI | 9 steps | Generated notebooks, Spark jobs and Environments are translated, approved and created in the UI (since 2026-11-16). No screen for compute deploy, shortcuts, schedules, Copy jobs, event bridges or git-commit: CLI only (see [ui.md](ui.md)); diagnose and output-check are on the Report step |

## Open on the sample project

- The two notebooks in `Practise` were regenerated for its lakehouse (identical code to what is deployed and ran). They are not bound yet:
  a person binds them on the UI's Deploy step (Check / Bind, added 2026-11-04), then the static stage can pass.
- The ADF original of `PL_Rig_Child_FileToParquet` checks a Lookup count against rows copied, which fails above 5,000 rows. The project's
  converted copy compares Copy `rowsRead` with `rowsCopied` instead; ADF itself is unchanged by agreement.

## Known issues

- Closed (2026-12-04): `PL_HDI_Spark_Test` was run through the converted pipeline again, in the rebuilt free-trial factory
  (`zz-adf2fabric-trial`, workspace `adf-fabric-test1`, storage in another tenant read through a OneLake shortcut). The pipeline
  Completed, and its output equals the independent expected result (9 of 9 rows, same SHA-256). The evidence is in
  `projects/zz-adf2fabric-trial/verification/hdinsight/`. There is still no real HDInsight run to compare with: a free trial's 4 vCPU
  cannot hold a cluster.
- Closed (2026-12-07): the Databricks Job tests were rebuilt in the free-trial subscription (Premium workspace `zz-a2f-trial-dbx`, storage through a
  Unity Catalog external location on the Access Connector's managed identity, ADF through its managed identity). The 3 pipelines ran in ADF and in
  Fabric and match, and all 8 outputs equal Databricks row by row (`projects/zz-adf2fabric-trial/verification/databricks/`). Serverless compute
  there could not install from PyPI, so `humanize` is installed as a workspace wheel. Also rebuilt and passed on 2026-12-04/07: ADF CDC → Copy job
  (`projects/zz-trial-cdc/verification/cdc/`) and U-SQL (`projects/zz-adf2fabric-trial/verification/usql/`).
- Partly closed (2026-12-03): the Databricks Job tests of 2026-11-13 now have an evidence folder in project `adf2fabricv1` (`verification/databricks-job/`): both Fabric runs and every activity succeeded, and the parameters, task order and libraries equal the Databricks jobs, read back from Fabric. The row-for-row output comparison with Databricks was not kept and cannot be repeated while the factory's subscription is out of credits (its storage account is disabled).
- Open: `tests/test_live.py` defaults to project `adf2fabricv1-ui-check`, which exists on one machine only; elsewhere set
  `ADF2FABRIC_LIVE_PROJECT`.
- Fixed: `workloads-generate` run without the code used to replace a generated, approved record with `blocked`; since 2026-11-05 it
  keeps the earlier record and says so ([workload-migration.md](workload-migration.md)).

## Known test issue

`tests/test_hardening.py::test_finished_jobs_are_still_listed_after_a_restart` failed once in a full run and passes alone; not yet explained.

* HDInsight Spark / Spark job definition activities: the activity type is `FabricSparkJobDefinition` (was `SparkJobDefinition`, which failed to start); the converted HDInsight Spark pipeline ran to Completed in Fabric on 2026-11-19 (see docs/workload-migration.md).
* 2026-11-24 verification run on the live factory and the test workspace (`adf2fabricv1-ui-check`, now the live tests' default project): the source was
  re-imported (20 pipelines; 4 new); 3 new pipelines and the event-trigger version of `PL_GlobalParams_Test` deployed and ran (Completed; the
  `Trigger_event` step ran live for the first time), the tumbling-window schedule created disabled. Fixed on the way: `workloads-generate --pipeline`
  replaced the whole workload manifest (now keeps the other workloads, approvals and Fabric ids); validation did not scan `changeDataCapture/`
  (reported the file missing) and did not know Fabric's `Cron` schedule type (reported every interval schedule as different). Open, waiting for a
  person: `PL_GlobalParams_Types_Test` (the workspace's Variable Library lacks 3 new variables; the tool never modifies an existing library) and
  `PL_HDI_Spark_Test` (its generated Spark job definition awaits approval).
