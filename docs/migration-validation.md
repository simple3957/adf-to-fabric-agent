# Migration validation

`adf2fabric validate --project <name> [--stage static|api|deployment|runtime|all] [--workspace-id GUID] [--runtime]` checks the
GENERATED artifacts against the SOURCE. It does not use the converter's success response: it reads the raw source JSON and the raw
generated JSON itself (`agent/validation/views.py`), and it never writes to Fabric (every call is a GET, plus the read-only
`getDefinition`). Output: `projects/<name>/validation/validation.yaml` and `report.md`.

## Results

Every applicable check ends in exactly one of **PASS**, **FAIL**, **BLOCKED** (something it needs is unbound, unreadable or not yet
produced) or **NOT_RUN** (not attempted: no credentials, stage not requested). Each carries evidence and remediation. Informational
checks are marked and never decide a stage or the overall status.

## Stages (kept apart)

| Stage | Needs | Proves | Does not prove |
|---|---|---|---|
| static | files only | the generated files are consistent with the source and the documented schema | that Fabric accepts them, or that they run |
| api | `--workspace-id` + read access | the target answers; the workspace is readable and on a capacity; bound connection and item ids exist | that they work |
| deployment | same | each pipeline is deployed and its definition, read back with `getDefinition`, equals the generated file (what deployment itself substitutes is applied first); schedules are present; each generated notebook and Spark job definition the tool deployed equals what it sent, or a person recorded why it was changed (below) | behaviour |
| runtime | `--runtime` and a recorded run | a real run completed and matched its baseline (status, copy counts, lookup results) | anything about pipelines never run |

A Fabric run that **fails** is compared with ADF's own failed run around the same time. When ADF failed at the same activity with the same message
(ids, codes and spacing ignored), the verdict is `same_failure` ("fails like ADF"): the migration reproduces the source, and the cause is the source's data or its
own check, not the conversion. It is never proof (the runtime stage is `BLOCKED`, not passed): nothing completed, so nothing was compared. A failure ADF does
not reproduce, or one with a different message, stays `failed`, and the detail says so.

Runtime never starts a run. It reads the run-and-compare record written by `adf2fabric verify` / `run --apply`. Each recorded run carries the
workspace it ran in (`workspace`; a run recorded before that belongs to the workspace its pipeline was deployed to): validating another
workspace reports that pipeline's runtime check as NOT_RUN, "was in another Fabric workspace", never as passed. The results, the pipeline
states, the diagnosis, confidence and the notebook run taken at Bind follow the same rule (`verify.current_record(project_dir, workspace)`).
It also refuses a run
older than the generated file it is supposed to vouch for. Each saved run is pinned to a hash of the generated file it ran (only when
that file was saved before the run ended; `verify` adds the pin to older records too). For a pinned run the content decides, not the
save time: converting again to the same output, such as a consultation answer changed and changed back, keeps the run's evidence,
while any real change to the file still blocks it.

## The ten categories

1 source inventory (readable, manifest, an independent cross-check of discovery's counts); 2 reference integrity (source
references resolve; generated pipelines hold no unbound placeholders and resolve their dependencies, parameters, variables and
`activity()` reads; a child pipeline this conversion also generated, `<item:pipeline:X>`, is not unbound: deploy publishes children
first and fills in its id, so it is reported as `child_pipelines` (since 2026-11-10; it used to BLOCK the whole validation); 3 target schema (documented Fabric schema, schedules); 4 parameters, variables and expressions (global
parameters normalise to `gp_<name>`, whether a `gp_` parameter or a Variable Library reference; each factory global parameter is matched when a pipeline reads it from the library or as a parameter; dropped expressions fail, rewritten ones are listed; a dataset parameter the dataset never
reads is ignored); 5 activity count, nesting and dependency-graph equivalence (conditions included; a placeholder `Fail` stand-in is
BLOCKED, never matched; a Databricks Job activity run as one Notebook activity per task is paired with those tasks from the job's
own definition in the project, never from the conversion record, only when every task's activity is there, and its linked service
is then no longer needed (since 2026-11-13)); 6 linked services, datasets, connections and secrets (plaintext secrets in generated files fail without
printing the value; each used linked service must be bound, except one whose generated activities use no connection: a notebook or Spark job definition the tool made passes as "not needed", and an activity that is not converted is reported by its own check, not as a missing connection, since 2026-11-17); 7 compute (a generated Fabric notebook / job must have a migration
record, no open issues and an approval; provisioning verification); 8 execution semantics (retry/timeout, ForEach, Switch, Copy
types, triggers); 9 deployment; 10 runtime.

## Inventory comparison

Stable ids: `pipeline:P`, `pipeline:P/activity:A`, `dataset:D`, `linked_service:L`, `trigger:T`, `global_parameter:G`,
`integration_runtime:I`, `dataflow:F`. Statuses: **matched**, **transformed** (differs in a documented way, for example
`ExecutePipeline -> InvokePipeline`, a dataset inlined, a linked service became a connection), **altered** (undocumented
difference), **missing**, **extra** (for example a stale generated pipeline whose source was removed), **unverified**,
**not_applicable**. Diffs are flattened and sorted (key order is not a difference) and redacted by key name and by value shape.

A mapping data flow (`dataflow:F`) with a generated Fabric notebook that a pipeline runs is **transformed**: "converted to the Fabric notebook
'F' by fixed rules, run by <pipeline>". Until 2026-12-07 it said **unverified** even then, which read as if nothing had been converted. That the
notebook gives the same rows is not a static question: it is shown by the runtime check of the pipeline that runs it, which is a required
check of its own, so a pipeline that never ran still keeps the verdict from `MIGRATION_VERIFIED`. A data flow without such a notebook stays
**unverified**, and the note says "not converted yet" (`static.dataflow_component`).

## A pipeline with no run to compare with (`output-check`)

`verify` compares a Fabric run with an earlier ADF (or Fabric) run. If the factory never ran the pipeline, or ran it on other data, the verdict is `no_baseline` and the runtime check is BLOCKED. `adf2fabric output-check --project P --pipeline NAME --source <abfss URL> --target <abfss URL>` reads the source data and what Fabric wrote (CSV with a header, or Parquet; one file or a folder; ADLS Gen2 or OneLake) and compares the row count, the column names and a content hash that ignores row, column and file order. It is read-only; the record `verification/output-checks.json` keeps counts and hashes, never a value. A check with the same pipeline
and name replaces the earlier one, and the record is written under a lock, so two checks finishing together keep both. The Report step runs the same check through
`POST /projects/{id}/output-checks` ([ui.md](ui.md)); there only ADLS Gen2 and OneLake hosts are accepted.

- `matches`: same rows, columns and content. `counts_match`: same count and columns but a different hash (a value changed, or a number or date was written in another type): look at a sample; it does not vouch. `differs`: rows or columns differ.
- The runtime check of a `no_baseline` pipeline passes only if its run completed and every output check of that pipeline is `matches` and was made after that run. The message says there was no earlier run and that only the checked outputs are covered. It never turns a `differs` or failed run into a pass.
- Limits: you give the source and target locations (paths built from parameters or run ids are not worked out for you); no API route or UI step yet; a source in another tenant needs a login that can read it; it does not see Excel, JSON, SQL tables or Delta tables.

## A deployed notebook or Spark job definition changed in Fabric (`change-note`, 2026-12-07)

Until 2026-12-07 validation only checked that a generated notebook or Spark job definition **existed** (`deployment.item_present`); a person
could change it in Fabric and nothing said so. Now `deployment.item_definition_matches` reads each one the tool deployed back with
`getDefinition` and compares it with what Deploy sent:

* a **notebook**: its code cells, in order, and the Fabric Environment attached to it. It is compared with this workspace's copy when Deploy
  made one (OneLake paths pointed at this workspace's lakehouse). Markdown and the metadata Fabric adds are not compared.
* a **Spark job definition**: the fields the tool writes (`executableFile`, `commandLineArguments` argument by argument, lakehouse, libraries,
  language, environment). The message shows the part where an argument changed, for example
  `commandLineArguments, argument 2: ...park-test/output/sales_summary -> ...park-test/output/sales_summary_run2`.

What validation says:

| The item in Fabric | Check | Verdict |
|---|---|---|
| equals what was sent | PASS | |
| changed, **no reason recorded** | FAIL, required: "nobody has recorded who changed it or why"; component `altered` | blocks `MIGRATION_VERIFIED` |
| changed, a reason recorded for **exactly this definition** | FAIL, not required: "Explained by <who> on <date>: <why>"; component `transformed` | stays in the report; does not block |
| changed **again** after the reason | FAIL, required: "changed in Fabric again after the reason <who> recorded on <date>" | blocks until a new reason |

A reason is recorded with `adf2fabric change-note --project P --workspace-id W --item NAME --by "<name>" --reason "<why>"`, with
`POST /projects/{id}/validation/change-notes` (`provision:approve`, `confirm: true`, under the signed-in person's name, audited as
`validation.change_note`), or on the Validate step ("Record why it was changed"). It reads the item now and stores who, why, when and
what differs in `validation/recorded-changes.json`. It is tied to a SHA-256 of the item's compared content, so any later change needs a
new reason. A name, a reason of at least 10 characters (at most 500) and a real difference are required. The CLI reads the workspace back
again right after recording. Environments' library lists are not compared yet: their presence and publish state are
(`deployment.environment_present`).

## Overall status

`FAILED` (a required check failed, or a source component is missing) > `BLOCKED` > `NOT_VALIDATED` (a required check not run, a
component altered / unverified / extra, a stage not requested, or no runtime check passed) > `MIGRATION_VERIFIED`. Only the last sets
`full_success_claimed`, and only when static, API, deployment and runtime all ran and every required check passed.

**Where each stage runs (UI and API, 2026-11-11).** `engine.record` keeps one record. A real deploy reads the workspace back (api and
deployment), recorded runs give the runtime stage, and the Validate step gives the static stage. Static and runtime are worked out
again from the project's files each time. The read-back is kept only while `engine.readback_current` says it still describes the
workspace (same workspace, generated files unchanged by hash, no later deploy); otherwise api and deployment are left out of the
record, and the reason says to deploy to read it back. The verdict is decided over all of them by the same `overall` rule, so
`MIGRATION_VERIFIED` still needs every stage. The view gives each stage's checks (`checks_by_stage`) and what was read back
(`readback`: one row per pipeline, item and connection, from informational `deployment.item_present` / `deployment.connection_present` checks).

## Tests

`tests/test_migration_validation.py`: a cleanly converted baseline validates statically; mutation tests edit the generated files
(drop an activity or expression or parameter, change a dependency, loop setting or schedule, inject a secret, unbind a connection,
swap in a placeholder) and assert the right check turns FAIL / BLOCKED; the API-stage tests that ran against a fake were removed on 2026-11-11 and replaced by real read-only calls (`tests/test_live.py`); runtime evidence cases;
overall-status rules. `tests/test_validation_changes.py` (2026-12-07): a changed Spark job argument and a changed notebook cell or
environment are named, Fabric's own additions are not, a reason is tied to the exact deployed definition, a reason needs a name, a sentence
and a real difference, and an explained change does not block the verdict while an unexplained one does. Opt-in live, read-only: `ADF2FABRIC_LIVE_VALIDATION=1 ADF2FABRIC_LIVE_PROJECT=<id> ADF2FABRIC_LIVE_WORKSPACE=<guid>`.

## Limits

The expression and semantics checks compare text and settings; they cannot prove two expressions mean the same. `getDefinition` for
data pipelines was confirmed live (read-only) on 2026-10-22. Connection credentials are never read: only their type. Event
triggers are BLOCKED by design (no Fabric pipeline schedule). Static identity of activities is by name, which ADF requires to be
unique within a pipeline.
