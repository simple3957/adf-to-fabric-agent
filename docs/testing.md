# Testing

Run: `python -m pytest -q` from the repo root.

**No test uses a stand-in (since 2026-11-11).** Every test runs the tool's real code. Tests that replaced Fabric, Azure, Databricks,
SQL, Git or the API with a fake object, a mock or `monkeypatch.setattr` were removed, and so was demo mode. Tests still build real
local git repositories, write real files under `tmp_path`, read the ADF source samples in `tests/fixtures/`, and set environment
variables (`monkeypatch.setenv`).

## Real calls (`tests/test_live.py`)

These run on **every** `pytest` and need the machine's `az login` and the network. They only read: ARM GETs, Fabric GETs and
`getDefinition`. The validation report they build stays in memory and never replaces the project's own.

| Test | What it proves |
|---|---|
| Fabric workspace | an `az` account signed in on this machine reads the workspace, and the workspace is on a capacity |
| Static, API and deployment validation | the real project validates with no failed or blocked required check against the real workspace |
| Items exist | every notebook, pipeline, lakehouse and connection id the generated pipelines use exists there |
| Runtime | a run is counted only when it was made in this workspace, and "verified" is never claimed without one |
| ADF factory | the factory the project was read from answers to `az login`, and its pipelines are exactly the project's source pipelines |

Which project and workspace:
* `ADF2FABRIC_LIVE_PROJECT`: the project under `projects/` (default `adf2fabricv1`).
* `ADF2FABRIC_LIVE_WORKSPACE`: the Fabric workspace id (default: the workspace of the project's last deployment).

The Fabric account is whichever signed-in `az` account can read that workspace. No tenant, workspace or subscription id is
written in the tests.

These tests fail when there is no sign-in, no network, or when the real state is not what the project says. For example, the
ADF test fails when someone changed the factory after the project last read it.

## What is no longer tested

The removed tests were the only checks of these behaviours. Nothing tests them now:

* error handling: timeouts, retries, a workspace with no capacity (401, 403 and 404 answers are tested again, below);
* writes: deploy, create a notebook, create a connection, provisioning, triggers, `git-commit`.
  Real write tests were not added, because only reads were agreed. What is tested is the refusal before a write: the dry-run rules
  (`test_validate_and_deploy_follow_rules.py`, `test_deploy_overwrite.py`, `test_deploy_schedules_and_copy_jobs.py`) and the confirmation
  every Fabric-changing route needs (`test_api_permissions.py`);
* the API routes' behaviour and the UI pages that ran on demo data.

Tested again since 2026-12-03, without stand-ins (`tests/test_api_permissions.py`): the route-by-role permission table. Users of each role
are made by the real user store and call the real app in token mode. `ROUTES` pins every route's permission (a new route fails until it
is added); each role gets 403 exactly where it lacks one; no token is a 401; each stage's own permission; another organisation's project
is a 404; a workspace outside the user's grants is refused; ten Fabric-changing or accepting routes refuse without `confirm: true` and
then change no project file and audit nothing as started. A route that would call Azure or Fabric (or sign this machine in or out) is
only sent where it must be refused.
* SQL Server, ADLS and Databricks discovery, and source intake from ARM.

## Before saying a stage works

Run it on the real project under `projects/`, not only on the fixtures in `tests/fixtures/`. Synthetic fixtures alone have missed
false positives.

* **Live tests' default project (2026-11-24):** `tests/test_live.py` now reads `adf2fabricv1-ui-check` (the project walked through the UI and deployed to the test workspace) unless `ADF2FABRIC_LIVE_PROJECT` says otherwise. The earlier default, `adf2fabricv1`, had drifted from its Nov 13 deployment in another workspace, so its failures said nothing about the tool.
