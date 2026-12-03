# Consultation capability

## Simple mode (the default)

The consultation is **simple by default**: only the main points the project cannot choose for itself are asked, each already answered with its
recommendation and the reason. `brief.ESSENTIAL` lists them, and each is asked only when discovery found what it is about:

| Main point | Question ids |
| --- | --- |
| Production or not (asked first, never pre-answered) | `target.production` |
| What moves | `scope.mode`, `scope.pipelines` |
| How Fabric reaches the data | `connections.tenancy` (same tenant or different tenants), `connections.credentials` (where secrets come from), `connections.vault_url` |
| How pipelines reach files | `storage.route`, `storage.lakehouse` |
| Where notebooks run | `compute.engine`, `compute.paths` (*direct* keeps the generated notebooks' storage paths: Convert's *Translate the code* then does not route them through OneLake shortcuts, 2026-11-25) |
| Whether a model proposes other versions of translated code | `compute.options` (recommended **off**: *on* sends the script or package to Claude) |
| Pipelines that cannot be deployed yet | `pipelines.unsupported` |
| How far to prove it, and where test runs may write | `validation.depth`, `validation.run_targets` |

On the real sample estate (10 pipelines, 4 linked services) that is 6 questions, all pre-answered, against 27 in the full consultation. Every other question has a
safe default and is asked only with `ADF2FABRIC_CONSULT=full`. **Nobody has to approve anything**: **Save settings** is the whole step. It makes the
run follow those settings under the signed-in person's name; changing one saves a new version. Saving nothing leaves the run on its normal defaults,
and the Next button stays open. A conflict or an open required question keeps it a draft and the screen says why.

**Key Vault.** `connections.credentials` offers *Azure Key Vault*: name one vault (`connections.vault_url`, checked to be an Azure Key Vault endpoint) and the Connect
step starts every service on its "secret in Key Vault" method with the vault filled in. When ADF already read a service's secret from a vault, that vault and secret
name are taken from ADF's own Key Vault linked service, so nothing is typed; with exactly one Key Vault linked service in ADF the question is answered for you.
The backend reads the secret with the signed-in person's own Azure sign-in, sends it once to Fabric and drops it; nothing is stored.

**Tenancy.** `connections.tenancy` asks whether the source data and Fabric are in the same Microsoft Entra tenant. With different tenants the Connect step says a workspace
identity or Entra sign-in cannot reach the other side, and the brief lists the other tenant's approvals as prerequisites.

Simple mode never repoints storage to a lakehouse nobody chose: it recommends keeping the original connections until a lakehouse exists and is bound
(`ItemToId lakehouse:<name>`), and it never invents a lakehouse name. Choosing the lakehouse route yourself needs the name, and until that lakehouse is bound
the converted pipelines hold `<item:lakehouse:NAME>` placeholders and validation says BLOCKED (not FAILED).

**Defaults that protect the client (2026-11-26).**

* `compute.engine` is also asked for Databricks Job and HDInsight Spark activities. They have no Fabric activity that calls their source compute (a Databricks Job is blocked while Spark stays on Databricks; HDInsight Spark always becomes a Spark job definition), so *Move them to Fabric Spark* is recommended for them; nothing is created before a person approves it. With only notebook activities, keeping the source compute is still recommended.
* `compute.paths` recommends shortcuts only when storage is repointed to a lakehouse; otherwise *direct*, so the recommended answers never conflict.
* `pipelines.unsupported` asks what to do with pipelines that cannot be deployed yet. The recommendation, *Convert them and report each activity; never deploy them*, keeps them in the conversion (so the report shows every activity) and Deploy refuses each one; *Leave them out of this run* skips converting them. The reason names the pipelines that only wait for a step (`brief.STEP_FIRST`: a Databricks Job, once its notebooks are approved) apart from those that need a redesign.
* `compute.options` is recommended **off**. Saving the simple consultation records its recommendations, so *on* as the recommendation would have sent client code to the model without anyone choosing it; the option now says what leaves the machine.

**Production and real runs (2026-11-27).**

* `target.production` is asked first and has no recommendation: Fabric does not say reliably whether a workspace is production, so a person answers, and the simple consultation stays a draft until they do. *Yes* makes a pilot of the first wave the recommended scope (when the dependency waves exist) and never allows a real run.
* `validation.run_targets` is asked when validation would start real runs: a converted pipeline writes to the same tables and files as its ADF original, so a test run while ADF still runs can load data twice or move a watermark twice. The answer (*only non-production data*, or *the same data as ADF, only for pipelines whose ADF trigger is stopped first*) is a statement a person makes: the tool cannot check where a connection points. Without it, `allow_real_runs` stays false and the API refuses a real run (409).
* `validation.depth` recommends *Static, API and deployment checks* until a pipeline has a recorded Fabric run in the chosen workspace; it shows "N of M pipelines have a recorded Fabric run" (from the run-and-compare record, `verify.current_record`) and offers *compare recorded runs* only when that number is not zero. A deployed pipeline is not a proven one until a run matches ADF.
* The simple consultation shows each question's explanation on its card, and the settings table says which settings only the CLI carries out (Git: `git-commit`). Since 2026-12-03 the UI's Deploy also creates the schedules (switched off; its option starts from `pipelines.triggers`) and the Copy jobs; before, it created pipelines only. The CLI's `verify --apply` follows the same rule as the API's verify stage (`brief_record.real_runs_refused`, since 2026-11-27): an approved brief that does not allow real runs, or one agreed for another workspace, refuses it before anything is signed in or started. Without an approved brief neither refuses on the brief's account.

**Tenants (2026-11-27, P3).** `connections.tenancy` is no longer assumed: **Find tenants** (read-only) looks each linked service up
(see [connections.md](connections.md#which-tenant-each-data-source-is-in-2026-11-27)). When every linked service that needs a connection is
found, the answer comes from the lookup and is not asked; otherwise the recommendation follows what was found and names the unknown ones.
Before any lookup there is no recommendation, so a simple brief stays a draft until a person answers or looks them up. `Settings` adds
`cross_tenant_services` and `tenant_unknown_services`; the Connect step names the linked services in another tenant.

**Same-name pipelines (2026-11-27, P3).** `target.existing` is now read: deploy refuses and names a same-name pipeline this project did not deploy until a person confirms overwriting it, unless the approved brief says *Update it from ADF* for a workspace it does not call production (see [deploy.md](deploy.md)). The question stays in the full consultation; simple mode uses the safe default (check). It is not asked on the Consult step only when such pipelines exist, because the Consult step comes before the workspace is read: the dry run is where they are found and named.

**Scope and connections (2026-11-27, P2).**

* *Only selected pipelines* adds the pipelines a chosen one calls, directly or through others (`brief._called_by`), because Fabric needs a child deployed before its caller. The settings list them (`added_for_calls`, shown as *Added because a chosen pipeline calls them*). A child that is held back, or that discovery did not find, is not added, and the conflict still names it.
* *Pilot* is offered only when the dependency waves exist (Review step: Resolve dependencies). A pilot answer saved before the waves went away is ignored with its reason, and the scope goes back to the recommendation.
* `connections.credentials` says what really happens to a secret. *Azure Key Vault*: Fabric connections have no Key Vault credential, so the tool reads the secret with the person's Azure sign-in and copies it into the connection once (`connections/keyvault.py`); after a rotation in the vault, update the connection in Fabric too. *Typed*: held by the tool for 30 minutes, never saved in the project, and stored by Fabric, encrypted, in the connection. The Connect step reuses a Fabric connection with the same type and address by itself whatever is answered; *Reuse existing connections* starts a linked service's form on *Use an existing Fabric connection* only when Fabric has one that fits it.

Not asked, so using their defaults: `target.git` (commit to the workspace's Git: off) and `security.sensitive` (no data-owner approval gate).
Provisioning approval, the Spark workload approval and the typed confirmation before a real change are separate safeguards and are unchanged.

`ADF2FABRIC_CONSULT=full` restores the full consultation exactly as described below: every question, submit, and approval by a second approver.
The API reports which mode it is in (`mode` in the brief view).


The Consultation Agent is the second lifecycle stage, after
[Intake](intake.md) and before Discovery. It is a **deterministic readiness
gate**: it establishes and *actually validates* the access needed to begin
Discovery for the current engagement, then emits a **READY / BLOCKED** decision
and a machine-readable handoff contract. Then it **stops**.

Consultation answers: *"Do we have everything required to begin Discovery for
this ADF + SQL Server + ADLS Gen2 → Microsoft Fabric, like-for-like migration?"*

See [migration-capability.md](migration-capability.md) for the authoritative
scope (like-for-like only; five current connectivity domains).

## Deterministic, no LLM

Consultation captures **explicit human-provided input only** and validates it
against strict pydantic schemas. It performs **no** LLM reasoning, **no**
inference, and makes **no** assumptions when information is missing — a missing
required value fails clearly. Connectivity validation *does* use the network
(that is its purpose); nothing else does.

## Inputs

| Input          | Required | Notes                                                     |
|----------------|----------|-----------------------------------------------------------|
| `project_name` | yes      | An existing project (Intake must have run).               |
| `input_path`   | yes      | Path to the structured questionnaire YAML (`--input`).    |

The questionnaire is the canonical interface. Its schema is documented in the
[Consultation questionnaire skill](../skills/consultation/questionnaire.md).
Credentials are supplied only by **reference** (env-var names); actual secrets
are resolved from the environment at validation time and never persisted.

## Flow

```text
load questionnaire → validate migration definition → classify capability fit
   → validate connectivity (5 domains) → evaluate readiness → persist → STOP
```

## The five connectivity domains

| Domain       | What is validated (genuine auth/reachability/permission)          |
|--------------|-------------------------------------------------------------------|
| `repository` | Source repo (from Intake) reachable on the recorded branch.       |
| `adf`        | ADF factory reachable via ARM (auth + permission).                |
| `sql_server` | Connect + `SELECT 1` against the configured database.             |
| `adls_gen2`  | Storage account (and optional filesystem) reachable + accessible. |
| `fabric`     | Target workspace reachable via the Fabric API.                    |

Each connector performs a **narrow** check only. None enumerate, read, inspect,
or profile the source estate — that is Discovery.

Connectors live behind an injectable registry
(`adf2fabric.connectivity.registry`), the extension point for future ETL tools,
warehouses, storage technologies, and targets.

## Required / provided / validated

Each domain independently tracks distinct states (never collapsed):

- **required** — is this access needed for the engagement?
- **mandatory** — does failure block readiness? (optional requirements never block)
- **provided** — were the config + credential references supplied?
- **validated** — did the genuine connectivity check succeed?

## Readiness gate

- A **mandatory** requirement that is not validated → a **blocker**.
- An **optional** required requirement that is not validated → a **warning**.
- A requested migration **mode** outside like-for-like → a **blocker** (recorded,
  never reinterpreted).
- Unsupported *additional* requirements → recorded + flagged as **warnings**.

```yaml
readiness:
  status: blocked
  blockers:
    - requirement: sql_server
      reason: "sql_server connectivity could not be validated. (...)"
```

`READY` only when every mandatory requirement is actually validated.

## Output (`consultation.yaml`) — the Discovery handoff

Persisted at `projects/<id>/consultation.yaml`, secret-free. Contains: project id
+ `source_commit_sha` (provenance pin from Intake), `created_at`/`updated_at`,
the echoed migration definition / requested scope / success criteria /
constraints / exclusions, a deterministic `capability_fit` block, the five access
requirements (with non-secret config + credential references + states), the
per-domain connectivity outcomes, the readiness decision, and `provenance` tags.

Discovery consumes this directly and does not reconstruct it.

## Timestamps & reproducibility

`created_at` is set once. `updated_at` bumps only when the consultation content
changes (timestamps and volatile `validated_at` excluded). Re-running with
identical input yields semantically equivalent output.

## Security

- No secret is ever persisted — only references (env-var names, auth mechanism,
  connection metadata like server/database/storage account/workspace id).
- Connectors resolve credentials from the environment at validation time and
  discard them; any credential is redacted from error text.

## Scope boundary

After the readiness decision is recorded, Consultation **hard-stops**. It does
not read `source/`, does not inspect ADF JSON, does not enumerate ADF artifacts /
SQL schemas or tables / ADLS containers, directories or files, and does not
create Fabric artifacts. Those belong to Discovery and later stages.


## The migration consultation (after discovery): how the migration should happen

Readiness (above) answers "can we start?". The migration consultation answers "how should it happen?", after discovery and
before anything moves (`agent/consultation/brief.py`, `brief_record.py`). Ideas taken from the Synapse accelerator's agent mode.

* **Grounded in discovery.** A question is asked only when discovery found what it is about: notebook activities, file
  datasets, self-hosted runtimes, Key Vault secrets, linked-service parameters without a value, schedule or event triggers,
  data flows, activity types with no automatic Fabric route (from the conversion rules, over the whole estate; a Databricks
  Job activity whose job was read, can run as Fabric notebooks and has every notebook task generated and approved is not
  counted, since Deploy creates those notebooks and convert replaces it — so "hold back" no longer removes it, since
  2026-11-10), safe reconstruction proposals. Things discovery cannot see (network rules, data volumes, the capacity actually needed) are asked
  and listed as not visible.
* **Read, not asked.** The Fabric workspace chosen on the Connections step, a lakehouse already bound and the Invoke-pipeline
  connection are read from the configuration. That configuration is recorded with the brief, so everyone who looks at it
  sees the same brief (an approver's own session never changes it).
* **Recommendations with reasons.** Each recommendation is computed from the discovered counts and says why. It is used only
  where nothing is answered, shown as a recommendation, and becomes an answer only when someone accepts it.
* **Every question says what its answer does:** `run` (the run follows it), `gate` (the agent stops for a person), or
  `record` (kept in the brief for the team).
* **A versioned, approved brief.** Answers are checked against each question's own options. A brief is submitted (every
  required question answered, no conflicts), then approved by someone holding `provision:approve`, against the fingerprint
  of the answers they read. Changing an answer, or a change in what discovery found, puts it back to draft; the run then
  stops following it until it is approved again. Carrying out the brief (converting its subset) never takes its approval away.

Guards found by testing the consultation against misuse:

* The brief is bound to the Fabric workspace it was agreed for (recorded with it, never shown by id). Deploying, or starting real
  runs, in another workspace is refused until the brief is reviewed and approved for that workspace ("Use the workspace chosen now").
* A stored answer is validated again each time it is read (a rule that tightened, a hand-edited file): an invalid one is ignored,
  its question is open again, and the reason is shown. A lakehouse name must be a name (letters, digits, `_ . -`), not a sentence.
* Holding back every pipeline is a conflict, and an empty scope never turns into "convert everything". A scope that leaves out a
  pipeline the chosen one invokes is a conflict too (deployment would refuse the caller).
* Saving a topic never accepts a recommendation nobody chose: recommendations are shown, not pre-selected.

What the approved brief drives today:

| Answer | Effect |
|---|---|
| Scope (all, selected pipelines, pilot = first dependency wave), unsupported activities held back | the pipelines `convert` takes |
| Storage: repoint to a lakehouse, its name | `convert --lakehouse` (the storage map is refreshed first) |
| Reconstruction proposals | `convert --apply-reconstruction` |
| Validation depth, sensitive-data restriction | validation stages; whether real runs may be started (`verify` with `run` is refused otherwise) |
| Gateways, network, capacity, Invoke-pipeline connection | prerequisites listed for a person |

The API's `convert` stage follows an approved, current brief automatically; the CLI does with `convert --from-brief`.
Everything else is recorded in the brief (Markdown download) for the team.

CLI: `brief` (show; `--markdown`, `--questionnaire` to export), `brief-answer --set ID=VALUE`, `brief-accept`,
`brief-import --file`, `brief-submit`, `brief-approve --fingerprint --by`. API: `GET/PUT /projects/{id}/brief…`
(read: `reports:view`; answer, accept, import, submit: `plans:generate`; approve: `provision:approve`; audited).
UI: the Consult step, between Review and Connect.
