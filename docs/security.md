# Security: trust boundaries, roles, authentication and what is not yet covered

**Status: hardened, not certified production-secure.** The controls below are implemented. Their negative tests (`tests/test_api_security.py`) ran the API on demo
data and were removed with every stand-in on 2026-11-11. Since 2026-12-03 `tests/test_api_permissions.py` checks again, with real users
and tokens and no stand-ins: every route's permission, each role's 401/403 answers, stage permissions, organisation scoping (404), workspace
grants, and that every Fabric-changing route refuses without `confirm: true`. The other controls are **not tested automatically now**; see [testing.md](testing.md). The application must not be described as production-secure until the deployment checks at the end
have been completed and an independent review has been done. See "Remaining limitations".

## Trust boundaries

| Boundary | Who is trusted | Enforced by |
|---|---|---|
| Browser -> Streamlit UI | nobody by default: the UI asks each person for their own API token (kept in that browser session only) | UI sign-in gate; the UI holds no migration logic |
| UI / any HTTP client -> API | an authenticated principal, for what its roles allow, in its own organisation | `api/security/*`, `api/app.py` |
| API -> Azure / Fabric / Databricks / Git | the SERVER's own credentials (Azure CLI session, tokens it is given); a client never supplies credentials for them except a one-request Git token | grants, URL guards, per-stage permissions |
| API -> project files | the server process | organisation ownership per project; ids validated; archives extracted by a hardened reader |
| CLI -> everything | the operating-system user who runs it (it already holds the files and the `az` session) | OS permissions; sensitive commands audited |
| Uploaded archives, repositories, ADF JSON | untrusted input | validation before use; nothing in them is executed |

The Azure CLI sign-in is **machine-wide**: it belongs to the server's operating-system user, not to an API user. Anyone allowed to use
it (`azure:use`) acts through that session, restricted to the subscriptions, tenants, accounts and workspaces they were granted.

## Authentication

* Modes (`ADF2FABRIC_AUTH_MODE`): `token` (every request needs a valid bearer token) or `disabled` (the historical local mode: one implicit
  user with every role, **loopback only, one person**). Default: `token` when users exist or `ADF2FABRIC_API_TOKEN` is set, else `disabled`.
* The server **refuses to listen beyond loopback** unless authentication is on.
* Users and their tokens: `adf2fabric auth-user-create --id ann --org acme --role analyst --subscription <id> --workspace <id>` prints the
  token once. Only a SHA-256 hash is stored (`<projects>/_auth/users.yaml`); tokens are 256-bit random values; comparison is constant-time.
  Rotate with `auth-user-rotate`, disable with `auth-user-update --disable`.
* The legacy single `ADF2FABRIC_API_TOKEN` still works and maps to one admin of the `default` organisation. Prefer named users; the shared
  token is not attributable to a person.
* Failed sign-ins lock a client's guesses out after 8 attempts for 5 minutes (per client address hash) and are audited. A valid per-user
  token is never held back by that lockout (it cannot be guessed, and a proxy or office address must not lock out real users); the shared
  legacy token can be guessed, so it stays behind it. A request with no token at all is a plain 401 and is neither counted nor locked out: nothing can be
  guessed without a token, and the UI's sign-in page sends one on every load. A damaged user store refuses everyone (503); it never lets anyone in.
* The Host header must be a plain host (and numeric port) on the allow-list: `127.0.0.1:8765@evil.example` is refused.
* A brief cannot be approved by the person who submitted it (four eyes; the single user of an unauthenticated local install is exempt).
* Brief, journey and notes records are changed under a per-file lock (a thread lock plus an OS file lock on a `.lock` sidecar) with unique
  temp files, so concurrent requests, several API processes and a CLI run beside the API do not lose each other's changes. A network file
  system that ignores OS locks is not covered.
* A ZIP is refused whole, with a plain reason, for a file name the OS cannot create (`< > : " | ? *`, control characters, a trailing dot or
  space), for JSON nested more than 100 levels deep, as well as for the earlier traversal, symlink, bomb and reserved-name cases.
* Bearer tokens travel in the `Authorization` header only. There are **no cookies**, so classic CSRF cannot ride a credential.
* Short-lived credentials: Azure tokens come from the Azure CLI per call and are cached in memory for their lifetime only; Databricks and
  Key Vault tokens are read from environment variables you name, used for one request, never stored.

## Roles and permissions (server-enforced on every route)

| Permission | Allows |
|---|---|
| `projects:view` | list/read projects of your organisation, linked services, connectors, session, mode |
| `reports:view` | conversion summary, hand-over, connections report, job status and results |
| `sources:import` | upload an archive, test a source, import a source into a project |
| `discovery:run` | discovery / semantic / reconstruct stages; read Azure inventory you are granted |
| `plans:generate` | convert, compute assessment, connection choices and secrets, dry-run deploy, verify (read-only), dry-run connection apply |
| `azure:use` | use the server's Azure sign-in within your grants (accounts, subscriptions, tenants, Fabric workspaces) |
| `provision:approve` | approve target changes that create or configure resources (workspace identity) |
| `migration:execute` | change the target: deploy with apply, create connections for real |
| `credentials:manage` | start/end the server's Azure / Fabric CLI sign-in |
| `users:manage` | create, change, disable users of your organisation; read the organisation's audit events |

| Role | Permissions |
|---|---|
| viewer | projects:view, reports:view |
| analyst | viewer + sources:import, discovery:run, plans:generate, azure:use |
| approver | viewer + provision:approve |
| operator | analyst + migration:execute |
| admin | all |

Planning does not imply executing, and approving does not imply executing: an analyst prepares everything; changing the target needs
`migration:execute`; creating a workspace identity needs both `provision:approve` and `migration:execute`. Give one person both only if
your process allows it. `tests/test_api_permissions.py` (2026-12-03) checks this for every route and role, with real users and tokens.

## Scoping (tenancy)

* Every project belongs to one organisation, recorded at creation (`projects/<id>/access.yaml`). A principal sees and changes only its own
  organisation's projects, **whatever its role**. Another organisation's project is reported as not found (404), identical to a missing one.
* Projects created before ownership existed belong to `ADF2FABRIC_LEGACY_ORG` (default `default`).
* Jobs, uploads and sessions are scoped the same way (and uploads to the uploading user). A session id chosen by a client is namespaced by
  organisation and user, so it cannot reach another principal's session or held secrets.
* An import never overwrites another organisation's project (409). It does disclose that the name is taken.
* **Grants** limit what a client may point the server at: `subscriptions`, `tenants`, `accounts`, `workspaces` (lists, or `*`). A
  client-chosen value is checked at every use (selection, import, stage, connection apply); lists of inventory are filtered by grants.
  Nobody can create a user with more permissions or grants than they hold.

## Input and request protection

* Identifiers that become paths or are passed to tools (project, upload, session, resource names, GUIDs, linked service names, git
  revisions, subdirectories) are validated and rejected, not repaired. Git sources must be `https`, public, port 443, without credentials in
  the URL, not an internal name, and (after DNS resolution) public addresses only; `ADF2FABRIC_ALLOWED_GIT_HOSTS` narrows it further.
* Archives: size-capped while streaming, checked to be a ZIP, owner-bound, at most 5 pending per user, extracted only by the hardened
  reader (rejects traversal, absolute and drive paths, symlinks, encrypted entries, case collisions, bombs) and deleted after use.
* Middleware before every route: Host allow-list (DNS rebinding), Origin check on state-changing requests (CSRF for the no-credential
  local mode), `Content-Type: application/json` required for state changes (the form types a cross-site page can send without a preflight
  are refused), JSON size cap, refusal of undeclared (chunked) JSON, security headers, request id, rate limits (per principal; stricter for
  sensitive operations; a loose ceiling per client).
* CORS: only `ADF2FABRIC_ALLOWED_ORIGINS`, specific methods, no credentials. API documentation endpoints are disabled.
* Errors: validation errors never echo submitted values; unexpected errors are generic; job logs and errors have server paths removed
  and secrets redacted; no stack trace leaves the server.
* SQL / command injection: the API builds no SQL or shell strings from client input; Git and Azure CLI calls take validated arguments.

## Audit

`<projects>/_audit/audit.jsonl`: one JSON object per sensitive action (sign-in failures and lockouts, authorisation and grant denials,
rate limiting, uploads, imports, stage runs, connection applies, workspace identity, credential sign-in/out, user changes, and the CLI
commands that deploy, run, verify, provision, approve or create users). Fields: time, request id, actor, organisation, action, resource,
outcome and a few short redacted details. **Never** secrets, tokens, request bodies, URLs with credentials or client addresses (a failed
sign-in records a short hash of the address). Lines are hash-chained (`adf2fabric audit-verify`): tamper evidence, not proof. Ship the log
to append-only storage for real assurance. Read your organisation's events with `GET /admin/audit` (`users:manage`).

## Provisioning, validation and the guided UI routes

These are exposed over HTTP, each with its own permission (`ROUTES` in `tests/test_api_permissions.py` lists every one; a new route fails that test until it is added):

| Route | Permission |
|---|---|
| `GET .../inventory`, `waves`, `compatibility`, `validation`, `report`, `provisioning` | `reports:view` |
| `GET .../package` (the Fabric package as a ZIP; it holds the pipelines' connection ids, never a credential; audited `package.build`) | `reports:view` |
| `GET .../pipeline-connection` (pipelines that need an Invoke pipeline connection, the one set, the tenant's choices) / `PUT` (sets it; a seen connection must be FabricDataPipelines; audited `binding.set`) | `reports:view` / `plans:generate` |
| `GET .../workloads/approvals`, `.../approvals/{ref}/code` (generated code to read) / `POST .../workloads/approve` (`confirm: true`; records the signed-in person; audited `workloads.approve`) | `reports:view` / `provision:approve` |
| `POST .../workloads/code` (`confirm: true`; keeps a supplied SSIS package / U-SQL script under `workloads/code/`; the target path is built by the server from the workload, never from the request; a package must parse as XML with DOCTYPE / ENTITY refused; audited `workloads.code_supplied`) | `plans:generate` |
| `POST .../provisioning/plan` (read-only) | `plans:generate` + `azure:use` |
| `POST .../provisioning/approve` | `provision:approve` (not held by analysts or operators) |
| `POST .../provisioning/apply` | `migration:execute`; `apply: true` also needs `confirm: true` and a finished dry run of the same, approved, unchanged plan |
| `POST .../stages/deploy_apply` | `migration:execute`; needs `confirm: true` and a dry run of the same pipelines in the same workspace within the last hour |
| `POST .../stages/dependencies`, `workloads`, `validate` | `discovery:run` / `plans:generate` |
| `POST .../stages/verify` with `run: true` (starts REAL Fabric runs, then compares with ADF) | `plans:generate` + `migration:execute`; needs `confirm: true` and 1-20 named pipelines; audited as `verify.run` |

* Views go through `api/views.sanitize`: keys that can carry paths, tokens, connection strings, code or hashes are dropped, strings are
  scrubbed of paths and bearer tokens and bounded, and job results and errors leave the server the same way. Provisioning steps are shown by an
  opaque `ref` and the workspace by its display name, never by resource id. Redaction is server-side; the UI never masks.
* `Idempotency-Key` (8-64 chars `[A-Za-z0-9_-]`) makes a repeated submission return the first job (`Idempotent-Replay: true`) for 15 minutes,
  per person and only for the exact same project, action and request: the same key for anything else is a 422. Without it, a second job while one runs on the project is refused (409).
* There is no demo mode and no stand-in Fabric (removed 2026-11-11): nothing canned can pass for a real result. `ADF2FABRIC_ENV=production` is only reported by `GET /me` now.
* The UI hides buttons the signed-in person's role cannot use. That is a convenience; the API enforces every permission itself.

The CLI commands (`provision-*`, `workloads-*`, `validate`) still rely on the operating-system user and their own approval gates, and are audited.

## Remaining limitations (do not skip these)

* **No external identity provider.** Tokens are issued and stored by this application. There is no OIDC / Entra sign-in, no MFA, no SSO,
  no token expiry (rotate by policy). Integrating Entra ID (validating signed JWTs against the tenant's keys) is the right next step and
  is not implemented.
* **Local mode is single-user.** `disabled` mode has no identity; its only protections are loopback binding and the Host / Origin /
  Content-Type checks.
* **The Streamlit UI has no authentication of its own beyond asking for a token.** Anyone who can reach the UI can try tokens; the UI
  process must not be given `ADF2FABRIC_API_TOKEN` when shared (that token is then everyone's). Put it behind your own access control.
* **TLS is not terminated here.** Tokens cross the network in clear unless you terminate TLS in front (required beyond loopback).
  Client addresses are taken from the socket, not forwarded headers, so behind a proxy all clients look alike to the lockout and limits.
* **Rate limits and lockouts are per process and in memory.** Multiple instances, or a restart, reset them. Idempotency keys are the same. Jobs are saved under `projects/_jobs/` as they start and end, so the Activity page survives a restart and a job that was running when the server stopped shows as interrupted (it does not block the project).
* **The Azure CLI session is shared by everyone the server serves.** Grants limit what each person may target, but all calls run as the
  server's signed-in identity; Azure's audit log shows that identity, not the API user (our audit log does).
* **SSRF is checked at request time.** DNS can change before `git` fetches; use the allow-list where you can.
* **Model-assisted drafts send a pipeline's definition off the machine** (to Anthropic, through the Claude Code CLI) when `ADF2FABRIC_LLM=on` and a draft is generated. Secret-looking values are removed first and `assist-prompt` shows the whole prompt, but a client who must not allow it should leave the feature off (the default). See `docs/assisted-drafts.md`.
* **Project files on disk are not encrypted** and rely on filesystem permissions. Source ADF JSON can contain secrets that its authors
  stored there (validation reports them without printing them).
* **No independent penetration test has been done.** A black-box probe of the running API (authn, authz, tenancy, SSRF, uploads, races, secret
  leakage), a UI probe and a hostile-source run through every stage were done by the developers; the findings are fixed and covered by
  `tests/test_security_probe.py`.
* **Static analysis (bandit, 2026-10-25):** no high or medium finding remains unexplained. The medium B608/B506 hits are reviewed and marked
  `# nosec` with the reason (identifiers go through `_q()`, values are bound parameters, a safe YAML loader); the SHA-1 use is a display
  suffix, not security (`usedforsecurity=False`). Low findings (try/except-pass, subprocess use of `git`) are not triaged one by one.
* **Dependency scan (pip-audit, 2026-10-25):** the development environment had known vulnerabilities in transitive packages the project
  does not pin: aiohttp, anyio, certifi, multidict, pillow (via streamlit) and werkzeug (via Flask). They were **not** upgraded here. Re-run
  `pip-audit` on the exact versions you deploy and upgrade before calling a deployment production-secure.
* **Not covered:** hostile content arriving through Git or a live ARM source is not depth-limited the way a ZIP is.

## Deployment checks (all must pass before calling a deployment production-secure)

1. The full suite passes, and each route's permission has been checked again by hand (its test table was removed on 2026-11-11).
2. `ADF2FABRIC_AUTH_MODE=token`, named users created, no `ADF2FABRIC_API_TOKEN` in the UI's environment; `GET /me` without a token is 401.
3. TLS terminates in front of the API; `ADF2FABRIC_ALLOWED_HOSTS` and `ADF2FABRIC_ALLOWED_ORIGINS` list only your real names.
4. Grants are set per user (no `*` except for administrators); `ADF2FABRIC_ALLOWED_GIT_HOSTS` is set.
5. The projects folder (including `_auth` and `_audit`) has restrictive filesystem permissions and is backed up; the audit log is shipped
   elsewhere; `audit-verify` is scheduled.
6. The server's Azure CLI identity has least-privilege Azure RBAC (read-only for discovery; write only where migration needs it).
7. An independent security review and a penetration test have been completed and their findings closed.
