"""Who may call which API route, checked with real users and real tokens (2026-12-03).

The route-by-role table (`test_api_security.py`) was removed with the stand-in tests on 2026-11-11, so nothing checked the permissions
any more. This file brings that check back without stand-ins: users are made by the real user store, every request goes through the
real app in token mode, and no request reaches Azure or Fabric (a route that would is only checked on its refusing side).

* ROUTES pins every route's permission. A new route, or a changed permission, fails here until the table is updated on purpose.
* Every role gets 403 exactly where ROUTES says it lacks a permission, and never where it does not; no token is a 401.
* Stages have their own permission (STAGE_PERMISSION), and some routes ask for more inside (a real connection apply, a real run).
* Another organisation's project is a 404; a workspace outside a user's grants is refused.
* Every route that changes Fabric, or records a person as accepting code, refuses without `confirm: true`; then nothing in the project
  changes and nothing is audited as started or done. The writes themselves are not run here (only reads were agreed for automated
  tests; see docs/testing.md)."""

from __future__ import annotations

import hashlib
import json

import pytest

pytest.importorskip("fastapi")
from fastapi.testclient import TestClient  # noqa: E402

from adf2fabric.api.app import STAGE_PERMISSION, create_app  # noqa: E402
from adf2fabric.api.container import Container, Settings  # noqa: E402
from adf2fabric.api.security.config import SecuritySettings  # noqa: E402
from adf2fabric.api.security.permissions import ROLES  # noqa: E402
from adf2fabric.api.security.principals import WILDCARD, Grants, UserStore  # noqa: E402
from tests.test_adf_semantic_discovery import _make_project  # noqa: E402
from tests.test_conversion_agent import FILES  # noqa: E402

WS = "00000000-0000-0000-0000-00000000000a"  # placeholders, never a real workspace or capacity
OTHER_WS = "00000000-0000-0000-0000-00000000000b"
CAPACITY = "00000000-0000-0000-0000-00000000000c"

# "METHOD path": the permissions the route needs (comma separated; "" = only a sign-in, or nothing for /health).
ROUTES = {
    "GET /health": "",
    "GET /me": "",
    "GET /auth/{provider}/status": "azure:use",
    "POST /auth/{provider}/login": "credentials:manage",
    "POST /auth/{provider}/logout": "credentials:manage",
    "GET /auth/{provider}/login/{attempt_id}": "credentials:manage",
    "GET /auth/azure_cli/accounts": "azure:use",
    "GET /auth/azure_cli/tenants": "azure:use",
    "GET /session": "projects:view",
    "GET /azure/subscriptions": "azure:use",
    "GET /azure/discover": "discovery:run,azure:use",
    "PUT /session/source": "sources:import",
    "POST /test/source": "sources:import",
    "PUT /uploads/zip": "sources:import",
    "PUT /session/destination": "azure:use",
    "GET /fabric/workspaces": "azure:use",
    "GET /fabric/capacities": "azure:use",
    "POST /fabric/workspaces": "azure:use,migration:execute",
    "POST /test/destination": "azure:use",
    "GET /projects": "projects:view",
    "GET /projects/{pid}": "projects:view",
    "POST /projects": "sources:import",
    "GET /projects/{pid}/conversion": "reports:view",
    "GET /projects/{pid}/handover": "reports:view",
    "GET /projects/{pid}/package": "reports:view",
    "GET /projects/{pid}/linked-services": "projects:view",
    "GET /connectors": "projects:view",
    "GET /projects/{pid}/connections": "reports:view",
    "GET /projects/{pid}/bindings": "reports:view",
    "GET /projects/{pid}/pipeline-connection": "reports:view",
    "PUT /projects/{pid}/pipeline-connection": "plans:generate",
    "PUT /projects/{pid}/bindings": "plans:generate",
    "GET /projects/{pid}/workloads/approvals": "reports:view",
    "GET /projects/{pid}/workloads/approvals/{ref:path}/code": "reports:view",
    "POST /projects/{pid}/workloads/code": "plans:generate",
    "GET /projects/{pid}/workloads/options": "reports:view",
    "POST /projects/{pid}/workloads/options/propose": "plans:generate",
    "POST /projects/{pid}/workloads/options/trial": "migration:execute",
    "POST /projects/{pid}/workloads/options/choose": "provision:approve",
    "POST /projects/{pid}/workloads/approve": "provision:approve",
    "GET /projects/{pid}/workloads/live": "reports:view",
    "GET /projects/{pid}/workloads/notebooks": "reports:view",
    "POST /projects/{pid}/workloads/notebooks/bind": "plans:generate",
    "POST /projects/{pid}/workloads/notebooks/create": "migration:execute",
    "GET /projects/{pid}/output-checks": "reports:view",
    "GET /projects/{pid}/run-results": "reports:view",
    "POST /projects/{pid}/output-checks": "plans:generate",
    "PUT /projects/{pid}/connections/{ls}/choice": "plans:generate",
    "PUT /projects/{pid}/connections/{ls}/secrets": "plans:generate",
    "DELETE /projects/{pid}/connections/secrets": "plans:generate",
    "POST /projects/{pid}/connections/{ls}/test": "plans:generate",
    "POST /projects/{pid}/connections/apply": "plans:generate",
    "POST /projects/{pid}/connections/tenancy": "plans:generate,azure:use",
    "POST /projects/{pid}/connections/workspace-identity": "provision:approve,migration:execute",
    "GET /projects/{pid}/connections/report": "reports:view",
    "POST /projects/{pid}/stages/{stage}": "projects:view",  # plus the stage's own permission (STAGES)
    "GET /jobs": "reports:view",
    "GET /jobs/{job_id}": "reports:view",
    "GET /projects/{pid}/diagnosis": "reports:view",
    "POST /projects/{pid}/diagnosis": "plans:generate",
    "GET /projects/{pid}/inventory": "reports:view",
    "GET /projects/{pid}/waves": "reports:view",
    "GET /projects/{pid}/confidence": "reports:view",
    "GET /projects/{pid}/compatibility": "reports:view",
    "GET /projects/{pid}/validation": "reports:view",
    "GET /projects/{pid}/validation/change-notes": "reports:view",
    "POST /projects/{pid}/validation/change-notes": "provision:approve",
    "GET /projects/{pid}/report": "reports:view",
    "GET /projects/{pid}/journey": "projects:view",
    "PUT /projects/{pid}/journey": "plans:generate",
    "GET /projects/{pid}/assist": "reports:view",
    "GET /projects/{pid}/assist/{name}": "reports:view",
    "GET /projects/{pid}/assist/{name}/prompt": "reports:view",
    "POST /projects/{pid}/assist/generate": "plans:generate",
    "POST /projects/{pid}/assist/{name}/accept": "plans:generate",
    "POST /projects/{pid}/assist/{name}/discard": "plans:generate",
    "POST /projects/{pid}/journey/reset": "plans:generate",
    "GET /projects/{pid}/brief": "reports:view",
    "PUT /projects/{pid}/brief/answers": "plans:generate",
    "POST /projects/{pid}/brief/accept": "plans:generate",
    "POST /projects/{pid}/brief/submit": "plans:generate",
    "POST /projects/{pid}/brief/approve": "provision:approve",
    "POST /projects/{pid}/brief/import": "plans:generate",
    "POST /projects/{pid}/brief/notes": "plans:generate",
    "GET /projects/{pid}/brief/markdown": "reports:view",
    "GET /projects/{pid}/brief/questionnaire": "reports:view",
    "GET /projects/{pid}/provisioning": "reports:view",
    "POST /projects/{pid}/provisioning/plan": "plans:generate,azure:use",
    "POST /projects/{pid}/provisioning/approve": "provision:approve",
    "POST /projects/{pid}/provisioning/apply": "migration:execute",
    "POST /projects/{pid}/provisioning/verify": "plans:generate",
    "GET /admin/users": "users:manage",
    "POST /admin/users": "users:manage",
    "PATCH /admin/users/{uid}": "users:manage",
    "POST /admin/users/{uid}/rotate-token": "users:manage",
    "GET /admin/audit": "users:manage",
}

# Each stage's own permission, checked inside POST /projects/{pid}/stages/{stage}.
STAGES = {"discovery": "discovery:run", "semantic": "discovery:run", "dependencies": "discovery:run", "reconstruct": "discovery:run",
          "workloads": "plans:generate", "convert": "plans:generate", "compute": "plans:generate", "validate": "plans:generate",
          "deploy_dry_run": "plans:generate", "verify": "plans:generate", "deploy_apply": "migration:execute"}

# Routes that would call Azure or Fabric, or start or end an Azure sign-in on this machine, when allowed (an empty body is a valid
# request for some of them): only their refusing side is sent.
EXTERNAL = {"GET /auth/{provider}/status", "POST /auth/{provider}/login", "POST /auth/{provider}/logout", "GET /auth/{provider}/login/{attempt_id}",
            "GET /auth/azure_cli/accounts", "GET /auth/azure_cli/tenants", "GET /azure/subscriptions", "GET /azure/discover",
            "GET /fabric/workspaces", "GET /fabric/capacities", "POST /test/destination", "POST /test/source"}

FILL = {"{pid}": "no-such-project", "{provider}": "azure_cli", "{attempt_id}": "nope", "{ls}": "LS_X", "{name}": "PL_X",
        "{ref:path}": "abcdef123456", "{uid}": "nobody", "{job_id}": "nojob", "{stage}": "convert"}


def _declared(app) -> dict[str, str]:
    """What the app itself declares: the permissions inside each route's need(...) dependency."""
    out: dict[str, str] = {}

    def perms(dep, found):
        for sub in dep.dependencies:
            for cell in getattr(sub.call, "__closure__", None) or ():
                try:
                    v = cell.cell_contents
                except ValueError:
                    continue
                if isinstance(v, tuple) and v and all(type(x).__name__ == "Permission" for x in v):
                    found += [x.value for x in v]
            perms(sub, found)

    for r in app.routes:
        if hasattr(r, "dependant"):
            found: list[str] = []
            perms(r.dependant, found)
            for m in r.methods:
                out[f"{m} {r.path}"] = ",".join(found)
    return out


def _url(path: str) -> str:
    for k, v in FILL.items():
        path = path.replace(k, v)
    return path


def _set(perms: str) -> set[str]:
    return {p for p in perms.split(",") if p}


@pytest.fixture(scope="module")
def env(tmp_path_factory):
    store, pid = _make_project(tmp_path_factory.mktemp("perm"), dict(FILES))
    root = store.projects_root
    users = UserStore(root)
    tokens = {}
    for role in ROLES:  # one user per role, in the organisation that owns the project (it has no access.yaml: the legacy org)
        grants = Grants(subscriptions=[WILDCARD], tenants=[WILDCARD], accounts=[WILDCARD], workspaces=[WILDCARD] if role == "admin" else [WS])
        tokens[role] = users.create(f"u-{role}", "default", [role], grants)[1]
    tokens["outsider"] = users.create("u-outsider", "elsewhere", ["admin"], Grants(workspaces=[WILDCARD]))[1]
    sec = SecuritySettings(root=root, mode="token", rate_per_min=100000, sensitive_per_min=100000)
    app = create_app(Settings(projects_dir=root), live=Container(Settings(projects_dir=root), store=store), security=sec)
    client = TestClient(app, base_url="http://127.0.0.1", raise_server_exceptions=False)
    return client, app, store, pid, tokens


def _call(client, method: str, url: str, token: str | None, body=None):
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    if method != "GET":  # every change is sent as JSON, a DELETE too (the server refuses anything else with 415, as the UI client does)
        return client.request(method, url, headers=headers, json={} if body is None else body)
    return client.request(method, url, headers=headers)


def _audit(store) -> list[dict]:
    p = store.projects_root / "_audit" / "audit.jsonl"
    return [json.loads(x) for x in p.read_text(encoding="utf-8").splitlines() if x.strip()] if p.exists() else []


def _snapshot(store, pid) -> dict[str, str]:
    d = store.project_dir(pid)
    return {str(f.relative_to(d)): hashlib.sha256(f.read_bytes()).hexdigest() for f in sorted(d.rglob("*")) if f.is_file()}


def test_every_route_declares_the_permission_in_the_table(env):
    _, app, *_ = env
    declared = _declared(app)
    assert set(declared) == set(ROUTES), (f"new routes, add them to ROUTES with their permission: {sorted(set(declared) - set(ROUTES))}; "
                                          f"gone: {sorted(set(ROUTES) - set(declared))}")
    changed = {k: (ROUTES[k], v) for k, v in declared.items() if _set(v) != _set(ROUTES[k])}
    assert not changed, f"(table, app): {changed}"
    assert {k for k, v in ROUTES.items() if not v} == {"GET /health", "GET /me"}  # only these need no permission


def test_each_stage_needs_its_own_permission():
    assert {k: v.value for k, v in STAGE_PERMISSION.items()} == STAGES


@pytest.mark.parametrize("role", sorted(ROLES))
def test_each_role_is_refused_exactly_where_it_lacks_a_permission(env, role):
    client, _, store, _, tokens = env
    have = {p.value for p in ROLES[role]}
    wrong = []
    for key, perms in ROUTES.items():
        if key == "GET /health":
            continue
        method, path = key.split(" ", 1)
        allowed = _set(perms) <= have
        if allowed and key in EXTERNAL:
            continue  # would reach Azure or Fabric: only the refusing side is checked
        r = _call(client, method, _url(path), tokens[role])
        if allowed and r.status_code in (401, 403):
            wrong.append((key, r.status_code, "allowed, but refused"))
        elif allowed and r.status_code >= 500:
            wrong.append((key, r.status_code, r.text[:160]))
        elif not allowed and r.status_code != 403:
            wrong.append((key, r.status_code, "should be 403"))
    assert not wrong, wrong
    if role != "admin":  # every refusal is audited with what was missing
        denied = [e for e in _audit(store) if e.get("action") == "authz.denied" and e.get("actor") == f"u-{role}"]
        assert denied and all((e.get("detail") or {}).get("needs") for e in denied)


def test_a_change_not_sent_as_json_is_refused_and_the_ui_sends_json(env, tmp_path):
    client, _, _, pid, tokens = env
    r = client.request("DELETE", f"/projects/{pid}/connections/secrets", headers={"Authorization": f"Bearer {tokens['admin']}"})
    assert r.status_code == 415  # no Content-Type: refused before anything else
    r = _call(client, "DELETE", f"/projects/{pid}/connections/secrets", tokens["admin"])
    assert r.status_code == 200 and "cleared" in r.json(), r.text  # what the UI's clear_secrets sends (2026-12-03: it sent no body, so 415)
    import inspect
    import sys
    from pathlib import Path

    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ui"))
    import api_client

    assert "json={}" in inspect.getsource(api_client.ApiClient.clear_secrets)


def test_without_a_sign_in_every_route_but_health_is_401(env):
    client, *_ = env
    assert client.get("/health").status_code == 200
    wrong = []
    for key in ROUTES:
        if key != "GET /health":
            method, path = key.split(" ", 1)
            r = _call(client, method, _url(path), None)
            if r.status_code != 401:
                wrong.append((key, r.status_code))
    assert not wrong, wrong
    assert _call(client, "GET", "/projects", "a2f_" + "x" * 43).status_code == 401  # a made-up token is not a sign-in


@pytest.mark.parametrize("role", sorted(ROLES))
def test_each_role_may_run_only_the_stages_its_permissions_allow(env, role):
    client, _, _, pid, tokens = env
    have = {p.value for p in ROLES[role]}
    too_long = {"pipelines": ["x" * 201]}  # refused (422) right after the permission check, so an allowed stage starts nothing
    for stage, perm in STAGES.items():
        r = _call(client, "POST", f"/projects/{pid}/stages/{stage}", tokens[role], too_long)
        assert r.status_code == (422 if perm in have else 403), (role, stage, r.status_code, r.text[:200])


def test_a_real_connection_apply_and_a_real_run_need_migration_execute(env):
    client, _, _, pid, tokens = env
    r = _call(client, "POST", f"/projects/{pid}/connections/apply", tokens["analyst"], {"dry_run": False, "confirm": True})
    assert r.status_code == 403, r.text  # an analyst may preview connections, not create them
    r = _call(client, "POST", f"/projects/{pid}/stages/verify", tokens["analyst"],
              {"run": True, "confirm": True, "pipelines": ["PL_Main"], "workspace_id": WS})
    assert r.status_code == 403, r.text  # comparing runs is planning; starting one is execution


def test_another_organisations_project_is_not_found(env):
    client, _, _, pid, tokens = env
    assert _call(client, "GET", f"/projects/{pid}", tokens["viewer"]).status_code == 200
    for method, path, body in (("GET", f"/projects/{pid}", None), ("GET", f"/projects/{pid}/report", None), ("GET", f"/projects/{pid}/brief", None),
                               ("POST", f"/projects/{pid}/stages/convert", {}), ("PUT", f"/projects/{pid}/journey", {"steps": []})):
        r = _call(client, method, path, tokens["outsider"], body)
        assert r.status_code == 404, (path, r.status_code)  # never 403: that would say the project exists
    assert pid not in json.dumps(_call(client, "GET", "/projects", tokens["outsider"]).json())


def test_a_workspace_outside_the_users_grants_is_refused(env):
    client, _, _, pid, tokens = env
    for stage in ("deploy_dry_run", "deploy_apply", "verify"):
        r = _call(client, "POST", f"/projects/{pid}/stages/{stage}", tokens["operator"], {"workspace_id": OTHER_WS})
        assert r.status_code == 403, (stage, r.status_code, r.text[:200])
    r = _call(client, "POST", f"/projects/{pid}/stages/deploy_apply", tokens["operator"], {"workspace_id": WS})
    assert r.status_code == 422 and "Confirm" in r.text, r.text  # its own workspace passes the grant and stops at the confirmation
    r = _call(client, "POST", "/fabric/workspaces", tokens["operator"], {"display_name": "zz_new", "capacity_id": CAPACITY, "confirm": True})
    assert r.status_code == 403, r.text  # a limited workspace grant cannot create workspaces


def _writes(pid: str) -> list[tuple[str, str, dict]]:
    ref = "abcdef123456"
    return [
        ("POST", "/fabric/workspaces", {"display_name": "zz_new", "capacity_id": CAPACITY}),
        ("POST", f"/projects/{pid}/connections/workspace-identity", {"workspace_id": WS}),
        ("POST", f"/projects/{pid}/connections/apply", {"dry_run": False}),
        ("POST", f"/projects/{pid}/stages/deploy_apply", {"workspace_id": WS}),
        ("POST", f"/projects/{pid}/stages/verify", {"workspace_id": WS, "run": True, "pipelines": ["PL_Main"]}),
        ("POST", f"/projects/{pid}/workloads/options/trial", {"ref": ref}),
        ("POST", f"/projects/{pid}/workloads/options/choose", {"ref": ref, "step": "s", "option": "rules"}),
        ("POST", f"/projects/{pid}/workloads/approve", {"refs": [ref]}),
        ("POST", f"/projects/{pid}/validation/change-notes", {"item": "hdi_sales_summary", "reason": "a reason of enough length"}),
        ("POST", f"/projects/{pid}/workloads/code", {"ref": ref, "text": "x"}),
        ("POST", f"/projects/{pid}/provisioning/apply", {"plan_ref": "p", "apply": True}),
    ]


def test_every_route_that_changes_fabric_or_records_acceptance_refuses_without_confirm(env):
    client, _, store, pid, tokens = env
    before, seen = _snapshot(store, pid), len(_audit(store))
    for method, path, body in _writes(pid):
        r = _call(client, method, path, tokens["admin"], {**body, "confirm": False})
        assert 400 <= r.status_code < 500 and r.status_code != 403, (path, r.status_code, r.text[:200])
        if not path.endswith("/provisioning/apply"):  # that one stops earlier here: the project has no plan to apply
            assert r.status_code == 422 and "Confirm it (confirm: true)" in r.json()["error"], (path, r.text[:200])
    assert _snapshot(store, pid) == before  # nothing in the project changed
    later = _audit(store)[seen:]
    assert not [e for e in later if e.get("outcome") in ("requested", "ok")], later  # nothing was audited as started or done
