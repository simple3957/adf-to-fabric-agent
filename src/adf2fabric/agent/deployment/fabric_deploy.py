"""Push converted pipelines into a Fabric workspace through the Fabric REST API.

This is the only stage that writes to Fabric, so it is deliberately separate from conversion
(whose boundary is "never calls Azure or Fabric") and conservative:

* ``plan`` is read-only (it lists the workspace's data pipelines) and is the default.
* ``apply`` creates a pipeline or, when one with the same display name exists, overwrites its
  definition. It never deletes anything.
* A pipeline is refused while its JSON still holds unbound placeholders (``<connection:...>``)
  or failed structural validation, unless the caller explicitly allows unbound ones. A pipeline
  holding a Fail activity the converter put where it could not convert one is always refused: it
  would deploy cleanly and stop every run there.
* Child pipelines are built first. An ``InvokePipeline`` holds ``<item:pipeline:Child>`` and
  ``<workspace-id>`` placeholders; the deploy orders pipelines so every child exists before its
  parent, then substitutes the child's real Fabric item id and the target workspace id. A parent
  whose child is neither selected nor already in the workspace (or whose child failed) is refused.
* The token comes from the signed-in ``az login`` session (azure-identity); it is never logged
  or stored.

Endpoints (Microsoft Fabric REST, DataPipeline + long-running operations):
  GET  /v1/workspaces/{ws}/dataPipelines                       (paged by continuationToken)
  POST /v1/workspaces/{ws}/dataPipelines                       (displayName + definition part)
  POST /v1/workspaces/{ws}/dataPipelines/{id}/updateDefinition
  GET  <Location>  (202 -> poll until status Succeeded|Failed)
"""

from __future__ import annotations

import base64
import json
import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Optional

from adf2fabric import cloud
from adf2fabric.ids import GUID as _GUID

FABRIC_API = cloud.FABRIC_API
FABRIC_SCOPE = cloud.FABRIC_SCOPE
_PLACEHOLDER = re.compile(r"<(connection|gateway|item|workspace-id|database)[:>][^\"]*>")
_CHILD = re.compile(r"<item:pipeline:([^>\"]+)>")
_MAX_POLLS = 60


class DeployError(Exception):
    """A Fabric call failed. The message is user-facing and carries no token."""


@dataclass
class DeployItem:
    name: str  # Fabric display name
    content: dict[str, Any]  # pipeline-content.json
    origin: str = ""  # where it came from (for reports)
    structural_valid: bool = True


@dataclass
class DeployResult:
    name: str
    action: str  # create | update | refused | failed | pending (a dry run: waits for notebooks Deploy creates first)
    item_id: Optional[str] = None
    detail: str = ""
    problems: list[str] = field(default_factory=list)
    children: list[str] = field(default_factory=list)  # child pipelines this one invokes


def unbound_placeholders(content: dict) -> list[str]:
    return sorted({m.group(0) for m in _PLACEHOLDER.finditer(json.dumps(content))})


_SC_CONCAT = re.compile(r"^@concat\('([^'/]+)/'")


def lakehouse_shortcuts(content: dict) -> set[tuple[str, str, str]]:
    """(workspace id, lakehouse id, shortcut name) for every Lakehouse dataset location a repointed pipeline reads or writes.

    ``convert --lakehouse`` puts the shortcut first in ``folderPath``: ``<shortcut>/...`` or ``@concat('<shortcut>/', ...)``."""
    found: set[tuple[str, str, str]] = set()

    def walk(x: Any) -> None:
        if isinstance(x, dict):
            ls = x.get("linkedService") if isinstance(x.get("linkedService"), dict) else None
            props = (ls or {}).get("properties") or {}
            loc = ((x.get("typeProperties") or {}).get("location")) if isinstance(x.get("typeProperties"), dict) else None
            if props.get("type") == "Lakehouse" and isinstance(loc, dict) and loc.get("type") == "LakehouseLocation":
                tp = props.get("typeProperties") or {}
                fp = loc.get("folderPath")
                v = fp.get("value") if isinstance(fp, dict) else fp
                name = None
                if isinstance(v, str):
                    m = _SC_CONCAT.match(v)
                    name = m.group(1) if m else (v.split("/", 1)[0] if v and not v.startswith("@") else None)
                if name:
                    found.add((str(tp.get("workspaceId", "")), str(tp.get("artifactId", "")), name))
            for v in x.values():
                walk(v)
        elif isinstance(x, list):
            for v in x:
                walk(v)

    walk(content)
    return found


def missing_shortcuts(client: "FabricClient", needed: set[tuple[str, str, str]], cache: dict) -> list[str]:
    """Problems for shortcuts that are not in their lakehouse (read-only). A listing that fails is 'not confirmed', never 'absent'."""
    problems: list[str] = []
    for ws, lh, name in sorted(needed):
        if not (_GUID.match(ws) and _GUID.match(lh)):
            continue  # an unbound lakehouse or workspace is already refused as a placeholder
        if (ws, lh) not in cache:
            names: Optional[set[str]] = set()
            url: Optional[str] = f"{FABRIC_API}/workspaces/{ws}/items/{lh}/shortcuts"
            try:
                while url:
                    resp = client._call("GET", url)
                    if resp.status_code != 200:
                        names = None
                        break
                    body = resp.json() or {}
                    names |= {str(s.get("name", "")).lower() for s in body.get("value", [])
                              if str(s.get("path", "")).strip("/").lower() == "files"}
                    tok = body.get("continuationToken")
                    url = f"{FABRIC_API}/workspaces/{ws}/items/{lh}/shortcuts?continuationToken={tok}" if tok else None
            except DeployError:
                names = None
            cache[(ws, lh)] = names
        names = cache[(ws, lh)]
        if names is None:
            problems.append(f"could not confirm that OneLake shortcut Files/{name} exists in lakehouse {lh}; check access and retry")
        elif name.lower() not in names:
            problems.append(f"OneLake shortcut Files/{name} does not exist in lakehouse {lh}; create it first (storage-map / create-shortcut)")
    return problems


TOOL_FAIL_PREFIX = "ADF2FABRIC_"  # errorCode of the Fail activity the converter puts where it could not convert one (context.placeholder_component)


def tool_fail_placeholders(content: dict) -> list[str]:
    """Names of the Fail activities the converter left in place of activities it could not convert, at any depth (inside If, Switch,
    ForEach, Until). A Fail activity authored in ADF keeps its own error code and is not one of them."""
    found: list[str] = []

    def walk(node: Any) -> None:
        if isinstance(node, dict):
            code = (node.get("typeProperties") or {}).get("errorCode") if isinstance(node.get("typeProperties"), dict) else None
            if node.get("type") == "Fail" and isinstance(code, str) and code.startswith(TOOL_FAIL_PREFIX):
                found.append(str(node.get("name") or "?"))
            for v in node.values():
                walk(v)
        elif isinstance(node, list):
            for v in node:
                walk(v)

    walk((content.get("properties") or {}).get("activities"))
    return found


def preflight(item: DeployItem, allow_unbound: bool = False) -> list[str]:
    """Reasons this pipeline must not be pushed (empty = ok). A pipeline the converter could not finish (a Fail placeholder) is refused
    even with ``allow_unbound``: it would deploy cleanly and then stop every run at that activity."""
    problems: list[str] = []
    if not item.structural_valid:
        problems.append("failed structural validation during conversion")
    if not (item.content.get("properties") or {}).get("activities"):
        problems.append("has no activities")
    unfinished = tool_fail_placeholders(item.content)
    if unfinished:
        problems.append(f"{len(unfinished)} activit{'y' if len(unfinished) == 1 else 'ies'} could not be converted and would stop every run "
                        f"({', '.join(unfinished[:5])}{' ...' if len(unfinished) > 5 else ''}): see the conversion report")
    tokens = unbound_placeholders(item.content)
    if tokens and not allow_unbound:
        problems.append("unbound placeholders still in the JSON: " + ", ".join(tokens))
    return problems


def child_refs(content: dict) -> list[str]:
    """Names of the pipelines this one invokes (from its ``<item:pipeline:...>`` placeholders), in order."""
    seen: list[str] = []
    for m in _CHILD.finditer(json.dumps(content)):
        if m.group(1) not in seen:
            seen.append(m.group(1))
    return seen


def resolve_tokens(content: dict, workspace: str, ids: dict[str, str]) -> dict:
    """A copy with ``<workspace-id>`` and ``<item:pipeline:X>`` replaced where the id is known.

    Placeholders for anything else (connections, other items) are left untouched so that
    ``preflight`` still refuses them.
    """
    def sub(node: Any) -> Any:
        if isinstance(node, str):
            node = node.replace("<workspace-id>", workspace)
            return _CHILD.sub(lambda m: ids.get(m.group(1).lower(), m.group(0)), node)
        if isinstance(node, list):
            return [sub(x) for x in node]
        if isinstance(node, dict):
            return {k: sub(v) for k, v in node.items()}
        return node

    return sub(content)


def order_children_first(items: list[DeployItem]) -> tuple[list[DeployItem], dict[str, str]]:
    """Dependency order (children before parents, otherwise input order) + {name: reason} for cycles."""
    by_name = {i.name.lower(): i for i in items}
    deps = {i.name.lower(): [c.lower() for c in child_refs(i.content) if c.lower() in by_name] for i in items}
    done: list[DeployItem] = []
    placed: set[str] = set()
    remaining = [i.name.lower() for i in items]
    while remaining:
        ready = [n for n in remaining if all(d in placed or d == n for d in deps[n])]
        ready = [n for n in ready if n not in deps[n]]  # a pipeline that invokes itself is a cycle
        if not ready:
            left = set(remaining)

            def reach(start: str) -> set[str]:
                seen: set[str] = set()
                todo = [d for d in deps[start] if d in left]
                while todo:
                    x = todo.pop()
                    if x not in seen:
                        seen.add(x)
                        todo += [d for d in deps[x] if d in left]
                return seen

            return done, {by_name[n].name: ("part of a pipeline-invocation cycle" if n in reach(n)
                                            else "invokes a pipeline that is part of a cycle") for n in remaining}
        for n in ready:
            done.append(by_name[n])
            placed.add(n)
            remaining.remove(n)
    return done, {}


def _definition(content: dict) -> dict:
    raw = json.dumps(content, ensure_ascii=False).encode("utf-8")
    return {"parts": [{"path": "pipeline-content.json",
                       "payload": base64.b64encode(raw).decode("ascii"), "payloadType": "InlineBase64"}]}


def _error_text(resp: Any) -> str:
    try:
        body = resp.json()
        return f"{body.get('errorCode', 'error')}: {body.get('message', '')}".strip()
    except Exception:  # noqa: BLE001
        return (getattr(resp, "text", "") or "")[:200]


def _operation_url(headers: Any) -> str:
    """The long-running-operation address on the Fabric API host, or "" when there is none.

    Fabric sometimes answers with a ``Location`` on a regional host (seen live on 2026-10-16: a notebook update returned
    ``wabi-...-redirect.analysis.windows.net``). The bearer token only ever goes to the Fabric API host, so a foreign host
    is never followed: the operation id (``x-ms-operation-id``, or the last part of ``Location``) is used with the
    documented ``/v1/operations/{id}`` address instead.
    """
    location = headers.get("Location") or ""
    if location.startswith(FABRIC_API + "/"):
        return location
    op_id = headers.get("x-ms-operation-id") or (
        location.split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1] if "/operations/" in location else "")
    return f"{FABRIC_API}/operations/{op_id}" if _GUID.match(op_id or "") else ""


class FabricClient:
    def __init__(self, token: str, session: Any = None, sleep: Callable[[float], None] = time.sleep):
        if session is None:
            try:
                import requests
            except ImportError as exc:
                raise DeployError("The 'requests' package is not installed. Install the 'connectivity' extra.") from exc
            session = requests.Session()
        self._s, self._sleep = session, sleep
        self._h = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}

    def _call(self, method: str, url: str, body: Optional[dict] = None) -> Any:
        if not url.startswith(FABRIC_API + "/"):  # the bearer token only ever goes to Fabric
            raise DeployError("Refusing to send credentials to a non-Fabric URL.")
        for _ in range(6):
            resp = self._s.request(method, url, headers=self._h, json=body, timeout=60)
            if resp.status_code == 429:
                self._sleep(float(resp.headers.get("Retry-After", 5)))
                continue
            return resp
        raise DeployError("Fabric kept rate-limiting the request (HTTP 429).")

    def list_pipelines(self, workspace: str) -> dict[str, str]:
        found: dict[str, str] = {}
        url = f"{FABRIC_API}/workspaces/{workspace}/dataPipelines"
        token: Optional[str] = None
        while True:
            resp = self._call("GET", url + (f"?continuationToken={token}" if token else ""))
            if resp.status_code != 200:
                raise DeployError(f"Listing data pipelines failed (HTTP {resp.status_code}): {_error_text(resp)}")
            data = resp.json()
            for it in data.get("value", []):
                found[it["displayName"].lower()] = it["id"]
            token = data.get("continuationToken")
            if not token:
                return found

    def _finish(self, resp: Any, what: str) -> Optional[dict]:
        """200/201 -> body; 202 -> poll the operation until it finishes."""
        if resp.status_code in (200, 201):
            return resp.json() if resp.content else {}
        if resp.status_code != 202:
            raise DeployError(f"{what} failed (HTTP {resp.status_code}): {_error_text(resp)}")
        op = _operation_url(resp.headers)
        if not op:
            raise DeployError(f"{what} was accepted but Fabric returned no usable operation address; check the workspace.")
        wait = float(resp.headers.get("Retry-After", 5))
        for _ in range(_MAX_POLLS):
            self._sleep(wait)
            state = self._call("GET", op)
            body = state.json() if state.content else {}
            status = str(body.get("status", "")).lower()
            if state.status_code in (200, 201) and status == "succeeded":
                return {"operation": op}
            if status == "failed":
                err = body.get("error") or {}
                raise DeployError(f"{what} failed: {err.get('errorCode', '')} {err.get('message', '')}".strip())
            wait = float(state.headers.get("Retry-After", wait))
        raise DeployError(f"{what} did not finish in time; check the workspace before retrying.")

    def create(self, workspace: str, name: str, content: dict) -> None:
        resp = self._call("POST", f"{FABRIC_API}/workspaces/{workspace}/dataPipelines",
                          {"displayName": name, "definition": _definition(content)})
        self._finish(resp, f"Creating '{name}'")

    def update(self, workspace: str, item_id: str, name: str, content: dict) -> None:
        resp = self._call("POST", f"{FABRIC_API}/workspaces/{workspace}/dataPipelines/{item_id}/updateDefinition",
                          {"definition": _definition(content)})
        self._finish(resp, f"Updating '{name}'")

    # -- other items (Variable Library): List Items / Create Item / Get Item Definition --------------------------------------------
    def list_items(self, workspace: str, item_type: str) -> dict[str, str]:
        found: dict[str, str] = {}
        url = f"{FABRIC_API}/workspaces/{workspace}/items?type={item_type}"
        token: Optional[str] = None
        while True:
            resp = self._call("GET", url + (f"&continuationToken={token}" if token else ""))
            if resp.status_code != 200:
                raise DeployError(f"Listing {item_type} items failed (HTTP {resp.status_code}): {_error_text(resp)}")
            data = resp.json()
            for it in data.get("value", []):
                found[it["displayName"].lower()] = it["id"]
            token = data.get("continuationToken")
            if not token:
                return found

    def create_item(self, workspace: str, name: str, item_type: str, parts: dict[str, str]) -> None:
        body = {"displayName": name, "type": item_type, "definition": {"parts": [
            {"path": k, "payload": base64.b64encode(v.encode("utf-8")).decode("ascii"), "payloadType": "InlineBase64"} for k, v in parts.items()]}}
        self._finish(self._call("POST", f"{FABRIC_API}/workspaces/{workspace}/items", body), f"Creating '{name}'")

    def get_definition(self, workspace: str, item_id: str, what: str) -> dict[str, str]:
        """path -> text of an item's definition parts."""
        resp = self._call("POST", f"{FABRIC_API}/workspaces/{workspace}/items/{item_id}/getDefinition")
        body = self._finish(resp, f"Reading {what}") or {}
        if "operation" in body:
            res = self._call("GET", body["operation"] + "/result")
            if res.status_code != 200:
                raise DeployError(f"Reading {what} failed (HTTP {res.status_code}): {_error_text(res)}")
            body = res.json()
        return {pt["path"]: base64.b64decode(pt.get("payload") or "").decode("utf-8", "replace")
                for pt in (body.get("definition") or {}).get("parts", [])}


@dataclass
class LibraryResult:
    name: str
    action: str  # create | use | refused | failed
    item_id: Optional[str] = None
    detail: str = ""


def library_needs(items: list[DeployItem]) -> dict[str, dict[str, str]]:
    """library name (lower) -> {variable name (lower): pipeline type} read by the given pipelines."""
    out: dict[str, dict[str, str]] = {}
    for i in items:
        for ref in ((i.content or {}).get("properties") or {}).get("libraryVariables", {}).values():
            if isinstance(ref, dict) and ref.get("libraryName") and ref.get("variableName"):
                out.setdefault(str(ref["libraryName"]).lower(), {})[str(ref["variableName"]).lower()] = str(ref.get("type", ""))
    return out


_READ_AS = {"String": "String", "Integer": "Int", "Boolean": "Bool"}  # library variable type -> the type a pipeline reads


def deploy_libraries(client: FabricClient, workspace: str, items: list[DeployItem], libraries: dict[str, dict[str, str]],
                     *, apply: bool) -> tuple[list[LibraryResult], dict[str, str]]:
    """Create each Variable Library the pipelines read, before them.

    An existing library of that name is read and used when it has every variable the pipelines read, with the same type; its values
    are the workspace's own and are never changed. Otherwise the pipelines that read it are refused. Returns the results and, per
    library name (lower), why its pipelines cannot be pushed."""
    needs = library_needs(items)
    if not needs:
        return [], {}
    by_low = {k.lower(): (k, v) for k, v in libraries.items()}
    existing = client.list_items(workspace, "VariableLibrary")
    results: list[LibraryResult] = []
    broken: dict[str, str] = {}
    for low, wanted in sorted(needs.items()):
        name, parts = by_low.get(low, (low, None))
        item_id = existing.get(low)
        if item_id:
            try:
                have = json.loads(client.get_definition(workspace, item_id, f"Variable Library '{name}'").get("variables.json") or "{}")
            except (DeployError, ValueError) as exc:
                broken[low] = f"Variable Library '{name}' exists but could not be read: {exc}"
                results.append(LibraryResult(name, "refused", item_id, broken[low]))
                continue
            types = {str(v.get("name", "")).lower(): _READ_AS.get(str(v.get("type"))) for v in have.get("variables", []) if isinstance(v, dict)}
            bad = [f"{v} ({'missing' if v not in types else 'type ' + str(types[v]) + ' instead of ' + t})"
                   for v, t in sorted(wanted.items()) if types.get(v) != t]
            if bad:
                broken[low] = (f"Variable Library '{name}' already exists in the workspace without what the pipelines read: {', '.join(bad)}; "
                               "it is never modified - add the variables there, or remove it so Deploy creates it")
                results.append(LibraryResult(name, "refused", item_id, broken[low]))
            else:
                results.append(LibraryResult(name, "use", item_id, "already in the workspace with every variable the pipelines read; "
                                             "its values are the workspace's own and were not changed"))
            continue
        if parts is None:
            broken[low] = f"Variable Library '{name}' is neither in the workspace nor in the conversion output; run convert again"
            results.append(LibraryResult(name, "refused", None, broken[low]))
            continue
        if not apply:
            results.append(LibraryResult(name, "create", None, "dry run: nothing was changed"))
            continue
        try:
            client.create_item(workspace, name, "VariableLibrary", parts)
            item_id = client.list_items(workspace, "VariableLibrary").get(low)
            if not item_id:
                raise DeployError(f"'{name}' was created but Fabric did not list it")
            results.append(LibraryResult(name, "create", item_id, "done"))
        except DeployError as exc:
            broken[low] = f"Variable Library '{name}' could not be created: {exc}"
            results.append(LibraryResult(name, "failed", None, broken[low]))
    return results, broken


@dataclass
class CopyJobResult:
    name: str
    action: str  # create | exists | refused | failed
    item_id: Optional[str] = None
    detail: str = ""
    schedule: str = ""  # what happened to its schedule


def deploy_copy_jobs(client: FabricClient, workspace: str, jobs: list[tuple[str, dict, Optional[dict]]], *,
                     apply: bool) -> list[CopyJobResult]:
    """Create each Copy job (ADF CDC resource -> Copy job in CDC mode, agent/conversion/cdc.py) that is not in the workspace yet, and
    its schedule (always disabled: a person enables it at cutover, after stopping the ADF CDC resource).

    A Copy job that already exists is never modified (its CDC position would be reset); only a missing schedule is added to it. One
    with an unbound placeholder is refused: a Copy job needs its real connections and database."""
    from adf2fabric.agent.conversion.cdc import JOB_TYPE

    if not jobs:
        return []
    existing = client.list_items(workspace, "CopyJob")
    out: list[CopyJobResult] = []
    for name, content, schedule in jobs:
        item_id = existing.get(name.lower())
        if item_id:
            r = CopyJobResult(name, "exists", item_id, "already in the workspace; not modified")
        else:
            open_ = unbound_placeholders(content)
            if open_:
                out.append(CopyJobResult(name, "refused", None, f"unbound: {', '.join(open_)} - bind them in the resolutions file and "
                                                                 "convert again"))
                continue
            if not apply:
                out.append(CopyJobResult(name, "create", None, "dry run: nothing was changed",
                                         "dry run: would create it disabled" if schedule else ""))
                continue
            try:
                client.create_item(workspace, name, "CopyJob", {"copyjob-content.json": json.dumps(content, indent=2)})
                item_id = client.list_items(workspace, "CopyJob").get(name.lower())
                if not item_id:
                    raise DeployError(f"'{name}' was created but Fabric did not list it")
            except DeployError as exc:
                out.append(CopyJobResult(name, "failed", None, str(exc)))
                continue
            r = CopyJobResult(name, "create", item_id, "done; it does not run until it is run or its schedule is enabled")
        if schedule:
            try:
                have = list_schedules(client, workspace, item_id, JOB_TYPE)
                same = next((e for e in have if _same_schedule(e.get("configuration") or {}, schedule["configuration"])), None)
                if same:
                    r.schedule = "an identical schedule already exists; left unchanged"
                elif have:
                    r.schedule = f"not added: the Copy job already has {len(have)} other schedule(s); check them in the portal"
                elif not apply:
                    r.schedule = "dry run: would create it disabled"
                else:
                    create_schedule(client, workspace, item_id, {"enabled": False, "configuration": schedule["configuration"]}, JOB_TYPE)
                    r.schedule = f"created disabled: every {schedule['configuration'].get('interval')} minute(s)"
            except DeployError as exc:
                r.action, r.schedule = "failed", f"schedule: {exc}"
        out.append(r)
    return out


OVERWRITE_PROBLEM = "already in the workspace and not deployed by this project"


def overwrite_problem(name: str, existing_id: Optional[str], owned: Optional[set[str]]) -> Optional[str]:
    """Why deploying ``name`` must stop, when it would overwrite a pipeline this project did not deploy; else None.

    ``owned`` holds the (lower-case) names this project deployed to the workspace before (the deploy record); None means overwriting
    is allowed (the brief says "update" outside production, or a person confirmed it). A pipeline made by hand in Fabric, or by another
    project, with the same name would otherwise be replaced without anyone seeing it (2026-11-27)."""
    if owned is None or not existing_id or name.lower() in owned:
        return None
    return (f"'{name}' is {OVERWRITE_PROBLEM}: deploying would replace its definition. Check it in Fabric, then confirm overwriting "
            "(UI: 'Overwrite pipelines this project did not deploy'; CLI: --overwrite-existing)")


def deploy(client: FabricClient, workspace: str, items: list[DeployItem], *, apply: bool,
           allow_unbound: bool = False, libraries: Optional[dict[str, dict[str, str]]] = None,
           library_results: Optional[list[LibraryResult]] = None, owned: Optional[set[str]] = None) -> list[DeployResult]:
    """Plan (apply=False) or perform (apply=True) the deployment, children first.

    Per-item failures do not stop the rest, but a pipeline whose child failed or is unavailable is refused. The Variable Libraries
    the pipelines read (``libraries``: name -> definition parts, from the conversion) are handled first, and their outcomes are
    appended to ``library_results``. With ``owned`` (names this project deployed here before), a pipeline that exists in the workspace
    but is not among them is refused instead of overwritten (``overwrite_problem``).
    """
    if not _GUID.match(workspace or ""):
        raise DeployError("The workspace id must be a GUID (Fabric workspace settings > About).")
    lib_results, lib_broken = deploy_libraries(client, workspace, items, libraries or {}, apply=apply)
    if library_results is not None:
        library_results.extend(lib_results)
    existing = client.list_pipelines(workspace)  # name(lower) -> id
    ids = dict(existing)
    ordered, cyclic = order_children_first(items)
    selected = {i.name.lower() for i in items}
    unavailable: set[str] = {n.lower() for n in cyclic}  # children that will not exist after this run
    results: list[DeployResult] = [
        DeployResult(n, "refused", problems=[r], detail="not pushed: " + r) for n, r in cyclic.items()]
    planned: set[str] = set()  # dry run: children that would be created by this run
    shortcut_cache: dict = {}
    for item in ordered:
        children = child_refs(item.content)
        problems: list[str] = []
        for c in children:
            low = c.lower()
            if low in unavailable:
                problems.append(f"child pipeline '{c}' was not deployed")
            elif low not in ids and low not in planned:
                problems.append(f"child pipeline '{c}' is neither selected for deployment nor present in the workspace"
                                + ("" if low not in selected else " (it was refused)"))
        # A child planned but not yet created has no id in a dry run; any GUID stands in for the preflight.
        stand_in = {c.lower(): ids.get(c.lower(), "00000000-0000-0000-0000-000000000000") for c in children}
        resolved = DeployItem(item.name, resolve_tokens(item.content, workspace, stand_in), item.origin,
                               item.structural_valid)
        problems += preflight(resolved, allow_unbound)
        problems += [lib_broken[low] for low in sorted(library_needs([item])) if low in lib_broken]
        problems += missing_shortcuts(client, lakehouse_shortcuts(resolved.content), shortcut_cache)
        item_id = existing.get(item.name.lower())
        foreign = overwrite_problem(item.name, item_id, owned)
        if foreign:
            problems.append(foreign)
        if problems:
            unavailable.add(item.name.lower())
            results.append(DeployResult(item.name, "refused", problems=problems, children=children,
                                        detail="not pushed: " + "; ".join(problems)))
            continue
        action = "update" if item_id else "create"
        if not apply:
            planned.add(item.name.lower())
            results.append(DeployResult(item.name, action, item_id, "dry run: nothing was changed", children=children))
            continue
        try:
            if item_id:
                client.update(workspace, item_id, item.name, resolved.content)
            else:
                client.create(workspace, item.name, resolved.content)
                item_id = client.list_pipelines(workspace).get(item.name.lower())
                if not item_id:
                    raise DeployError(f"'{item.name}' was created but Fabric did not list it; "
                                      "its parents cannot be linked to it.")
            ids[item.name.lower()] = item_id
            results.append(DeployResult(item.name, action, item_id, "done", children=children))
        except DeployError as exc:
            unavailable.add(item.name.lower())
            results.append(DeployResult(item.name, "failed", item_id, str(exc), children=children))
    return results


# --- schedules (generated from ADF triggers) ----------------------------------------------------------------
# GET/POST /v1/workspaces/{ws}/items/{id}/jobs/Pipeline/schedules  ("List Item Schedules" / "Create Item Schedule";
# verified 2026-10-13). An item may hold at most 20 schedules. Schedules are created DISABLED unless the caller opts in,
# nothing is ever deleted or modified, and a schedule identical to an existing one (ignoring `enabled`) is skipped so a
# re-run never duplicates it.

SCHEDULE_JOB_TYPE = "Pipeline"
MAX_SCHEDULES_PER_ITEM = 20


@dataclass
class ScheduleItem:
    pipeline: str  # Fabric display name of the pipeline
    trigger: str  # the ADF trigger it came from
    body: dict[str, Any]  # {"enabled": bool, "configuration": {...}} as generated


@dataclass
class ScheduleResult:
    pipeline: str
    trigger: str
    action: str  # create | exists | skipped | failed
    schedule_id: Optional[str] = None
    detail: str = ""


class UnreadableSchedules(DeployError):
    """The item has a schedule the public API cannot return. Seen live on 2026-11-18: once a pipeline has an interval-based schedule
    (preview, made in the portal), List Item Schedules answers 400 InvalidConfiguration for the whole item."""


def list_schedules(client: FabricClient, workspace: str, item_id: str, job_type: str = SCHEDULE_JOB_TYPE) -> list[dict]:
    url = f"{FABRIC_API}/workspaces/{workspace}/items/{item_id}/jobs/{job_type}/schedules"
    found: list[dict] = []
    token: Optional[str] = None
    while True:
        resp = client._call("GET", url + (f"?continuationToken={token}" if token else ""))
        if resp.status_code == 400 and "InvalidConfiguration" in (resp.text or ""):
            raise UnreadableSchedules("the pipeline has a schedule Fabric's API cannot read (an interval-based schedule, preview, made in the "
                                      "portal), so existing schedules cannot be checked for a duplicate")
        if resp.status_code != 200:
            raise DeployError(f"Listing schedules failed (HTTP {resp.status_code}): {_error_text(resp)}")
        data = resp.json()
        found += data.get("value", [])
        token = data.get("continuationToken")
        if not token:
            return found


def create_schedule(client: FabricClient, workspace: str, item_id: str, body: dict,
                    job_type: str = SCHEDULE_JOB_TYPE) -> Optional[str]:
    url = f"{FABRIC_API}/workspaces/{workspace}/items/{item_id}/jobs/{job_type}/schedules"
    resp = client._call("POST", url, body)
    if resp.status_code != 201:
        raise DeployError(f"Creating the schedule failed (HTTP {resp.status_code}): {_error_text(resp)}")
    return (resp.json() or {}).get("id") if resp.content else None


def deploy_schedules(client: FabricClient, workspace: str, items: list[ScheduleItem], pipeline_ids: dict[str, str],
                     *, apply: bool, enable: bool = False) -> list[ScheduleResult]:
    """Plan or create the schedules. ``pipeline_ids`` maps a pipeline's display name to its Fabric item id; a pipeline
    without an id (not deployed yet, or a dry run of a new pipeline) is planned but not checked against Fabric."""
    results: list[ScheduleResult] = []
    cache: dict[str, list[dict]] = {}  # per item: what Fabric listed, plus what this run created
    for it in items:
        item_id = pipeline_ids.get(it.pipeline)
        body = {"enabled": bool(it.body.get("enabled")) and enable, "configuration": it.body["configuration"]}
        if not item_id:
            results.append(ScheduleResult(it.pipeline, it.trigger, "skipped" if apply else "create",
                                          detail="the pipeline does not exist in the workspace yet" if apply
                                          else "dry run: the pipeline is not deployed yet, so it is not checked"))
            continue
        try:
            existing = cache.setdefault(item_id, list_schedules(client, workspace, item_id))
            same = next((e for e in existing if _same_schedule(e.get("configuration") or {}, it.body["configuration"])), None)
            if same:
                results.append(ScheduleResult(it.pipeline, it.trigger, "exists", same.get("id"),
                                              "an identical schedule already exists; left unchanged"))
                continue
            if len(existing) >= MAX_SCHEDULES_PER_ITEM:
                results.append(ScheduleResult(it.pipeline, it.trigger, "failed", detail=(
                    f"the pipeline already has {MAX_SCHEDULES_PER_ITEM} schedules (the Fabric limit)")))
                continue
            state = "enabled" if body["enabled"] else "disabled"
            if not apply:
                results.append(ScheduleResult(it.pipeline, it.trigger, "create", detail=f"dry run: would create it {state}"))
                continue
            sid = create_schedule(client, workspace, item_id, body)
            existing.append({"id": sid, "configuration": it.body["configuration"]})  # a second identical trigger in this run sees it
            results.append(ScheduleResult(it.pipeline, it.trigger, "create", sid, f"created {state}"))
        except UnreadableSchedules as exc:  # never risk a duplicate: not added
            results.append(ScheduleResult(it.pipeline, it.trigger, "skipped", detail=f"not added: {exc}; add it in the portal"))
        except DeployError as exc:
            results.append(ScheduleResult(it.pipeline, it.trigger, "failed", detail=str(exc)))
    return results


_FRACTION = re.compile(r"\.\d+(?=Z?$)")


def _schedule_value(v: Any) -> Any:
    """A configuration value as Fabric may echo it back: ISO times without a trailing Z or fractional seconds, names
    without case."""
    if isinstance(v, list):
        return [_schedule_value(x) for x in v]
    if isinstance(v, str):
        return _FRACTION.sub("", v).removesuffix("Z").lower()
    return v


def _same_schedule(existing: dict, ours: dict) -> bool:
    """Every field we set has the same value in the existing schedule; fields Fabric adds on its own do not count."""
    return all(_schedule_value(existing.get(k)) == _schedule_value(v) for k, v in ours.items())


def list_pipelines_by_name(client: FabricClient, workspace: str) -> dict[str, str]:
    """Display name (as Fabric stores it) -> item id, for every data pipeline in the workspace."""
    found: dict[str, str] = {}
    url = f"{FABRIC_API}/workspaces/{workspace}/dataPipelines"
    token: Optional[str] = None
    while True:
        resp = client._call("GET", url + (f"?continuationToken={token}" if token else ""))
        if resp.status_code != 200:
            raise DeployError(f"Listing data pipelines failed (HTTP {resp.status_code}): {_error_text(resp)}")
        data = resp.json()
        for it in data.get("value", []):
            found[it["displayName"]] = it["id"]
        token = data.get("continuationToken")
        if not token:
            return found
