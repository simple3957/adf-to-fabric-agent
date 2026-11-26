"""Fill the ids a conversion still needs from what is already in Fabric, instead of a person typing them (2026-11-23).

The user's request: "once the tool has created something in the fabric account then read the fabric workspace to get the details ... instead
of the user entering them manually". After Convert (and so after Deploy, which converts again), the workspace's items and the tenant's
connections are read once and every open binding with **exactly one match that can be checked** is filled in ``conversion/resolutions.json``:

* a notebook, Spark job definition or dataflow **the tool created** in this workspace: the id recorded on its workload
  (``artifact.fabric_item_ids[workspace]``), when that id is still in the workspace;
* a notebook, Spark job definition, dataflow or lakehouse that is **not** one of the tool's generated items: the only item of that type
  with exactly that name in the workspace. A generated notebook found under its name is **not** bound here: it is bound only when its
  code equals the generated one and a person accepts it (Deploy step, Check / Bind), as before;
* the Invoke pipeline connection: the only connection of type FabricDataPipelines;
* a Web activity's connection (``web:<host>``): the only WebForPipeline connection whose base URL has that host (live 2026-11-19: only
  that type runs a Web activity);
* a Synapse SQL pool stored procedure's connection (``sqlpool:<pool>``): the only SQL connection whose database is that pool;
* the database a Script activity runs in (``database:<linked service>``): the database part of the SQL connection bound to that linked
  service (Fabric shows a SQL connection's path as ``server;database``).

Never: two candidates are never chosen between, a name is never guessed, a failed read fills nothing, and nothing in Fabric is created or
changed (it only reads). Each filled entry carries ``found`` (how it was found), shown on the Convert step so a person can change it.
"""
from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Any, Callable, Optional
from urllib.parse import urlsplit

from adf2fabric.project.bindings import FABRIC_PIPELINE_CONNECTION, ITEM_KINDS, WORKSPACE_KINDS, _resolution_entries, use_workspace
from adf2fabric.project.locks import lock_for, write_atomic
from adf2fabric.project.store import ProjectStore

WEB_CONNECTION = "WebForPipeline"
SQL_CONNECTION = "SQL"


@dataclass
class Found:
    type: str  # ItemToId | ConfigValue
    key: str
    value: str
    how: str


@dataclass
class Outcome:
    filled: list[Found] = field(default_factory=list)
    left: list[dict[str, str]] = field(default_factory=list)  # {"key", "why"}
    error: str = ""  # why nothing could be read


def _host(url: str) -> str:
    u = url.strip()
    if "://" not in u:
        u = "https://" + u
    try:
        return (urlsplit(u).hostname or "").lower()
    except ValueError:
        return ""


def _sql_parts(path: str) -> tuple[str, str]:
    server, _, database = (path or "").partition(";")
    return server.strip().lower(), database.strip()


def match(open_keys: list[dict[str, Any]], items: dict[str, list[dict]], connections: list[dict], tool_items: dict[str, str],
          generated: set[str], database_needs: dict[str, Optional[str]]) -> Outcome:
    """Pure decision, no I/O.

    ``open_keys``: unbound open items (``key``, ``kind``, ``name``, ``item_type``) from ``bindings.open_items``.
    ``items``: Fabric item type -> the workspace's items of that type (``id``, ``displayName``) as Fabric lists them.
    ``connections``: the tenant's connections as Fabric lists them (``id``, ``displayName``, ``connectionDetails`` {type, path}).
    ``tool_items``: binding key (lower) -> the id the tool recorded when it created that item in this workspace.
    ``generated``: binding keys (lower) of items the tool generates (their code must match before a same-name item is bound).
    ``database_needs``: linked service -> the Fabric connection id bound to it, for each Script activity's ``database:<ls>`` still open."""
    out = Outcome()
    for i in open_keys:
        key, kind, name = i["key"], i["kind"], i["name"]
        k = key.lower()
        if kind == "pipeline":  # a child pipeline: the one with its name in this workspace is the one Deploy updates by that name
            same = [x for x in items.get("DataPipeline") or [] if str(x.get("displayName", "")).lower() == name.lower()]
            if len(same) == 1:
                out.filled.append(Found("ItemToId", key, str(same[0]["id"]).lower(), f"the pipeline '{name}' already in the workspace (Deploy updates it by that name)"))
            else:
                out.left.append({"key": key, "why": f"{len(same)} pipelines named '{name}' in the workspace" if same else
                                 f"'{name}' is not in the workspace yet: Deploy creates it first and fills its id in"})
        elif kind in ITEM_KINDS:
            label, item_type = ITEM_KINDS[kind]
            present = items.get(item_type) or []
            ids = {str(x.get("id", "")).lower() for x in present}
            recorded = tool_items.get(k)
            if recorded and recorded.lower() in ids:
                out.filled.append(Found("ItemToId", key, recorded.lower(), f"created by this tool in this workspace ({label})"))
                continue
            same = [x for x in present if str(x.get("displayName", "")).lower() == name.lower()]
            if k in generated:
                out.left.append({"key": key, "why": (f"a {label} named '{name}' is in the workspace but was not created by this tool: check and bind "
                                                     "it on the Deploy step (its code is compared with the generated one)") if same else
                                 f"the tool generates this {label}: Deploy creates it"})
            elif len(same) == 1:
                out.filled.append(Found("ItemToId", key, str(same[0]["id"]).lower(), f"the only {label} named '{name}' in the workspace"))
            else:
                out.left.append({"key": key, "why": f"{len(same)} {label}s named '{name}' in the workspace" if same else
                                 f"no {label} named '{name}' in the workspace"})
        elif kind == "connection":
            if name == "invoke-pipeline":
                want, what = [c for c in connections if (c.get("connectionDetails") or {}).get("type") == FABRIC_PIPELINE_CONNECTION], \
                             f"{FABRIC_PIPELINE_CONNECTION} connection"
            elif name.startswith("web:"):
                host = _host(name[4:])
                want = [c for c in connections if (c.get("connectionDetails") or {}).get("type") == WEB_CONNECTION
                        and host and _host(str((c.get("connectionDetails") or {}).get("path") or "")) == host]
                what = f"{WEB_CONNECTION} connection to {host or 'that address'}"
            elif name.startswith("sqlpool:"):
                pool = name.split(":", 1)[1].lower()
                want = [c for c in connections if (c.get("connectionDetails") or {}).get("type") == SQL_CONNECTION
                        and _sql_parts(str((c.get("connectionDetails") or {}).get("path") or ""))[1].lower() == pool]
                what = f"SQL connection to the pool '{pool}'"
            else:
                out.left.append({"key": key, "why": "no rule says which connection this is"})
                continue
            if len(want) == 1:
                out.filled.append(Found("ItemToId", key, str(want[0]["id"]).lower(), f"the only {what} in the tenant"))
            else:
                out.left.append({"key": key, "why": f"{len(want)} {what}s in the tenant" if want else f"no {what} in the tenant"})
    by_id = {str(c.get("id", "")).lower(): c for c in connections}
    for ls, conn_id in sorted(database_needs.items()):
        key = f"database:{ls}"
        c = by_id.get((conn_id or "").lower())
        if c is None:
            out.left.append({"key": key, "why": f"linked service '{ls}' has no Fabric connection bound yet (Connect step)" if not conn_id else
                             f"the connection bound to '{ls}' is not visible to this sign-in"})
            continue
        details = c.get("connectionDetails") or {}
        database = _sql_parts(str(details.get("path") or ""))[1] if details.get("type") == SQL_CONNECTION else ""
        from adf2fabric.agent.conversion.context import CONFIG_VALUE

        if database and CONFIG_VALUE.match(database):
            out.filled.append(Found("ConfigValue", key, database, f"the database of the Fabric connection '{c.get('displayName', '')}'"))
        else:
            out.left.append({"key": key, "why": f"the connection bound to '{ls}' does not name a database"})
    return out


def _open(store: ProjectStore, pid: str, workspace: str) -> tuple[list[dict], set[str], dict[str, str], dict[str, Optional[str]]]:
    """What is still open, which keys the tool generates, the ids it recorded for this workspace, and the Script databases to read."""
    from adf2fabric.project import bindings as B

    open_keys = [i for i in B.open_items(store, pid, workspace) if not i["bound"]]
    conv_ = store.load_conversion(pid)
    have_res = {str(e.get("key", "")).lower() for e in _resolution_entries(store, pid) if e.get("type") == "ItemToId"}
    for q in conv_.workspace_items:  # child pipelines: not in open_items (Deploy fills them), but known ids make the parent ready now
        if q.name.lower().startswith("pipeline:") and not q.bound and q.name.lower() not in have_res:
            open_keys.append({"key": q.name, "kind": "pipeline", "name": q.name.split(":", 1)[1], "item_type": "DataPipeline", "bound": False})
    generated: set[str] = set()
    tool_items: dict[str, str] = {}
    if store.has_workload_manifest(pid):
        for w in store.load_workload_manifest(pid).workloads:
            kind = {"fabric_notebook": "notebook", "fabric_spark_job_definition": "sparkjob"}.get(w.artifact.kind)
            kinds = [kind] if kind else []
            if w.kind.value == "adf_wrangling":
                kinds = ["dataflow"]
            for kd in kinds:
                for nm in {w.name, w.artifact.display_name or w.name}:
                    k = f"{kd}:{nm}".lower()
                    generated.add(k)
                    rec = (w.artifact.fabric_item_ids or {}).get(workspace.lower())
                    if rec:
                        tool_items[k] = rec
    conv = store.load_conversion(pid)
    entries = _resolution_entries(store, pid)
    bound_ls = {str(e.get("key", "")).lower(): str(e.get("value", "")) for e in entries if e.get("type") == "LinkedServiceToConnectionId"}
    have = {str(e.get("key", "")).lower() for e in entries if e.get("type") == "ConfigValue"}
    needs: dict[str, Optional[str]] = {}
    for q in conv.workspace_items:
        if q.kind == "configuration" and q.name.lower().startswith("database:") and not q.bound and q.name.lower() not in have:
            ls = q.name.split(":", 1)[1]
            needs[ls] = bound_ls.get(ls.lower())
    return open_keys, generated, tool_items, needs


def _write(store: ProjectStore, pid: str, found: list[Found]) -> None:
    path = store.conversion_dir(pid) / "resolutions.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    with lock_for(path):
        entries = _resolution_entries(store, pid)
        for f in found:
            entries = [e for e in entries if not (e.get("type") == f.type and str(e.get("key", "")).lower() == f.key.lower())]
            entries.append({"type": f.type, "key": f.key, "value": f.value, "found": f.how})
        write_atomic(path, json.dumps(entries, indent=2) + "\n")


def resolve(store: ProjectStore, pid: str, fabric: Any, workspace: str, *, apply: bool = True,
            log: Callable[[str], None] = lambda _m: None) -> Outcome:
    """Read the workspace and the tenant's connections once and fill what has exactly one checkable match. ``fabric`` is a
    ``connections.fabric.FabricService`` (``items``, ``connections``). Writes only the project's resolutions file, only with ``apply``."""
    if not store.has_conversion(pid):
        return Outcome(error="Convert first: the open ids come from the conversion.")
    if not workspace:
        return Outcome(error="No Fabric workspace is chosen.")
    open_keys, generated, tool_items, needs = _open(store, pid, workspace)
    if not open_keys and not needs:
        return Outcome()
    try:
        types = sorted({i["item_type"] for i in open_keys if i["kind"] in ITEM_KINDS or i["kind"] == "pipeline"})
        items = {t: list(fabric.items(workspace, t)) for t in types}
        connections = list(fabric.connections()) if (any(i["kind"] == "connection" for i in open_keys) or needs) else []
    except Exception as exc:  # noqa: BLE001 - a failed read fills nothing
        from adf2fabric.connections.service import reason

        return Outcome(left=[{"key": i["key"], "why": "Fabric could not be read"} for i in open_keys], error=f"Fabric could not be read ({reason(exc)}).")
    out = match(open_keys, items, connections, tool_items, generated, needs)
    if apply and out.filled:
        if any(f.key.split(":", 1)[0].lower() in WORKSPACE_KINDS for f in out.filled):
            use_workspace(store, pid, workspace)
        _write(store, pid, out.filled)
    for f in out.filled:
        log(f"{'filled' if apply else 'would fill'} {f.key}: {f.how}")
    return out
