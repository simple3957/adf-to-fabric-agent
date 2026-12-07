"""What is actually in a Fabric workspace for the generated notebooks, Spark job definitions and Environments (2026-12-07).

The Deploy step used to say "bound / not bound" from the project's own records. This asks Fabric itself, read-only and by itself (the
page does not wait for a click): which items exist in the workspace, which item each DEPLOYED pipeline's activity really points at, whether
the deployed code equals what the tool generated for that workspace, whether the parameters a pipeline passes are the ones the notebook
declares, and the pipeline's latest run. Nothing here writes to Fabric or starts a run.

``read`` gathers the facts (it needs a Fabric gateway); ``judge`` decides from them and is pure, so it is tested with real data. Every
statement is something that was read; an item that could not be read says so and is never reported as done.
"""

from __future__ import annotations

import ast
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from adf2fabric.agent.provisioning.transport import FabricGateway, ProvisionError
from adf2fabric.agent.validation import changes, remote, views
from adf2fabric.project.store import ProjectStore
from adf2fabric.project.workloads import approved_for

PARAMETERS_TAG = "parameters"
_POINTER = {"fabric_notebook": "notebookId", "fabric_spark_job_definition": "sparkJobDefinitionId"}
_TYPE = {"fabric_notebook": "notebook", "fabric_spark_job_definition": "sparkjobdefinition"}
_LABEL = {"fabric_notebook": "notebook", "fabric_spark_job_definition": "spark job"}
_GUID_LEN = 36


# ---- pure: parameters -----------------------------------------------------------------------------------------------------------------


def declared_parameters(nb: dict) -> Optional[list[str]]:
    """The names a notebook declares in its cell tagged ``parameters`` (its top-level assignments), or None when it has no such cell."""
    for c in nb.get("cells", []):
        tags = (c.get("metadata") or {}).get("tags") or []
        if c.get("cell_type") == "code" and PARAMETERS_TAG in tags:
            src = c.get("source", "")
            text = "".join(src) if isinstance(src, list) else str(src)
            try:
                tree = ast.parse(text)
            except SyntaxError:
                return []
            names: list[str] = []
            for node in tree.body:
                targets = node.targets if isinstance(node, ast.Assign) else [node.target] if isinstance(node, (ast.AnnAssign, ast.AugAssign)) else []
                names += [t.id for t in targets if isinstance(t, ast.Name)]
            return names
    return None


def passed_parameters(type_properties: dict) -> list[str]:
    p = type_properties.get("parameters")
    return sorted(p) if isinstance(p, dict) else []


def parameter_findings(passed: list[str], declared: Optional[list[str]]) -> list[str]:
    """Problems between what the pipeline passes and what the notebook declares. Fabric ignores a parameter the notebook does not declare,
    so a misnamed one silently leaves the notebook on its default."""
    if declared is None:
        return ["the deployed notebook has no cell tagged 'parameters', so nothing the pipeline passes can reach it"] if passed else []
    return [f"the pipeline passes '{p}' but the notebook declares no parameter of that name (Fabric ignores it)" for p in passed if p not in declared]


# ---- pure: is the activity bound to the item -------------------------------------------------------------------------------------------


def _is_guid(v: Any) -> bool:
    return isinstance(v, str) and len(v) == _GUID_LEN and v.count("-") == 4


def bound_state(users: list[str], pipelines: dict[str, Optional[dict]], pointer_key: str, item_id: Optional[str],
                id_names: dict[str, str]) -> tuple[bool, list[str], list[dict]]:
    """(bound, reasons, activities). ``users``: "<pipeline>/<activity>" as the generated item lists them; ``pipelines``: Fabric pipeline name
    -> its deployed definition (None: not in the workspace). Bound only when EVERY user activity, as deployed, points at ``item_id``."""
    reasons: list[str] = []
    found: list[dict] = []
    for u in users:
        pipe, _, act = u.partition("/")
        content = pipelines.get(pipe)
        if content is None:
            reasons.append(f"pipeline '{pipe}' is not deployed in this workspace")
            continue
        a = next((x for x in views.pipeline_activities(content) if x.name.lower() == act.lower()), None)
        if a is None:
            reasons.append(f"the deployed '{pipe}' has no activity '{act}'")
            continue
        found.append({"pipeline": pipe, "activity": a.name, "properties": a.type_properties})
        ptr = a.type_properties.get(pointer_key)
        if item_id and isinstance(ptr, str) and ptr.lower() == item_id.lower():
            continue
        if not _is_guid(ptr):
            reasons.append(f"'{pipe}/{act}' is not bound to an item yet (it still holds a placeholder)")
        else:
            reasons.append(f"'{pipe}/{act}' runs another item in this workspace" + (f", '{id_names[ptr.lower()]}'" if ptr.lower() in id_names else "")
                           if item_id else f"'{pipe}/{act}' runs an item that is not this one")
    return (not reasons and bool(users)), reasons, found


def next_action(row: dict) -> str:
    if not row["approved"]["ok"]:
        return "Approve it for this workspace (the list above), then Deploy"
    if not row["in_fabric"]:
        return "Deploy creates it in this workspace"
    v = row["validated"]["state"]
    if v == "changed":
        return "Deploy again to restore it, or record why it was changed (Validate step)"
    if v == "unreadable":
        return "Check your access to the item, then read again"
    if row["kind"] != "environment" and not row["bound"]["ok"]:
        reasons = " ".join(row["bound"]["reasons"])
        return "Deploy the pipeline" if "not deployed" in reasons else "Convert again, then Deploy"
    if row["parameters"]["problems"]:
        return "Fix the parameter names (Convert again after changing the notebook's parameter cell)"
    if row["kind"] == "environment" and row["validated"]["state"] != "published":
        return "Publish it (Deploy does, about 5 minutes)"
    return "Done: run its pipeline on the Report step" if not row["last_run"] else "Done"


# ---- reading Fabric ---------------------------------------------------------------------------------------------------------------------


def _made_by(project_dir: Path, w: Any) -> str:
    try:
        text = (project_dir / str(w.artifact.file)).read_text(encoding="utf-8") if w.artifact.file else ""
    except OSError:
        text = ""
    return "a model option a person chose" if "CHOSEN OPTION" in text else "fixed rules"


def _expected(project_dir: Path, w: Any, workspace: str) -> dict:
    if w.artifact.kind == "fabric_notebook":
        return changes.notebook_comparable(changes.generated_notebook(project_dir, str(w.artifact.file), workspace))
    return changes.sjd_comparable(changes.generated_sjd(project_dir, str(w.artifact.definition_file), workspace))


def _latest_run(fab: FabricGateway, workspace: str, item_id: str) -> Optional[dict]:
    try:
        r = fab.request("GET", f"workspaces/{workspace}/items/{item_id}/jobs/instances")
    except ProvisionError:
        return None
    runs = sorted(((r.body or {}).get("value") or []) if r.status == 200 else [], key=lambda x: str(x.get("startTimeUtc") or ""), reverse=True)
    return {"status": runs[0].get("status"), "at": str(runs[0].get("startTimeUtc") or "")} if runs else None


def read(store: ProjectStore, pid: str, fab: FabricGateway, workspace: str, now: Optional[datetime] = None) -> dict[str, Any]:
    """The live state of every generated notebook, Spark job definition and Environment in ``workspace``. Read-only."""
    now = now or datetime.now(timezone.utc)
    ws = workspace.lower()
    out: dict[str, Any] = {"workspace": ws, "read_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "items": [], "problems": []}
    if not store.has_workload_manifest(pid):
        return out
    project_dir = store.project_dir(pid)
    m = store.load_workload_manifest(pid)
    pipe_name = ({p.source_pipeline.lower(): p.fabric_pipeline_name for p in store.load_conversion(pid).pipelines}
                 if store.has_conversion(pid) else {})
    try:
        out["workspace_name"] = str((fab.request("GET", f"workspaces/{ws}").body or {}).get("displayName") or "")
        listing = fab.paged(f"workspaces/{ws}/items", "listing items")
    except ProvisionError as exc:
        out["problems"].append(f"The workspace could not be read: {exc}")
        return out
    by_key = {(i["type"].lower(), i["displayName"].lower()): i["id"] for i in listing}
    id_names = {i["id"].lower(): i["displayName"] for i in listing}
    gen = [w for w in m.workloads if w.artifact.kind in _POINTER]
    wanted = sorted({pipe_name.get(u.split("/", 1)[0].lower(), u.split("/", 1)[0]) for w in gen for u in w.used_by})

    def pipeline(name: str) -> tuple[str, Optional[dict], Optional[dict]]:
        item = by_key.get(("datapipeline", name.lower()))
        if not item:
            return name, None, None
        try:
            return name, remote._get_definition(fab, ws, item), _latest_run(fab, ws, item)
        except ProvisionError as exc:
            out["problems"].append(f"Pipeline '{name}' could not be read: {exc}")
            return name, None, None

    def item_facts(w: Any) -> dict:
        item = by_key.get((_TYPE[w.artifact.kind], (w.artifact.display_name or w.name).lower()))
        if not item:
            return {"id": None}
        try:
            raw = remote.live_definition(fab, ws, w, item)
            return {"id": item, "raw": raw}
        except (ProvisionError, OSError, ValueError) as exc:
            return {"id": item, "error": str(exc)}

    with ThreadPoolExecutor(max_workers=10) as pool:
        pipes = {n: (d, r) for n, d, r in pool.map(pipeline, wanted)}
        facts = dict(zip((w.id for w in gen), pool.map(item_facts, gen)))
    for w in gen:
        f = facts[w.id]
        name = w.artifact.display_name or w.name
        users = [f"{pipe_name.get(u.split('/', 1)[0].lower(), u.split('/', 1)[0])}/{u.split('/', 1)[1] if '/' in u else ''}" for u in w.used_by]
        own = w.workspace_approvals.get(ws)
        ok = approved_for(w, ws)
        validated: dict[str, Any] = {"state": "absent", "detail": []}
        passed_all: list[str] = []
        declared: Optional[list[str]] = None
        if f["id"] and "raw" in f:
            raw = f["raw"]
            live_cmp = changes.notebook_comparable(raw) if w.artifact.kind == "fabric_notebook" else changes.sjd_comparable(raw)
            try:
                d = changes.differences(_expected(project_dir, w, ws), live_cmp)
            except (OSError, ValueError, changes.ChangeNoteError) as exc:
                d, validated = [], {"state": "unreadable", "detail": [f"the generated copy could not be read: {exc}"]}
            if validated["state"] != "unreadable":
                if not d:
                    validated = {"state": "equal", "detail": []}
                else:
                    note, _earlier = changes.find(project_dir, ws, remote.ITEM_KINDS[w.artifact.kind][0], name, changes.fingerprint(live_cmp))
                    validated = {"state": "explained" if note else "changed", "detail": d[:4],
                                 **({"explained_by": note["by"], "reason": note["reason"]} if note else {})}
            if w.artifact.kind == "fabric_notebook":
                declared = declared_parameters(raw)
        elif f["id"]:
            validated = {"state": "unreadable", "detail": [f.get("error", "could not be read")]}
        bound, reasons, found = bound_state(users, {n: p[0] for n, p in pipes.items()}, _POINTER[w.artifact.kind], f["id"], id_names)
        if w.artifact.kind == "fabric_notebook":
            for a in found:
                passed_all += passed_parameters(a["properties"])
        problems = parameter_findings(sorted(set(passed_all)), declared) if (w.artifact.kind == "fabric_notebook" and f["id"] and "raw" in f) else []
        runs = [pipes[n][1] for n in {u.split("/", 1)[0] for u in users} if n in pipes and pipes[n][1]]
        row = {"name": name, "kind": _LABEL[w.artifact.kind], "used_by": users, "made_by": _made_by(project_dir, w),
               "generated_at": w.generation.generated_at.strftime("%Y-%m-%dT%H:%M:%SZ") if w.generation.generated_at else None,
               "approved": {"ok": ok, "by": (own or w.approval).by if ok else None, "at": ((own or w.approval).at.strftime("%Y-%m-%dT%H:%M:%SZ")
                                                                                        if ok and (own or w.approval).at else None)},
               "in_fabric": bool(f["id"]), "validated": validated, "bound": {"ok": bound, "reasons": reasons},
               "parameters": {"passed": sorted(set(passed_all)), "declared": declared, "problems": problems},
               "last_run": max(runs, key=lambda r: r["at"]) if runs else None}
        row["next"] = next_action(row)
        out["items"].append(row)
    for e in m.environments:
        if not e.definition_file or e.problems:
            continue
        item = by_key.get(("environment", e.name.lower()))
        state, attached = "absent", []
        if item:
            try:
                r = fab.request("GET", f"workspaces/{ws}/environments/{item}")
                pub = str((((r.body or {}).get("properties") or {}).get("publishDetails") or {}).get("state") or "") if r.status == 200 else ""
                state = "published" if pub == "Success" else (pub.lower() or "unreadable")
            except ProvisionError:
                state = "unreadable"
            for w in gen:
                raw = (facts[w.id] or {}).get("raw")
                if w.artifact.kind == "fabric_notebook" and raw and changes.notebook_comparable(raw).get("environment") == item.lower():
                    attached.append(w.artifact.display_name or w.name)
        own = e.workspace_approvals.get(ws)
        row = {"name": e.name, "kind": "environment", "used_by": sorted(attached) or [], "made_by": "fixed rules", "generated_at": None,
               "approved": {"ok": approved_for(e, ws), "by": (own or e.approval).by if approved_for(e, ws) else None,
                            "at": ((own or e.approval).at.strftime("%Y-%m-%dT%H:%M:%SZ") if approved_for(e, ws) and (own or e.approval).at else None)},
               "in_fabric": bool(item), "validated": {"state": state, "detail": [f"{len(e.libraries)} librar{'y' if len(e.libraries) == 1 else 'ies'}"]},
               "bound": {"ok": bool(attached), "reasons": [] if attached else ["no notebook in this workspace has it attached"]},
               "parameters": {"passed": [], "declared": None, "problems": []}, "last_run": None}
        row["next"] = next_action(row)
        out["items"].append(row)
    out["summary"] = {"items": len(out["items"]), "bound": sum(1 for r in out["items"] if r["bound"]["ok"]),
                      "changed": sum(1 for r in out["items"] if r["validated"]["state"] == "changed"),
                      "parameter_problems": sum(len(r["parameters"]["problems"]) for r in out["items"])}
    return out


def save(project_dir: Path, result: dict) -> None:
    """Keep the last live read (what was completed, and when): never an id, a path or a secret."""
    from adf2fabric.project.locks import write_atomic

    p = project_dir / "validation" / "live-items.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    write_atomic(p, json.dumps(result, indent=2, ensure_ascii=False) + "\n")
