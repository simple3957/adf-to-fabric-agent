"""A small, persisted record of what a deploy actually did (names and outcomes only), so the next screen, CLI run or report can say
"deployed" because a deploy reported it, not because someone clicked a button in a browser.

The record is evidence of the CALL, not of the result: whether the deployed definition is the generated one is what
``adf2fabric validate --stage deployment`` establishes. A dry run never writes a record of deployment; it writes the time of the last
dry run, which the API requires before it will apply (a changed target needs a preview first).
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any, Iterable, Optional

from adf2fabric.connections.redaction import redact
from adf2fabric.project.locks import read_text_retry, write_atomic

_NAME = "deployment-record.json"


def path(project_dir: Path) -> Path:
    return project_dir / "deployment" / _NAME


def load(project_dir: Path) -> dict[str, Any]:
    try:
        data = json.loads(read_text_retry(path(project_dir)))
        return data if isinstance(data, dict) else {}
    except (FileNotFoundError, ValueError):
        return {}


def _write(project_dir: Path, data: dict[str, Any]) -> None:
    write_atomic(path(project_dir), json.dumps(data, indent=2, sort_keys=True))


def note_dry_run(project_dir: Path, workspace: str, pipelines: Iterable[str], failed: int, now: Optional[float] = None,
                 allow_unbound: bool = False, allow_overwrite: bool = False, schedules: bool = False, copy_jobs: bool = False) -> None:
    data = load(project_dir)
    data["last_dry_run"] = {"at": now or time.time(), "workspace": workspace, "pipelines": sorted(set(pipelines)), "refused": failed,
                            "allow_unbound": bool(allow_unbound), "allow_overwrite": bool(allow_overwrite),
                            "schedules": bool(schedules), "copy_jobs": bool(copy_jobs)}
    _write(project_dir, data)


def deployed_here(project_dir: Path, workspace: str) -> set[str]:
    """Lower-case names of the pipelines a real deploy of this project created or updated in ``workspace`` (the record's own rows).

    Anything else with the same name in the workspace was made by hand or by another project: deploy asks before overwriting it."""
    rows = load(project_dir).get("pipelines") or {}
    return {str(n).lower() for n, r in rows.items()
            if isinstance(r, dict) and r.get("ok") and str(r.get("workspace") or "").lower() == str(workspace or "").lower()}


def note_apply(project_dir: Path, workspace: str, results: Iterable[Any], now: Optional[float] = None) -> None:
    """Merge a real deploy: each pipeline keeps its latest action. ``results`` are DeployResult-like (name, action, detail)."""
    data = load(project_dir)
    rows = data.setdefault("pipelines", {})
    for r in results:
        ok = str(r.action) not in ("failed", "refused", "skipped")
        rows[str(r.name)] = {"action": str(r.action), "at": now or time.time(), "workspace": workspace, "ok": ok}
        if not ok:  # what Fabric (or the tool) said, so the diagnosis can say why
            rows[str(r.name)]["detail"] = redact(str(getattr(r, "detail", "") or ""))[:400]
    data["last_apply"] = {"at": now or time.time(), "workspace": workspace}
    _write(project_dir, data)


def dry_run_ok(project_dir: Path, workspace: str, pipelines: Iterable[str], max_age: float = 3600.0, now: Optional[float] = None,
               allow_unbound: bool = False, allow_overwrite: bool = False, schedules: bool = False, copy_jobs: bool = False) -> bool:
    """True when a dry run of (at least) these pipelines in this workspace finished, with nothing refused, within ``max_age`` seconds.

    A dry run that allowed unbound connections (or overwriting pipelines this project did not deploy) does not vouch for a real deploy
    that does not: that one would refuse what the preview let through. Schedules and Copy jobs (2026-12-03) must be the same choice
    as the preview's too: a real deploy never creates something the dry run did not list."""
    last = load(project_dir).get("last_dry_run") or {}
    if not last or last.get("workspace") != workspace or last.get("refused"):
        return False
    if last.get("allow_unbound") and not allow_unbound:
        return False
    for k, v in (("allow_overwrite", allow_overwrite), ("schedules", schedules), ("copy_jobs", copy_jobs)):
        if bool(last.get(k)) != bool(v):  # the preview must have shown exactly what this deploy will do
            return False
    if (now or time.time()) - float(last.get("at", 0)) > max_age:
        return False
    return {p.lower() for p in pipelines} <= {p.lower() for p in last.get("pipelines", [])}
