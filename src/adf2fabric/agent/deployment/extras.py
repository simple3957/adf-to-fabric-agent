"""What a deploy adds after the pipelines: the schedules generated from ADF schedule triggers, and the Copy jobs generated from ADF
change data capture resources. One implementation for the CLI (``deploy --schedules`` / ``--copy-jobs``) and the API's deploy stages
(the UI's Deploy step), so the two cannot drift apart (2026-12-03: before, only the CLI could create them).

The rules are those of ``fabric_deploy.deploy_schedules`` and ``deploy_copy_jobs``: nothing existing is modified or duplicated, a
Copy job's schedule is always created disabled, and a pipeline schedule is disabled unless the caller enables it (only the CLI can)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from adf2fabric.agent.deployment.fabric_deploy import (
    CopyJobResult, DeployError, FabricClient, ScheduleItem, ScheduleResult, deploy_copy_jobs, deploy_schedules, list_pipelines_by_name,
)


def schedule_items(conversion: Any, pipelines: set[str]) -> list[ScheduleItem]:
    """The generated schedules of the pipelines named in ``pipelines`` (Fabric display names)."""
    return [ScheduleItem(p.fabric_pipeline_name, t.name, body)
            for p in conversion.pipelines if p.fabric_pipeline_name in pipelines
            for t in p.triggers if t.schedules for body in t.schedules]


def schedules(client: FabricClient, workspace: str, conversion: Any, pipelines: set[str], *, apply: bool,
              enable: bool = False) -> list[ScheduleResult]:
    """Plan or create the schedules of ``pipelines`` (the ones this deploy created or updated, or that are already in the workspace).
    Raises DeployError when the workspace's pipelines cannot be listed."""
    items = schedule_items(conversion, pipelines)
    if not items:
        return []
    return deploy_schedules(client, workspace, items, list_pipelines_by_name(client, workspace), apply=apply, enable=enable)


def copy_jobs(client: FabricClient, workspace: str, conversion: Any, base: Path, *, apply: bool) -> list[CopyJobResult]:
    """Plan or create every Copy job the conversion generated. A CDC resource the converter could not generate is listed as
    ``manual`` (with its reasons) and a generated file that cannot be read as ``failed``: neither is sent to Fabric.
    Raises DeployError when the workspace's Copy jobs cannot be listed."""
    out: list[CopyJobResult] = []
    jobs: list[tuple[str, dict, Any]] = []
    for n in conversion.copy_jobs:
        if not n.file:
            out.append(CopyJobResult(n.cdc, "manual", detail="not generated: " + "; ".join(n.reasons)))
            continue
        try:
            jobs.append((n.copy_job, json.loads((base / n.file).read_text(encoding="utf-8")), n.schedule))
        except (OSError, ValueError) as exc:
            out.append(CopyJobResult(n.copy_job, "failed", detail=f"the Copy job file could not be read ({type(exc).__name__}); convert again"))
    return deploy_copy_jobs(client, workspace, jobs, apply=apply) + out if jobs else out


def view(sched: list[ScheduleResult], jobs: list[CopyJobResult], conversion: Any) -> dict[str, list[dict]]:
    """What the API returns: names, actions and reasons. Item and schedule ids are left out (a view never shows ids)."""
    return {"schedules": [{"pipeline": r.pipeline, "trigger": r.trigger, "action": r.action, "detail": r.detail} for r in sched],
            "copy_jobs": [{"name": r.name, "action": r.action, "detail": r.detail, "schedule": r.schedule} for r in jobs],
            "copy_job_steps": [f"{n.cdc}: {s}" for n in conversion.copy_jobs for s in n.steps] if jobs else []}


__all__ = ["DeployError", "copy_jobs", "schedule_items", "schedules", "view"]
