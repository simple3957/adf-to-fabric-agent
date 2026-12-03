"""Deploy in the UI (the API's deploy stages) creates the schedules and Copy jobs too (2026-12-03).

Before, only the CLI could (``deploy --schedules`` / ``--copy-jobs``): the brief's 'Recreate them switched off' did nothing for someone using
the UI. Both now call ``agent/deployment/extras.py``. A real deploy must make the same choice as its dry run, schedules are created switched
off from the UI, and a view never carries an item or schedule id. Fabric writes are checked live (read-only dry run), not here."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

from adf2fabric.agent.conversion import ConversionAgent, ConversionRequest
from adf2fabric.agent.deployment import extras, record
from adf2fabric.agent.deployment.fabric_deploy import CopyJobResult, ScheduleResult
from adf2fabric.agent.discovery.adf_semantic import AdfSemanticDiscoverer, AdfSemanticDiscoveryRequest
from adf2fabric.api.stages import conversion_summary
from tests.test_adf_semantic_discovery import _make_project
from tests.test_cdc import CDC, LIVE, LS_CDC
from tests.test_conversion_agent import FILES
from tests.test_triggers import _trigger_json
from tests.test_validate_and_deploy_follow_rules import WS, _cli_deploy

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ui"))
import panels  # noqa: E402


def _converted(tmp_path, **extra_files):
    files = {**FILES, "trigger/TR_Nightly.json": _trigger_json(), **extra_files}
    store, pid = _make_project(tmp_path, files)
    AdfSemanticDiscoverer(store).run(AdfSemanticDiscoveryRequest(project_name="test-proj"))
    r = ConversionAgent(store).run(ConversionRequest(project_name="test-proj"))
    assert r.success
    return store, pid, r.conversion


def _live_cdc():
    return {"changeDataCapture/zzcdctestadf.json": LIVE, "linkedService/LS_zz_cdc_sql.json": LS_CDC}


def test_a_real_deploy_needs_a_dry_run_with_the_same_schedules_and_copy_jobs_choice(tmp_path):
    record.note_dry_run(tmp_path, WS, ["PL_A"], 0)
    assert record.dry_run_ok(tmp_path, WS, ["PL_A"])
    assert not record.dry_run_ok(tmp_path, WS, ["PL_A"], schedules=True)  # the preview did not list the schedules this deploy would create
    assert not record.dry_run_ok(tmp_path, WS, ["PL_A"], copy_jobs=True)
    record.note_dry_run(tmp_path, WS, ["PL_A"], 0, schedules=True, copy_jobs=True)
    assert record.dry_run_ok(tmp_path, WS, ["PL_A"], schedules=True, copy_jobs=True)
    assert not record.dry_run_ok(tmp_path, WS, ["PL_A"])  # the preview listed schedules this deploy would leave out


def test_only_the_pipelines_this_deploy_handled_get_their_schedules(tmp_path):
    _, _, conv = _converted(tmp_path)
    main = next(p for p in conv.pipelines if p.source_pipeline == "PL_Main")
    items = extras.schedule_items(conv, {main.fabric_pipeline_name})
    assert [(i.pipeline, i.trigger) for i in items] == [(main.fabric_pipeline_name, "TR_Nightly")]
    assert extras.schedule_items(conv, set()) == []  # refused or not chosen: no schedule for it
    assert extras.schedules(None, WS, conv, set(), apply=True) == []  # nothing to do: Fabric is not even asked


def test_a_copy_job_that_was_not_generated_is_listed_for_a_person_and_never_sent(tmp_path):
    _, _, conv = _converted(tmp_path, **{"changeDataCapture/CDC_Orders.json": CDC})
    (note,) = conv.copy_jobs
    assert note.file is None  # a store outside the documented example: a person's step
    (r,) = extras.copy_jobs(None, WS, conv, tmp_path, apply=True)  # no Fabric client is needed: nothing is sent
    assert r.name == "CDC_Orders" and r.action == "manual" and r.detail.startswith("not generated: ")


def test_an_unreadable_copy_job_file_fails_instead_of_sending_something_else(tmp_path):
    store, pid, conv = _converted(tmp_path, **_live_cdc())
    (note,) = conv.copy_jobs
    assert note.file
    (store.conversion_dir(pid) / note.file).write_text("{not json", encoding="utf-8")
    (r,) = extras.copy_jobs(None, WS, conv, store.conversion_dir(pid), apply=True)
    assert r.action == "failed" and "convert again" in r.detail


def test_the_view_never_carries_an_item_or_schedule_id(tmp_path):
    _, _, conv = _converted(tmp_path, **_live_cdc())
    sid, iid = "11111111-2222-3333-4444-555555555555", "66666666-7777-8888-9999-000000000000"
    v = extras.view([ScheduleResult("PL_Main", "TR_Nightly", "create", sid, "created disabled")],
                    [CopyJobResult("zzcdctestadf", "exists", iid, "already in the workspace; not modified", "left unchanged")], conv)
    assert v["schedules"] == [{"pipeline": "PL_Main", "trigger": "TR_Nightly", "action": "create", "detail": "created disabled"}]
    assert v["copy_jobs"][0]["name"] == "zzcdctestadf" and v["copy_job_steps"]
    assert sid not in str(v) and iid not in str(v)


def test_the_ui_learns_what_deploy_can_add(tmp_path):
    store, pid, conv = _converted(tmp_path, **_live_cdc())
    s = conversion_summary(store, pid, conv)
    assert s["schedules"] == {"PL_Main": 1} and s["copy_jobs"] == [{"name": "zzcdctestadf", "status": conv.copy_jobs[0].status}]


def test_the_deploy_options_start_from_the_brief():
    conv = {"schedules": {"PL_Main": 1}, "copy_jobs": [{"name": "CJ", "status": "generated"}]}
    d = panels.extras_defaults(None, conv)
    assert d == {"schedules": True, "schedules_on": True, "copy_jobs": True, "copy_jobs_on": True}  # no brief: the Consult recommendation
    assert panels.extras_defaults({"schedules": False}, conv)["schedules_on"] is False  # 'Leave them out'
    assert panels.extras_defaults({"schedules": True}, conv)["schedules_on"] is True
    none = panels.extras_defaults({"schedules": True}, {"schedules": {}, "copy_jobs": []})
    assert not none["schedules"] and not none["schedules_on"] and not none["copy_jobs"]  # nothing to add: not offered


def test_the_cli_refuses_a_real_deploy_with_schedules_the_dry_run_did_not_show(tmp_path):
    store, pid, conv = _converted(tmp_path)
    record.note_dry_run(store.project_dir(pid), WS, [p.fabric_pipeline_name for p in conv.pipelines], 0)  # a clean preview without schedules
    out = _cli_deploy(tmp_path, "--schedules")
    assert out.returncode == 1 and "--schedules / --copy-jobs" in out.stderr, out.stderr
    assert "DEPLOY TO FABRIC" not in out.stdout  # refused before any sign-in or Fabric call


pytest.importorskip("fastapi")


@pytest.fixture
def api(tmp_path):
    from fastapi.testclient import TestClient

    from adf2fabric.api.app import create_app
    from adf2fabric.api.container import Container, Settings

    store, pid, conv = _converted(tmp_path, **_live_cdc())
    app = create_app(Settings(projects_dir=store.projects_root), live=Container(Settings(projects_dir=store.projects_root), store=store))
    return TestClient(app, base_url="http://127.0.0.1"), store, pid, conv


def test_the_api_takes_schedules_and_copy_jobs_on_the_deploy_stages_only(api):
    client, _, pid, _ = api
    for body in ({"schedules": True}, {"schedules": False}, {"copy_jobs": True}):
        r = client.post(f"/projects/{pid}/stages/convert", json=body)
        assert r.status_code == 422 and "deploy stages only" in r.text, r.text


def test_the_api_refuses_a_real_deploy_whose_dry_run_made_another_choice(api):
    client, store, pid, conv = api
    names = [p.fabric_pipeline_name for p in conv.pipelines]
    record.note_dry_run(store.project_dir(pid), WS, names, 0, schedules=False)
    body = {"workspace_id": WS, "confirm": True, "schedules": False}
    r = client.post(f"/projects/{pid}/stages/deploy_apply", json={**body, "copy_jobs": True})
    assert r.status_code == 409 and "dry run" in r.text, r.text
    r = client.post(f"/projects/{pid}/stages/deploy_apply", json={**body, "schedules": True})
    assert r.status_code == 409 and "dry run" in r.text, r.text
    # not chosen = the brief's answer; there is no approved brief, so no schedules: the same choice as that dry run, so not refused here
    record.note_dry_run(store.project_dir(pid), WS, names, 0, schedules=True)
    r = client.post(f"/projects/{pid}/stages/deploy_apply", json={"workspace_id": WS, "confirm": True})
    assert r.status_code == 409 and "dry run" in r.text, r.text
