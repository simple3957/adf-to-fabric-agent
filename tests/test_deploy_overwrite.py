"""Deploy never silently overwrites a same-name pipeline this project did not deploy (2026-11-27).

Before, the Consult answer 'Stop and let a person check first' (target.existing) was asked but read by nothing, and deploy updated any
pipeline with the same name in place. Now the deploy record says which pipelines this project deployed to a workspace; any other
same-name pipeline is refused and named until a person confirms overwriting it, unless the approved brief says 'Update it from ADF'
for a workspace it does not call production."""

from __future__ import annotations

from adf2fabric.agent.consultation import brief_record
from adf2fabric.agent.deployment import record
from adf2fabric.agent.deployment.fabric_deploy import OVERWRITE_PROBLEM, DeployResult, overwrite_problem
from tests.test_adf_semantic_discovery import _make_project
from tests.test_conversion_agent import FILES
from tests.test_real_runs_gate import WS, OTHER, _approved

ID = "00000000-0000-0000-0000-0000000000c1"  # a placeholder item id


def test_only_a_pipeline_this_project_did_not_deploy_is_refused():
    assert overwrite_problem("PL_New", None, {"pl_a"}) is None  # not in the workspace: created, nothing to overwrite
    assert overwrite_problem("PL_A", ID, {"pl_a"}) is None  # deployed by this project before: updated as always
    problem = overwrite_problem("PL_Hand_Made", ID, {"pl_a"})
    assert problem and OVERWRITE_PROBLEM in problem and "--overwrite-existing" in problem
    assert overwrite_problem("PL_Hand_Made", ID, None) is None  # overwriting allowed (confirmed, or the brief says update)


def test_the_deploy_record_says_what_this_project_deployed_in_each_workspace(tmp_path):
    record.note_apply(tmp_path, WS, [DeployResult("PL_A", "create", ID, "done"), DeployResult("PL_Bad", "failed", None, "boom")])
    record.note_apply(tmp_path, OTHER, [DeployResult("PL_B", "create", ID, "done")])
    assert record.deployed_here(tmp_path, WS) == {"pl_a"}  # a failed deploy created nothing; another workspace's are not this one's
    assert record.deployed_here(tmp_path, WS.upper()) == {"pl_a"}
    assert record.deployed_here(tmp_path, OTHER) == {"pl_b"}


def test_a_real_deploy_needs_a_dry_run_with_the_same_overwrite_choice(tmp_path):
    record.note_dry_run(tmp_path, WS, ["PL_A"], 0, allow_overwrite=True)
    assert record.dry_run_ok(tmp_path, WS, ["PL_A"], allow_overwrite=True)
    assert not record.dry_run_ok(tmp_path, WS, ["PL_A"])  # the preview showed overwrites this deploy would refuse
    record.note_dry_run(tmp_path, WS, ["PL_A"], 0)
    assert record.dry_run_ok(tmp_path, WS, ["PL_A"]) and not record.dry_run_ok(tmp_path, WS, ["PL_A"], allow_overwrite=True)


def test_without_an_approved_brief_deploy_checks_first(tmp_path):
    store, pid = _make_project(tmp_path, dict(FILES))
    assert brief_record.overwrite_check(store, pid)


def test_the_brief_decides_and_production_always_checks(tmp_path):
    store, pid = _approved(tmp_path / "a", {"target.production": "no", "target.existing": "update"})
    assert not brief_record.overwrite_check(store, pid)
    store, pid = _approved(tmp_path / "b", {"target.production": "yes", "target.existing": "update"})
    assert brief_record.overwrite_check(store, pid)  # a production workspace is always checked
    store, pid = _approved(tmp_path / "c", {"target.production": "no", "target.existing": "check"})
    assert brief_record.overwrite_check(store, pid)
