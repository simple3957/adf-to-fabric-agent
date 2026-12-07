"""The live view of generated notebooks, Spark jobs and Environments in a Fabric workspace (agent/workloads/live.py, 2026-12-07).

The page used to say "bound / not bound" from the project's own records. ``live.read`` asks Fabric (read-only; checked live against two
workspaces, see docs/testing.md); ``judge`` parts are pure and are tested here with the real pipeline and notebook shapes Deploy writes
and Fabric returns. No stand-ins.
"""

from __future__ import annotations

from adf2fabric.agent.workloads import live

NB = "11111111-2222-3333-4444-555555555555"
OTHER = "99999999-8888-7777-6666-555555555555"
SJD = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"


def pipeline(**acts):
    """A deployed Fabric pipeline definition with the given activities: name -> (type, typeProperties)."""
    return {"properties": {"activities": [{"name": n, "type": t, "dependsOn": [], "typeProperties": tp} for n, (t, tp) in acts.items()]}}


def test_declared_parameters_come_from_the_cell_tagged_parameters():
    nb = {"cells": [{"cell_type": "code", "metadata": {}, "source": ["x = 1"]},
                    {"cell_type": "code", "metadata": {"tags": ["parameters"]}, "source": ["# set by the pipeline\n", "in_ = '/emp.csv'\n", "out: str = '/o'\n", "n, m = 1, 2"]}]}
    assert live.declared_parameters(nb) == ["in_", "out"]  # a tuple target is not a parameter; the untagged cell does not count
    assert live.declared_parameters({"cells": [{"cell_type": "code", "metadata": {}, "source": ["a = 1"]}]}) is None
    assert live.declared_parameters({"cells": [{"cell_type": "code", "metadata": {"tags": ["parameters"]}, "source": ["def ("]}]}) == []  # unreadable: none declared


def test_a_parameter_the_notebook_does_not_declare_is_named_because_fabric_ignores_it():
    assert live.passed_parameters({"parameters": {"run_date": {"value": "x", "type": "string"}, "min_amount": {"value": "1", "type": "string"}}}) == ["min_amount", "run_date"]
    assert live.parameter_findings(["min_amount", "run_date"], ["run_date", "min_amount"]) == []
    (p,) = live.parameter_findings(["min_amount", "run_date"], ["run_date", "minamount"])
    assert "'min_amount'" in p and "ignores it" in p
    (q,) = live.parameter_findings(["run_date"], None)
    assert "no cell tagged 'parameters'" in q and live.parameter_findings([], None) == []  # nothing passed, nothing lost


def test_bound_means_every_user_activity_as_deployed_points_at_this_item():
    users = ["PL_A/Run_NB", "PL_B/Run_NB"]
    pipes = {"PL_A": pipeline(Run_NB=("TridentNotebook", {"notebookId": NB})), "PL_B": pipeline(Run_NB=("TridentNotebook", {"notebookId": NB}))}
    ok, why, found = live.bound_state(users, pipes, "notebookId", NB, {})
    assert ok and why == [] and len(found) == 2
    # one of them runs another item in the workspace: named, not bound
    pipes["PL_B"] = pipeline(Run_NB=("TridentNotebook", {"notebookId": OTHER}))
    ok, why, _ = live.bound_state(users, pipes, "notebookId", NB, {OTHER: "NB_Old"})
    assert not ok and why == ["'PL_B/Run_NB' runs another item in this workspace, 'NB_Old'"]


def test_an_unbound_item_says_why_in_words_a_person_can_act_on():
    placeholder = {"PL_A": pipeline(Run_NB=("TridentNotebook", {"notebookId": "<item:notebook:nb>"}))}
    ok, why, _ = live.bound_state(["PL_A/Run_NB"], placeholder, "notebookId", NB, {})
    assert not ok and "still holds a placeholder" in why[0]
    ok, why, _ = live.bound_state(["PL_A/Run_NB"], {"PL_A": None}, "notebookId", NB, {})
    assert not ok and why == ["pipeline 'PL_A' is not deployed in this workspace"]
    ok, why, _ = live.bound_state(["PL_A/Gone"], placeholder, "notebookId", NB, {})
    assert not ok and "has no activity 'Gone'" in why[0]
    ok, why, _ = live.bound_state(["PL_A/Run_NB"], placeholder, "notebookId", None, {})  # the item itself is not in the workspace
    assert not ok
    assert live.bound_state([], {}, "notebookId", NB, {})[0] is False  # nothing runs it: never "bound"
    ok, _, _ = live.bound_state(["PL_J/Run"], {"PL_J": pipeline(Run=("FabricSparkJobDefinition", {"sparkJobDefinitionId": SJD.upper()}))}, "sparkJobDefinitionId", SJD, {})
    assert ok  # ids compare without regard to case


def _row(**kw):
    base = {"kind": "notebook", "approved": {"ok": True}, "in_fabric": True, "validated": {"state": "equal"}, "bound": {"ok": True, "reasons": []},
            "parameters": {"problems": []}, "last_run": None}
    base.update(kw)
    return base


def test_the_next_step_follows_what_was_read():
    assert "Approve it for this workspace" in live.next_action(_row(approved={"ok": False}))
    assert live.next_action(_row(in_fabric=False)) == "Deploy creates it in this workspace"
    assert "record why it was changed" in live.next_action(_row(validated={"state": "changed"}))
    assert live.next_action(_row(bound={"ok": False, "reasons": ["pipeline 'P' is not deployed in this workspace"]})) == "Deploy the pipeline"
    assert live.next_action(_row(bound={"ok": False, "reasons": ["x still holds a placeholder"]})) == "Convert again, then Deploy"
    assert "parameter names" in live.next_action(_row(parameters={"problems": ["p"]}))
    assert live.next_action(_row()) == "Done: run its pipeline on the Report step"
    assert live.next_action(_row(last_run={"status": "Completed"})) == "Done"
    assert "Publish" in live.next_action(_row(kind="environment", validated={"state": "inprogress"}))
