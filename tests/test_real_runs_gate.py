"""One rule decides whether real runs may start: the API's verify stage and the CLI's ``verify --apply`` both ask
``brief_record.real_runs_refused`` (2026-11-27: the CLI did not read the brief, so it could start runs in a workspace the
approved brief says is production)."""

from __future__ import annotations

import os
import subprocess
import sys

from adf2fabric.agent.consultation import brief_record
from adf2fabric.agent.discovery.adf_semantic import AdfSemanticDiscoverer, AdfSemanticDiscoveryRequest
from tests.test_adf_semantic_discovery import _make_project
from tests.test_conversion_agent import FILES

WS = "00000000-0000-0000-0000-00000000000a"  # placeholders, never a real workspace
OTHER = "00000000-0000-0000-0000-00000000000b"


def _approved(tmp_path, answers: dict):
    store, pid = _make_project(tmp_path, dict(FILES))
    AdfSemanticDiscoverer(store).run(AdfSemanticDiscoveryRequest(project_name="test-proj"))
    dest = {"workspace_id": WS}
    brief_record.accept_recommendations(store, pid, "alice", dest)
    brief_record.set_answers(store, pid, answers, "alice", dest)
    open_ = {q["id"]: (q["options"][0]["value"] if q["options"] else "LH_Test") for q in brief_record.view(store, pid)["questions"]
             if q["required"] and q["source"] == "open"}
    brief_record.set_answers(store, pid, open_, "alice", dest)  # the full consultation's other required questions, answered by a person
    brief_record.submit(store, pid, "alice", dest)
    brief_record.approve(store, pid, brief_record.view(store, pid)["fingerprint"], "bob")
    assert brief_record.approved_settings(store, pid) is not None
    return store, pid


def test_a_production_brief_refuses_real_runs(tmp_path):
    store, pid = _approved(tmp_path, {"target.production": "yes"})
    assert brief_record.real_runs_refused(store, pid, WS) == brief_record.RUNS_NOT_ALLOWED


def test_a_brief_that_allows_runs_lets_them_start_only_in_its_own_workspace(tmp_path):
    store, pid = _approved(tmp_path, {"target.production": "no", "validation.depth": "run", "validation.run_targets": "nonprod"})
    assert brief_record.real_runs_refused(store, pid, WS) is None
    other = brief_record.real_runs_refused(store, pid, OTHER)
    assert other and "different Fabric workspace" in other


def test_no_approved_brief_is_not_a_refusal_here(tmp_path):
    store, pid = _make_project(tmp_path, dict(FILES))
    assert brief_record.real_runs_refused(store, pid, WS) is None


def test_the_cli_verify_apply_is_refused_before_anything_is_started(tmp_path):
    """The real command, in its own process, on a project home of its own (ADF2FABRIC_HOME): refused before any sign-in or Fabric call."""
    from adf2fabric.agent.conversion import ConversionAgent, ConversionRequest
    from adf2fabric.api import app

    store, pid = _approved(tmp_path, {"target.production": "yes"})
    assert ConversionAgent(store).run(ConversionRequest(project_name="test-proj")).success
    env = {**os.environ, "ADF2FABRIC_HOME": str(tmp_path), "ADF2FABRIC_CONSULT": "full", "PYTHONIOENCODING": "utf-8"}
    out = subprocess.run([sys.executable, "-W", "ignore", "-c", "from adf2fabric.cli import cli; cli()", "verify", "--project", "test-proj",
                          "--workspace-id", WS, "--apply"], env=env, capture_output=True, text=True, timeout=300)
    assert out.returncode == 1 and "Verify --apply refused" in out.stderr and "production" in out.stderr, out.stderr
    assert "RUN AND COMPARE" not in out.stdout  # nothing was started
    assert app.RUNS_NOT_ALLOWED is brief_record.RUNS_NOT_ALLOWED  # the API refuses with the same words
