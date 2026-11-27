"""Two places where the UI or the CLI did not do what the rest of the tool said (2026-11-27).

1. The Validate button always ran the static check, whatever validation depth the approved brief agreed.
2. The CLI's ``deploy --apply`` wrote pipelines without the dry run the API requires (same pipelines, same options, nothing refused,
   within the last hour)."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from adf2fabric.agent.conversion import ConversionAgent, ConversionRequest
from adf2fabric.agent.deployment import record
from adf2fabric.agent.discovery.adf_semantic import AdfSemanticDiscoverer, AdfSemanticDiscoveryRequest
from tests.test_adf_semantic_discovery import _make_project
from tests.test_conversion_agent import FILES

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "ui"))
import panels_ext  # noqa: E402

WS = "00000000-0000-0000-0000-00000000000a"  # a placeholder, never a real workspace


def test_the_validate_button_runs_the_checks_the_brief_agreed():
    plan = panels_ext.validate_plan
    assert plan(None, {"workspace_id": WS})[0] == ["static"]  # no approved brief: the static check
    assert plan({"validate_stages": ["static"]}, {"workspace_id": WS})[0] == ["static"]
    deployed = {"validate_stages": ["static", "api", "deployment"]}
    assert plan(deployed, {"workspace_id": WS})[0] == ["static", "api", "deployment"]  # reads the workspace back (read-only)
    stages, why = plan(deployed, {})
    assert stages == ["static"] and "no Fabric workspace" in why  # nothing to read back: said, not silently dropped
    assert plan({"validate_stages": ["static", "api", "deployment", "runtime"]}, {"workspace_id": WS})[0] == ["static", "api", "deployment"]


def _cli_deploy(home: Path, *extra: str) -> subprocess.CompletedProcess:
    env = {**os.environ, "ADF2FABRIC_HOME": str(home), "ADF2FABRIC_CONSULT": "full", "PYTHONIOENCODING": "utf-8"}
    return subprocess.run([sys.executable, "-W", "ignore", "-c", "from adf2fabric.cli import cli; cli()", "deploy", "--project", "test-proj",
                           "--workspace-id", WS, "--apply", *extra], env=env, capture_output=True, text=True, timeout=300)


def test_the_cli_refuses_a_real_deploy_without_a_matching_dry_run(tmp_path):
    store, pid = _make_project(tmp_path, dict(FILES))
    AdfSemanticDiscoverer(store).run(AdfSemanticDiscoveryRequest(project_name="test-proj"))
    conv = ConversionAgent(store).run(ConversionRequest(project_name="test-proj")).conversion
    out = _cli_deploy(tmp_path)
    assert out.returncode == 1 and "Deploy refused: run the same command without --apply first" in out.stderr, out.stderr
    assert "DEPLOY TO FABRIC" not in out.stdout  # refused before any sign-in or Fabric call
    names = [p.fabric_pipeline_name for p in conv.pipelines]
    record.note_dry_run(store.project_dir(pid), WS, names, 0, allow_overwrite=True)  # a clean preview, but with overwriting allowed
    out = _cli_deploy(tmp_path)
    assert out.returncode == 1 and "Deploy refused" in out.stderr  # the real deploy would not do what the preview showed
