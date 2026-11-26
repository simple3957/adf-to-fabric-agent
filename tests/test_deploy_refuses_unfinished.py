"""Deploy refuses a pipeline the converter could not finish (2026-11-26).

An activity the converter cannot convert becomes a Fail activity (error code ADF2FABRIC_...) that keeps the graph and stops any run there.
Such a pipeline is structurally valid and has no unbound placeholder, so deploy's pre-check used to pass it: the consultation's "Deploy
refuses a pipeline with a blocker anyway" was not true. The pipelines here are converted by the real converter."""

from __future__ import annotations

import json

from adf2fabric.agent.conversion import ConversionAgent, ConversionRequest
from adf2fabric.agent.deployment.fabric_deploy import DeployItem, preflight, tool_fail_placeholders
from adf2fabric.agent.discovery.adf_semantic import AdfSemanticDiscoverer, AdfSemanticDiscoveryRequest
from tests.conversion_support import act, pipe
from tests.test_adf_semantic_discovery import _make_project
from tests.test_conversion_agent import FILES

# AzureMLBatchExecution has no automatic Fabric route (its rule is manual), so the converter leaves a Fail placeholder for it.
UNFINISHED = pipe(
    act("Check", "IfCondition", {"expression": {"value": "@equals(1, 1)", "type": "Expression"},
                                 "ifTrueActivities": [act("Score", "AzureMLBatchExecution", {})]}),
    name="PL_Unfinished")
AUTHORED_FAIL = pipe(act("Stop", "Fail", {"message": "stop here", "errorCode": "500"}), name="PL_Authored_Fail")


def _converted(tmp_path) -> dict[str, DeployItem]:
    files = dict(FILES)
    files["pipeline/PL_Unfinished.json"] = UNFINISHED
    files["pipeline/PL_Authored_Fail.json"] = AUTHORED_FAIL
    store, pid = _make_project(tmp_path, files)
    AdfSemanticDiscoverer(store).run(AdfSemanticDiscoveryRequest(project_name="test-proj"))
    conv = ConversionAgent(store).run(ConversionRequest(project_name="test-proj")).conversion
    base = store.conversion_dir(pid)
    return {p.source_pipeline: DeployItem(p.fabric_pipeline_name, json.loads((base / p.artifact_path).read_text(encoding="utf-8")),
                                          str(base / p.artifact_path), p.structural_valid) for p in conv.pipelines}


def test_a_pipeline_with_a_converter_fail_placeholder_is_refused_even_nested(tmp_path):
    item = _converted(tmp_path)["PL_Unfinished"]
    assert item.structural_valid  # nothing else would have stopped it
    assert tool_fail_placeholders(item.content) == ["Score"]  # found inside the If activity's branch
    problems = preflight(item)
    assert any("could not be converted" in p and "Score" in p for p in problems)
    assert any("could not be converted" in p for p in preflight(item, allow_unbound=True))  # --allow-unbound does not let it through


def test_a_fail_activity_authored_in_adf_is_deployed_as_it_is(tmp_path):
    item = _converted(tmp_path)["PL_Authored_Fail"]
    assert tool_fail_placeholders(item.content) == [] and preflight(item) == []
