"""A deployed notebook / Spark job definition changed in Fabric, and the recorded reason for it (agent/validation/changes.py, 2026-12-07).

The user's rule: validation keeps saying that a deployed item differs from what the tool generated, and the reason must be recorded properly
(who, why, when). Without a reason it is a required failure; with one it is an explained difference that does not block the verdict; a
later change needs a new reason. Real code only (no stand-ins): the definitions are built by Deploy's own builder. The read from Fabric
(``remote.read_item``) is exercised live; see docs/testing.md.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from adf2fabric.agent.deployment import sjd_deploy
from adf2fabric.agent.validation import changes
from adf2fabric.agent.validation.engine import overall
from adf2fabric.project.validation import Category, CheckResult, ComponentComparison, ComponentStatus as S, Result as R, Stage

WS = "11111111-2222-3333-4444-555555555555"
LH = "66666666-7777-8888-9999-000000000000"
ROOT = f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{LH}/Files/migrationcontainer/hdi-spark-test"


def _generated(tmp_path):
    """The hdi_sales_summary definition as workloads-generate writes it, and the project-relative path."""
    props = sjd_deploy.build_properties(language="Python", executable_file=f"{ROOT}/scripts/hdi_sales_summary.py", main_class=None,
                                        arguments=[f"{ROOT}/input/sales.csv", f"{ROOT}/output/sales_summary", "100"], lakehouse_id=LH, library_uris=[])
    f = tmp_path / "workloads" / "artifacts" / "hdi_sales_summary" / "sjd-definition.json"
    f.parent.mkdir(parents=True)
    f.write_text(json.dumps(sjd_deploy.build_definition(props)), encoding="utf-8")
    return changes.sjd_comparable(changes.generated_sjd(tmp_path, "workloads/artifacts/hdi_sales_summary/sjd-definition.json"))


def test_a_changed_spark_job_argument_is_named_with_the_part_that_changed(tmp_path):
    gen = _generated(tmp_path)
    assert changes.differences(gen, dict(gen)) == []
    live = dict(gen, commandLineArguments=gen["commandLineArguments"].replace("/output/sales_summary ", "/output/sales_summary_run2 "))
    (d,) = changes.differences(gen, live)
    assert d.startswith("commandLineArguments, argument 2:") and d.endswith("/output/sales_summary -> ...park-test/output/sales_summary_run2")
    assert changes.fingerprint(live) != changes.fingerprint(gen)
    # a field Fabric adds that the tool never wrote is not a difference
    assert changes.sjd_comparable({**live, "someNewFabricField": 1}) == live


def test_notebook_code_and_environment_are_compared_not_fabric_metadata():
    nb = {"cells": [{"cell_type": "markdown", "source": ["# title"]}, {"cell_type": "code", "source": ["x = 1\n", "print(x)"]}],
          "metadata": {"dependencies": {"environment": {"environmentId": "ENV-A", "workspaceId": WS}}}}
    same = {**nb, "metadata": {**nb["metadata"], "kernel_info": {"name": "synapse_pyspark"}}, "cells": nb["cells"][1:]}
    assert changes.differences(changes.notebook_comparable(nb), changes.notebook_comparable(same)) == []
    edited = {**nb, "cells": [nb["cells"][0], {"cell_type": "code", "source": "x = 2\nprint(x)"}], "metadata": {}}
    assert changes.differences(changes.notebook_comparable(nb), changes.notebook_comparable(edited)) == [
        "code cell 1 changed", "attached environment: the generated one -> none"]


def test_a_reason_belongs_to_the_exact_deployed_definition(tmp_path):
    gen = _generated(tmp_path)
    run2 = dict(gen, commandLineArguments=gen["commandLineArguments"].replace("/output/sales_summary ", "/output/sales_summary_run2 "))
    run3 = dict(gen, commandLineArguments=gen["commandLineArguments"].replace("/output/sales_summary ", "/output/sales_summary_run3 "))
    assert changes.find(tmp_path, WS, "sparkjob", "hdi_sales_summary", changes.fingerprint(run2)) == (None, None)
    at = datetime(2026, 12, 7, 9, 0, tzinfo=timezone.utc)
    e = changes.add(tmp_path, workspace=WS.upper(), kind="sparkjob", item="hdi_sales_summary", by="  bhavana.p ",
                    reason="Re-ran the job by hand with a new output folder,   because it never overwrites.", current=changes.fingerprint(run2),
                    diffs=changes.differences(gen, run2), now=at)
    assert (e["by"], e["at"], e["workspace"]) == ("bhavana.p", "2026-12-07T09:00:00Z", WS)
    assert "  " not in e["reason"] and e["differences"]
    exact, earlier = changes.find(tmp_path, WS, "sparkjob", "HDI_SALES_SUMMARY", changes.fingerprint(run2))
    assert exact is not None and earlier is None
    exact, earlier = changes.find(tmp_path, WS, "sparkjob", "hdi_sales_summary", changes.fingerprint(run3))  # changed again
    assert exact is None and earlier["reason"].startswith("Re-ran")
    assert changes.find(tmp_path, "another-workspace", "sparkjob", "hdi_sales_summary", changes.fingerprint(run2)) == (None, None)


@pytest.mark.parametrize("by,reason,diffs,why", [
    ("", "a good long reason", ["x"], "who"),
    ("bhavana.p", "short", ["x"], "sentence"),
    ("bhavana.p", "x" * 501, ["x"], "under"),
    ("bhavana.p", "a good long reason", [], "no change to explain"),
])
def test_a_reason_needs_a_name_a_sentence_and_a_real_difference(tmp_path, by, reason, diffs, why):
    with pytest.raises(changes.ChangeNoteError, match=why):
        changes.add(tmp_path, workspace=WS, kind="sparkjob", item="i", by=by, reason=reason, current="f", diffs=diffs)
    assert changes.load(tmp_path) == []


def _check(result, required, stage=Stage.runtime, id_="runtime.execution"):
    return CheckResult(id=id_, category=Category.deployment, stage=stage, result=result, summary="s", required=required)


def test_an_explained_change_does_not_block_the_verdict_an_unexplained_one_does():
    runtime_ok = _check(R.PASS, True)
    explained = [runtime_ok, _check(R.FAIL, False, Stage.deployment, "deployment.item_definition_matches")]
    comp = ComponentComparison(id="sparkjob:hdi_sales_summary", kind="sparkjob", status=S.transformed, note="deployed item changed in Fabric (explained)")
    assert overall(explained, [comp], {"static", "api", "deployment", "runtime"})[0] == "MIGRATION_VERIFIED"
    unexplained = [runtime_ok, _check(R.FAIL, True, Stage.deployment, "deployment.item_definition_matches")]
    comp = ComponentComparison(id="sparkjob:hdi_sales_summary", kind="sparkjob", status=S.altered, note="deployed item differs from the generated file")
    assert overall(unexplained, [comp], {"static", "api", "deployment", "runtime"})[0] == "FAILED"


# ---- a data flow translated to a notebook is converted (2026-12-07) -------------------------------------------------------------------


def _dataflow_manifest(*, artifact="fabric_notebook", generation="generated", used_by=("PL_DataFlow_Test/Run_DF",)):
    from adf2fabric.project.workloads import (Classification, CodeSource, CodeStatus, ExecutionEnvironment, GenerationEvidence, GeneratedArtifact,
                                              WorkloadEntry, WorkloadKind, WorkloadManifest)

    w = WorkloadEntry(id="adf_dataflow:df_sales_by_product", kind=WorkloadKind.adf_dataflow, name="DF_Sales_By_Product", source_item="DF_Sales_By_Product",
                      used_by=list(used_by), environment=ExecutionEnvironment(platform="adf_dataflow"),
                      code=CodeSource(status=CodeStatus.in_project, location="dataflow/DF_Sales_By_Product.json"),
                      classification=Classification.convertible_with_changes,
                      artifact=GeneratedArtifact(kind=artifact, display_name="DF_Sales_By_Product" if artifact != "none" else None),
                      generation=GenerationEvidence(status=generation))
    now = datetime(2026, 12, 7, tzinfo=timezone.utc)
    return WorkloadManifest(project_id="p", source_commit_sha="x", created_at=now, updated_at=now, workloads=[w])


def test_a_data_flow_with_a_generated_notebook_is_converted_not_unverified():
    from adf2fabric.agent.validation.static import dataflow_component

    status, note = dataflow_component("df_sales_by_product", _dataflow_manifest())  # the name matches in any case
    assert status is S.transformed
    assert note.startswith("converted to the Fabric notebook 'DF_Sales_By_Product'") and "PL_DataFlow_Test" in note and "runtime stage" in note


@pytest.mark.parametrize("kw", [dict(artifact="none", generation="not_generated"), dict(generation="not_generated"), dict(used_by=())])
def test_a_data_flow_with_no_notebook_a_pipeline_runs_is_not_converted_yet(kw):
    from adf2fabric.agent.validation.static import dataflow_component

    status, note = dataflow_component("DF_Sales_By_Product", _dataflow_manifest(**kw))
    assert status is S.unverified and note.startswith("not converted yet")
    assert dataflow_component("DF_Sales_By_Product", None)[0] is S.unverified  # no workload record at all
    assert dataflow_component("Another_Flow", _dataflow_manifest())[0] is S.unverified  # another data flow's notebook does not count
