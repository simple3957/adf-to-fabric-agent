"""ADF change data capture resources: recognised, described, and converted to a Fabric Copy job (CDC mode) for the documented case.

The real resource (tests/fixtures/adf_cdc, read from the live factory on 2026-11-19 with its ids removed) uses the REST API's
PascalCase keys; the older example below uses camelCase. Both must be read."""

from __future__ import annotations

import copy
import json
from pathlib import Path

from adf2fabric.agent.conversion import ConversionAgent, ConversionRequest
from adf2fabric.agent.conversion import compatibility as compat
from adf2fabric.agent.discovery.adf_semantic import AdfSemanticDiscoverer, AdfSemanticDiscoveryRequest, parser
from adf2fabric.agent.discovery.repository.artifacts import _ADF_DIR_KIND, _kind_from_type
from adf2fabric.project.discovery import AdfArtifactKind
from tests.test_adf_semantic_discovery import _make_project
from tests.test_conversion_agent import FILES

CDC = {
    "name": "CDC_Orders",
    "type": "Microsoft.DataFactory/factories/adfcdcs",
    "properties": {
        "description": "orders",
        "status": "Running",
        "policy": {"mode": "Microbatch", "recurrence": {"frequency": "Minute", "interval": 15}},
        "sourceConnectionsInfo": [{
            "connection": {"linkedService": {"referenceName": "LS_SQL", "type": "LinkedServiceReference"},
                           "linkedServiceType": "AzureSqlDatabase", "type": "linkedservicetype"},
            "sourceEntities": [{"name": "dbo.Orders", "properties": {}}, {"name": "dbo.Customers", "properties": {}}]}],
        "targetConnectionsInfo": [{
            "connection": {"linkedService": {"referenceName": "LS_LAKE", "type": "LinkedServiceReference"},
                           "linkedServiceType": "AzureBlobFS", "type": "linkedservicetype"},
            "targetEntities": [{"name": "orders", "properties": {}}],
            "dataMapperMappings": [{"sourceEntityName": "dbo.Orders", "targetEntityName": "orders"},
                                   {"sourceEntityName": "dbo.Customers", "targetEntityName": "customers"}]}],
    },
}


def test_the_artifact_kind_is_recognised_by_its_arm_type_and_by_the_intake_folder_name():
    assert _kind_from_type("Microsoft.DataFactory/factories/adfcdcs") == AdfArtifactKind.change_data_capture
    assert _ADF_DIR_KIND["changedatacapture"] == AdfArtifactKind.change_data_capture


def test_parser_describes_the_resource_without_inventing_anything():
    c = parser.parse_change_data_capture(CDC, "changeDataCapture/CDC_Orders.json")
    assert (c.name, c.status, c.mode, c.frequency, c.interval) == ("CDC_Orders", "Running", "Microbatch", "Minute", 15)
    assert c.source_linked_services == ["LS_SQL"] and c.target_linked_services == ["LS_LAKE"]
    assert c.source_tables == ["dbo.Customers", "dbo.Orders"] and c.target_tables == ["orders"] and c.mapping_count == 2
    empty = parser.parse_change_data_capture({"name": "X", "properties": {}}, "p")
    assert empty.source_tables == [] and empty.mode is None and empty.mapping_count == 0


def _project(tmp_path):
    files = dict(FILES)
    files["changeDataCapture/CDC_Orders.json"] = CDC
    store, pid = _make_project(tmp_path, files)
    result = AdfSemanticDiscoverer(store).run(AdfSemanticDiscoveryRequest(project_name="test-proj"))
    return store, pid, result.discovery


def test_semantic_discovery_records_cdc_resources_and_does_not_count_them_as_pipelines(tmp_path):
    _, _, d = _project(tmp_path)
    assert [c.name for c in d.change_data_captures] == ["CDC_Orders"]
    assert d.pipeline_count == 2 and d.failed_count == 0


def test_scan_reports_the_copy_job_path_for_each_cdc_resource_even_when_pipelines_are_filtered(tmp_path):
    _, _, d = _project(tmp_path)
    (f,) = [x for x in compat.scan(d, {"PL_Main"}) if x.id == "artifact.adf_cdc"]
    assert f.subject == "CDC_Orders" and f.status == "replaced" and f.kind == "artifact" and not f.emitted
    assert "Copy jobs" in f.summary and "2 table(s)" in f.summary and "LS_SQL" in f.summary and "dbo.Orders" in f.summary
    assert any("Copy job" in a for a in f.alternatives) and f.source_url.startswith("https://learn.microsoft.com/")


def test_the_conversion_report_lists_it_and_the_estate_still_converts(tmp_path):
    store, pid, _ = _project(tmp_path)
    r = ConversionAgent(store).run(ConversionRequest(project_name="test-proj"))
    assert r.success and any(f.id == "artifact.adf_cdc" for f in r.conversion.compatibility)
    text = (store.conversion_dir(pid) / "conversion-report.md").read_text(encoding="utf-8")
    assert "## Compatibility findings" in text and "`CDC_Orders`" in text and "Copy job" in text


def test_no_cdc_means_no_finding(tmp_path):
    store, pid = _make_project(tmp_path, dict(FILES))
    d = AdfSemanticDiscoverer(store).run(AdfSemanticDiscoveryRequest(project_name="test-proj")).discovery
    assert d.change_data_captures == [] and not [f for f in compat.scan(d) if f.kind == "artifact"]


# --- the real resource -> Copy job --------------------------------------------------------------------------------------------------

LIVE = json.loads((Path(__file__).parent / "fixtures" / "adf_cdc" / "zzcdctestadf.json").read_text(encoding="utf-8"))
LS_CDC = {"name": "LS_zz_cdc_sql", "properties": {"type": "AzureSqlDatabase", "typeProperties": {
    "server": "example-server.database.windows.net", "database": "cdc_db", "authenticationType": "SystemAssignedManagedIdentity"}}}


def _target(c: dict) -> list:
    return c["properties"]["TargetConnectionsInfo"][0]["TargetEntities"][0]["properties"]["dslConnectorProperties"]


def _convert(tmp_path, cdc: dict, ls: dict = LS_CDC):
    files = dict(FILES)
    files["changeDataCapture/zzcdctestadf.json"] = cdc
    files["linkedService/LS_zz_cdc_sql.json"] = ls
    store, pid = _make_project(tmp_path, files)
    AdfSemanticDiscoverer(store).run(AdfSemanticDiscoveryRequest(project_name="test-proj"))
    r = ConversionAgent(store).run(ConversionRequest(project_name="test-proj"))
    assert r.success
    (note,) = r.conversion.copy_jobs
    content = None
    if note.file:
        content = json.loads((store.conversion_dir(pid) / note.file).read_text(encoding="utf-8"))
    return store, pid, r.conversion, note, content


def test_the_real_resource_is_read_with_its_pascal_case_keys():
    c = parser.parse_change_data_capture(LIVE, "changeDataCapture/zzcdctestadf.json")
    assert (c.mode, c.frequency, c.interval, c.skip_initial_load) == ("Microbatch", "Minute", 15, False)
    assert c.source_linked_services == ["LS_zz_cdc_sql"] and c.source_types == ["AzureSqlDatabase"] == c.target_types
    (m,) = c.mappings
    assert (m.source_schema, m.source_table, m.target_schema, m.target_table) == ("dbo", "zz_cdc_test", "dbo", "zz_cdc_target_adf")
    assert m.keys == ["id"] and m.native_cdc and m.net_changes and m.column_mappings == 0
    # the entity's own settings win over the connection's (the connection says deletable/updateable/upsertable false)
    assert (m.insert, m.update, m.upsert, m.delete) == (True, True, True, True)


def test_it_becomes_a_copy_job_in_cdc_mode_merging_by_the_same_keys(tmp_path):
    store, pid, conv, note, content = _convert(tmp_path, LIVE)
    assert note.status == "generated" and note.copy_job == "zzcdctestadf" and note.schedule_minutes == 15
    # ADF's batch interval becomes a Copy job schedule, always created disabled (a person enables it at cutover)
    cfg = note.schedule["configuration"]
    assert note.schedule["enabled"] is False and (cfg["type"], cfg["interval"], cfg["localTimeZoneId"]) == ("Cron", 15, "UTC")
    assert cfg["endDateTime"] > cfg["startDateTime"] and any("stop the ADF CDC resource" in s for s in note.steps)
    props = content["properties"]
    assert props["jobMode"] == "CDC"
    for side in ("source", "destination"):
        cs = props[side]["connectionSettings"]
        assert props[side]["type"] == "AzureSqlTable" and cs["type"] == "AzureSqlDatabase"
        assert cs["typeProperties"] == {"database": "cdc_db"} and cs["externalReferences"] == {"connection": "<connection:LS_zz_cdc_sql>"}
    (a,) = content["activities"]
    src, dst = a["properties"]["source"], a["properties"]["destination"]
    assert src["datasetSettings"] == {"schema": "dbo", "table": "zz_cdc_test"}
    assert src["changeDataSettings"] == {"readMethod": "SnapshotPlusIncremental"}
    assert dst["datasetSettings"] == {"schema": "dbo", "table": "zz_cdc_target_adf"}
    assert dst["writeBehavior"] == "Upsert" and dst["upsertSettings"]["keys"] == ["id"]
    # the connection is a prerequisite of the conversion, needed by the Copy job
    (q,) = [q for q in conv.connections if q.name == "LS_zz_cdc_sql"]
    assert "Copy job 'zzcdctestadf'" in q.needed_by and not q.bound
    # the same output every time (activity ids are derived, not random)
    r = ConversionAgent(store).run(ConversionRequest(project_name="test-proj"))
    assert r.success and json.loads((store.conversion_dir(pid) / note.file).read_text(encoding="utf-8")) == content
    (f,) = [f for f in conv.compatibility if f.id == "artifact.adf_cdc"]
    assert "Copy job: generated" in f.summary


def test_skip_initial_load_is_reported_as_a_difference_not_hidden(tmp_path):
    c = copy.deepcopy(LIVE)
    for p in c["properties"]["SourceConnectionsInfo"][0]["Connection"]["commonDslConnectorProperties"]:
        if p["name"] == "skipInitialLoad":
            p["value"] = True
    _, _, _, note, content = _convert(tmp_path, c)
    assert note.status == "generated_with_differences" and content is not None
    assert any("always copies a full snapshot" in d for d in note.differences)


def test_a_target_that_keeps_deleted_rows_is_not_generated(tmp_path):
    c = copy.deepcopy(LIVE)
    for p in _target(c):
        if p["name"] == "deletable":
            p["value"] = False
    _, _, _, note, content = _convert(tmp_path, c)
    assert note.status == "manual" and content is None and note.file is None
    assert any("replicates deleted rows" in r for r in note.reasons)


def test_a_source_without_native_cdc_or_a_target_without_keys_is_not_generated(tmp_path):
    c = copy.deepcopy(LIVE)
    for p in c["properties"]["SourceConnectionsInfo"][0]["SourceEntities"][0]["properties"]["dslConnectorProperties"]:
        if p["name"] == "enableNativeCdc":
            p["value"] = False
    props = _target(c)
    props[:] = [p for p in props if p["name"] != "keys"]
    _, _, conv, note, _ = _convert(tmp_path, c)
    assert note.status == "manual"
    assert any("does not read native CDC" in r for r in note.reasons) and any("no key columns" in r for r in note.reasons)
    (f,) = [f for f in conv.compatibility if f.id == "artifact.adf_cdc"]
    assert "Copy job: not generated" in f.summary


def test_a_store_outside_the_documented_example_is_listed_for_a_person(tmp_path):
    files = dict(FILES)
    files["changeDataCapture/CDC_Orders.json"] = CDC  # SQL -> ADLS Gen2 (AzureBlobFS)
    store, pid = _make_project(tmp_path, files)
    AdfSemanticDiscoverer(store).run(AdfSemanticDiscoveryRequest(project_name="test-proj"))
    r = ConversionAgent(store).run(ConversionRequest(project_name="test-proj"))
    (note,) = r.conversion.copy_jobs
    assert note.status == "manual" and any("AzureBlobFS" in x for x in note.reasons)
    assert not (store.conversion_dir(pid) / "copy-jobs" / "CDC_Orders.CopyJob").exists()


def test_a_database_the_linked_service_does_not_state_becomes_a_placeholder(tmp_path):
    ls = copy.deepcopy(LS_CDC)
    del ls["properties"]["typeProperties"]["database"]
    _, _, conv, _, content = _convert(tmp_path, LIVE, ls)
    assert content["properties"]["source"]["connectionSettings"]["typeProperties"] == {"database": "<database:LS_zz_cdc_sql>"}
    assert any(q.name == "database:LS_zz_cdc_sql" for q in conv.workspace_items)
