"""Filling open ids from what is already in Fabric (project/autoresolve.py, 2026-11-23). ``match`` is the whole decision; its inputs here
are Fabric's own response shapes (List Items, List Connections) for a workspace, so the tests run the real code without reading Fabric.
The read and the write are checked live on the test workspace (see docs/conversion.md)."""
from __future__ import annotations

from adf2fabric.agent.conversion.context import Resolutions
from adf2fabric.project.autoresolve import match
from tests.conversion_support import convert_one, find, linked_service
from tests.test_parser_pipelines import act, pipe, ref

NB = "11111111-1111-1111-1111-111111111111"
NB2 = "22222222-2222-2222-2222-222222222222"
CON = "33333333-3333-3333-3333-333333333333"
CON2 = "44444444-4444-4444-4444-444444444444"


def item(kind, name, item_type):
    return {"key": f"{kind}:{name}", "kind": kind, "name": name, "item_type": item_type}


def conn(cid, ctype, path, name="c"):
    return {"id": cid, "displayName": name, "connectionDetails": {"type": ctype, "path": path}}


def test_an_item_the_tool_created_is_bound_by_its_recorded_id_even_when_another_has_the_same_name():
    items = {"Notebook": [{"id": NB, "displayName": "orders_etl"}, {"id": NB2, "displayName": "orders_etl"}]}
    out = match([item("notebook", "orders_etl", "Notebook")], items, [], {"notebook:orders_etl": NB2}, {"notebook:orders_etl"}, {})
    assert [(f.key, f.value) for f in out.filled] == [("notebook:orders_etl", NB2)] and "created by this tool" in out.filled[0].how


def test_a_recorded_id_that_is_gone_from_the_workspace_is_not_used():
    out = match([item("sparkjob", "hdi_sales", "SparkJobDefinition")], {"SparkJobDefinition": []}, [], {"sparkjob:hdi_sales": NB},
                {"sparkjob:hdi_sales"}, {})
    assert not out.filled and "Deploy creates it" in out.left[0]["why"]


def test_a_generated_notebook_is_never_bound_by_name_alone():
    """A same-name notebook may hold other code: the Deploy step's Check / Bind compares the code and a person accepts it."""
    out = match([item("notebook", "orders_etl", "Notebook")], {"Notebook": [{"id": NB, "displayName": "orders_etl"}]}, [], {},
                {"notebook:orders_etl"}, {})
    assert not out.filled and "code is compared" in out.left[0]["why"]


def test_an_item_the_tool_does_not_generate_is_bound_only_when_exactly_one_has_its_name():
    one = match([item("lakehouse", "LH_Sales", "Lakehouse")], {"Lakehouse": [{"id": NB, "displayName": "lh_sales"}]}, [], {}, set(), {})
    assert one.filled[0].value == NB
    two = match([item("lakehouse", "LH_Sales", "Lakehouse")],
                {"Lakehouse": [{"id": NB, "displayName": "LH_Sales"}, {"id": NB2, "displayName": "LH_Sales"}]}, [], {}, set(), {})
    none = match([item("lakehouse", "LH_Sales", "Lakehouse")], {"Lakehouse": []}, [], {}, set(), {})
    assert not two.filled and "2 Fabric lakehouses" in two.left[0]["why"]
    assert not none.filled and "no Fabric lakehouse" in none.left[0]["why"]


def test_invoke_pipeline_connection_only_when_there_is_exactly_one():
    want = {"key": "connection:invoke-pipeline", "kind": "connection", "name": "invoke-pipeline", "item_type": "Connection"}
    out = match([want], {}, [conn(CON, "FabricDataPipelines", "FabricDataPipelines"), conn(CON2, "SQL", "s;d")], {}, set(), {})
    assert out.filled[0].value == CON
    out = match([want], {}, [conn(CON, "FabricDataPipelines", "x"), conn(CON2, "FabricDataPipelines", "y")], {}, set(), {})
    assert not out.filled and out.left[0]["why"].startswith("2 ")


def test_a_web_activity_connection_is_the_webforpipeline_one_with_the_same_host():
    """Only a WebForPipeline connection runs a Web activity (live 2026-11-19); a Web or REST connection to the same host is not it."""
    want = {"key": "connection:web:api.example.com", "kind": "connection", "name": "web:api.example.com", "item_type": "Connection"}
    conns = [conn(CON, "RestService", "https://api.example.com"), conn(CON2, "WebForPipeline", "https://API.example.com/"),
             conn(NB, "WebForPipeline", "https://other.example.com")]
    out = match([want], {}, conns, {}, set(), {})
    assert [f.value for f in out.filled] == [CON2]


def test_a_sql_pool_connection_is_found_by_its_database():
    want = {"key": "connection:sqlpool:salespool", "kind": "connection", "name": "sqlpool:salespool", "item_type": "Connection"}
    out = match([want], {}, [conn(CON, "SQL", "ws.sql.azuresynapse.net;SalesPool"), conn(CON2, "SQL", "ws.sql.azuresynapse.net;other")],
                {}, set(), {})
    assert [f.value for f in out.filled] == [CON]


def test_a_script_database_is_read_from_the_bound_sql_connection():
    conns = [conn(CON, "SQL", "srv.database.windows.net;SalesDb", "Sales SQL")]
    out = match([], {}, conns, {}, set(), {"LS_Sql": CON, "LS_Other": None})
    assert [(f.type, f.key, f.value) for f in out.filled] == [("ConfigValue", "database:LS_Sql", "SalesDb")]
    assert out.left == [{"key": "database:LS_Other", "why": "linked service 'LS_Other' has no Fabric connection bound yet (Connect step)"}]


def test_config_values_are_plain_names_only():
    r = Resolutions([{"type": "ConfigValue", "key": "database:LS_Sql", "value": "SalesDb"},
                     {"type": "ConfigValue", "key": "database:LS_Bad", "value": "x;Password=y"}])
    assert r.values == {"database:ls_sql": "SalesDb"} and len(r.problems) == 1


def _script(resolutions=None, tp=None):
    s = act("Run_Script", "Script", {"scripts": [{"type": "Query", "text": "select 1"}]}, linkedServiceName=ref("LinkedService", "LS_Sql"))
    lss = [linked_service("LS_Sql", "AzureSqlDatabase", tp or {"connectionString": "Server=s;Database=hidden"})]
    _, content = convert_one(pipe(s), linked_services=lss, resolutions=resolutions)
    return find(content, "Run_Script")["typeProperties"]["database"]


def test_script_database_comes_from_the_connection_then_the_linked_service_then_a_person():
    assert _script([{"type": "ConfigValue", "key": "database:LS_Sql", "value": "SalesDb"}]) == "SalesDb"
    assert _script(tp={"server": "s.database.windows.net", "database": "StatedDb"}) == "StatedDb"
    assert _script() == "<database:LS_Sql>"  # a connection string is still never read


def test_a_child_pipeline_already_in_the_workspace_is_bound_by_its_name():
    """2026-11-25: PL_Rig_Orchestrator read 'not ready to run' only because its child's id is filled in by Deploy."""
    want = {"key": "pipeline:PL_Child", "kind": "pipeline", "name": "PL_Child", "item_type": "DataPipeline"}
    out = match([want], {"DataPipeline": [{"id": NB, "displayName": "PL_Child"}, {"id": NB2, "displayName": "PL_Other"}]}, [], {}, set(), {})
    assert [(f.key, f.value) for f in out.filled] == [("pipeline:PL_Child", NB)]
    out = match([want], {"DataPipeline": []}, [], {}, set(), {})
    assert not out.filled and "Deploy creates it first" in out.left[0]["why"]


def test_a_parent_is_ready_when_its_only_open_id_is_a_child_deploy_fills():
    child = act("Wait1", "Wait", {"waitTimeInSeconds": 1})
    parent = act("Call", "ExecutePipeline", {"pipeline": ref("PipelineReference", "PL_Child"), "waitOnCompletion": True})
    from tests.conversion_support import convert

    out = convert([{"name": "PL_Child", "properties": {"activities": [child]}}, {"name": "PL_Parent", "properties": {"activities": [parent]}}],
                  resolutions=[{"type": "ItemToId", "key": "connection:invoke-pipeline", "value": CON},
                               {"type": "WorkspaceId", "key": "*", "value": NB2}])
    rec, _ = out["PL_Parent"]
    assert any(q.name == "pipeline:PL_Child" and not q.bound for q in rec.prerequisites) and rec.runtime_ready is True
