"""Which Entra tenant each linked service's data source is in, found from evidence instead of one assumed answer (2026-11-27).

The pure parts run here on real models and the real parser; the Azure reads (az account list, Resource Graph) were checked live
on the sample project (Fabric in one tenant; the factory, its Databricks workspace and its SQL server in another)."""

from __future__ import annotations

from adf2fabric.agent.consultation import brief as B
from adf2fabric.agent.discovery.adf_semantic.parser import parse_linked_service
from adf2fabric.connections import tenancy as T
from tests.test_adf_semantic_discovery import _make_project
from tests.test_conversion_agent import FILES

FAB = "11111111-1111-1111-1111-111111111111"  # placeholders, never real tenants
SRC = "22222222-2222-2222-2222-222222222222"
SUB = "33333333-3333-3333-3333-333333333333"


def _ls(name: str, type_: str, tp: dict) -> object:
    return parse_linked_service({"name": name, "properties": {"type": type_, "typeProperties": tp}}, f"linkedService/{name}.json")


def test_the_parser_keeps_a_stated_tenant_but_never_an_expression():
    assert _ls("A", "AzureBlobFS", {"url": "https://acct.dfs.core.windows.net", "tenant": "contoso.onmicrosoft.com"}).connection.tenant == "contoso.onmicrosoft.com"
    assert _ls("B", "AzureBlobFS", {"url": "https://acct.dfs.core.windows.net", "tenant": "@linkedService().t"}).connection.tenant is None
    assert _ls("C", "AzureBlobFS", {"url": "https://acct.dfs.core.windows.net"}).connection.tenant is None


def test_each_linked_service_says_which_resource_it_points_at():
    storage = T.place(_ls("S", "AzureBlobFS", {"url": "https://storagebrr.dfs.core.windows.net/"}))
    assert (storage.resource_type, storage.resource_name) == ("microsoft.storage/storageaccounts", "storagebrr")
    sql = T.place(_ls("Q", "AzureSqlDatabase", {"server": "srv1.database.windows.net", "database": "db", "authenticationType": "SystemAssignedManagedIdentity"}))
    assert (sql.resource_type, sql.resource_name, sql.managed_identity) == ("microsoft.sql/servers", "srv1", True)
    syn = T.place(_ls("Y", "AzureSqlDW", {"server": "ws1-ondemand.sql.azuresynapse.net"}))
    assert (syn.resource_type, syn.resource_name) == ("microsoft.synapse/workspaces", "ws1")
    dbx = T.place(_ls("D", "AzureDatabricks", {"domain": "https://adb-1.azuredatabricks.net",
                                              "workspaceResourceId": f"/subscriptions/{SUB}/resourceGroups/rg/providers/Microsoft.Databricks/workspaces/w"}))
    assert dbx.subscription == SUB and dbx.resource_type is None


def test_a_name_that_could_break_the_query_is_never_put_in_it():
    bad = T.Place("X", "microsoft.storage/storageaccounts", "a' or 1==1")
    good = T.Place("G", "microsoft.sql/servers", "srv1")
    q = T.graph_query([bad, good])
    assert q == "resources | where (type =~ 'microsoft.sql/servers' and name =~ 'srv1') | project name, type, subscriptionId"
    assert T.graph_query([bad]) is None


def test_the_strongest_evidence_decides_and_nothing_is_guessed():
    places = [T.Place("Stated", stated=SRC), T.Place("Domain", stated="contoso.onmicrosoft.com"), T.Place("Zero", stated="00000000-0000-0000-0000-000000000000"),
              T.Place("Rid", subscription=SUB), T.Place("Found", "microsoft.storage/storageaccounts", "acct"),
              T.Place("Mi", "microsoft.sql/servers", "srv", managed_identity=True), T.Place("Nothing"),
              T.Place("Lost", "microsoft.keyvault/vaults", "kv1")]
    got = {e.linked_service: e for e in T.decide(places, fabric_tenant=FAB, factory_tenant=SRC, sub_tenant={SUB: FAB},
                                                 found={"Found": SUB}, domains={"contoso.onmicrosoft.com": FAB})}
    assert (got["Stated"].relation, got["Stated"].evidence) == ("different", "stated")
    assert (got["Domain"].relation, got["Domain"].evidence) == ("same", "stated")
    assert got["Zero"].relation == "unknown"  # the all-zero GUID is a placeholder, not a tenant
    assert (got["Rid"].relation, got["Rid"].evidence) == ("same", "resource id")
    assert (got["Found"].relation, got["Found"].evidence) == ("same", "found in Azure")
    assert (got["Mi"].relation, got["Mi"].evidence) == ("different", "managed identity")
    assert got["Nothing"].relation == "unknown" and got["Lost"].relation == "unknown" and "not found" in got["Lost"].detail
    failed = T.decide([T.Place("Lost", "microsoft.keyvault/vaults", "kv1")], fabric_tenant=FAB, factory_tenant=None, sub_tenant={},
                      found={}, domains={}, searched=False)
    assert "could not be looked up" in failed[0].detail  # a failed search is never worded as "not there"
    blind = T.decide([T.Place("Stated", stated=SRC)], fabric_tenant=None, factory_tenant=None, sub_tenant={}, found={}, domains={})
    assert blind[0].tenant == SRC and blind[0].relation == "unknown"  # Fabric's tenant unknown: no comparison is claimed


def test_the_consult_step_asks_only_about_what_was_not_found(tmp_path):
    store, pid = _make_project(tmp_path, dict(FILES))
    from adf2fabric.agent.discovery.adf_semantic import AdfSemanticDiscoverer, AdfSemanticDiscoveryRequest

    AdfSemanticDiscoverer(store).run(AdfSemanticDiscoveryRequest(project_name="test-proj"))
    assert B.read_facts(store, pid).tenancy is None  # never looked up: the question has no recommendation
    entries = [T.Entry("LS_A", SRC, "different", "stated", needed=True), T.Entry("LS_B", FAB, "same", "resource id", needed=True),
               T.Entry("LS_Old", None, "unknown", "none", needed=False)]  # needs no Fabric connection: not asked about
    T.save(store, pid, T.Record(FAB, SRC, entries))
    f = B.read_facts(store, pid)
    assert f.tenancy == {"same": ["LS_B"], "different": ["LS_A"], "unknown": []}
    r = next(r for r in B.resolve(f, {}) if r.q.id == "connections.tenancy")
    assert (r.value, r.source) == ("different", "config") and "LS_A" in r.rec.reason
    s = B.settings_from(f, B.resolve(f, {}))
    assert s.cross_tenant and s.cross_tenant_services == ["LS_A"]
    T.save(store, pid, T.Record(FAB, SRC, entries + [T.Entry("LS_C", None, "unknown", "none", needed=True)]))
    f2 = B.read_facts(store, pid)
    r2 = next(r for r in B.resolve(f2, {}) if r.q.id == "connections.tenancy")
    assert (r2.value, r2.source) == ("different", "recommendation") and "LS_C" in r2.rec.reason  # the unknown one is named
    assert B.settings_from(f2, B.resolve(f2, {})).tenant_unknown_services == ["LS_C"]
