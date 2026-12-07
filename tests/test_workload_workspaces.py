"""Generated notebooks and Spark job definitions in more than one Fabric workspace (2026-12-07).

Found with the workspaces ``test_Adf`` and ``tra``: code deployed to a second workspace kept reading the first workspace's lakehouse
(only id-form OneLake paths were re-pointed, Spark job definitions never were, and a lakehouse of another workspace was accepted), and an
approval given once counted for every workspace although each gets its own copy of the code. Real code only (no stand-ins); creating items
in Fabric is checked live.
"""

from __future__ import annotations

from datetime import datetime, timezone

from adf2fabric.agent.workloads import lifecycle, retarget
from adf2fabric.project.workloads import approved_for
from tests.test_workloads import _w, generated  # noqa: F401 - the generated-estate fixture

WS1, WS2 = "aaaaaaaa-1111-4111-8111-aaaaaaaaaaaa", "cccccccc-2222-4222-8222-cccccccccccc"
LH1, LH2 = "bbbbbbbb-1111-4111-8111-bbbbbbbbbbbb", "dddddddd-2222-4222-8222-dddddddddddd"
T2 = retarget.Target(WS2, "tra", LH2, "migrationcontainer")
NOW = datetime(2026, 12, 7, tzinfo=timezone.utc)


def test_paths_by_name_and_by_id_are_pointed_at_the_target_lakehouse():
    by_name = "abfss://adf-fabric-test1@onelake.dfs.fabric.microsoft.com/migrationcontainer.Lakehouse/Files/migrationcontainer/emp.csv"
    by_id = f"https://onelake.dfs.fabric.microsoft.com/{WS1}/{LH1}/Files/migrationcontainer/out"
    out = retarget.text(f"a = '{by_name}'\nb = '{by_id}'", T2)
    assert f"abfss://{WS2}@onelake.dfs.fabric.microsoft.com/{LH2}/Files/migrationcontainer/emp.csv" in out
    assert f"https://onelake.dfs.fabric.microsoft.com/{WS2}/{LH2}/Files/migrationcontainer/out" in out
    assert "adf-fabric-test1" not in out and WS1 not in out
    # already the target's lakehouse, by name or by id: left exactly as written
    own = f"x = 'abfss://tra@onelake.dfs.fabric.microsoft.com/migrationcontainer.Lakehouse/Files/a' + 'abfss://{WS2}@onelake.dfs.fabric.microsoft.com/{LH2}/Files/b'"
    assert retarget.text(own, T2) == own and retarget.foreign(own, T2) == []
    # not a lakehouse (a warehouse path): never touched
    wh = "abfss://adf-fabric-test1@onelake.dfs.fabric.microsoft.com/sales.Warehouse/Tables/dbo/t"
    assert retarget.text(wh, T2) == wh and retarget.references(wh) == []


def test_a_spark_job_definition_is_pointed_at_the_target_lakehouse_with_its_default_lakehouse():
    props = {"executableFile": f"abfss://{WS1}@onelake.dfs.fabric.microsoft.com/{LH1}/Files/migrationcontainer/s/job.py",
             "commandLineArguments": f"abfss://{WS1}@onelake.dfs.fabric.microsoft.com/{LH1}/Files/migrationcontainer/in.csv 100",
             "defaultLakehouseArtifactId": LH1, "language": "Python", "mainClass": ""}
    out = retarget.sjd(props, T2)
    assert out["executableFile"].startswith(f"abfss://{WS2}@onelake.dfs.fabric.microsoft.com/{LH2}/Files/migrationcontainer/s/job.py")
    assert out["commandLineArguments"].endswith("/Files/migrationcontainer/in.csv 100") and WS1 not in out["commandLineArguments"]
    assert out["defaultLakehouseArtifactId"] == LH2 and retarget.sjd_needs_lakehouse(props)
    # the 2026-12-07 mistake: the right workspace, another workspace's lakehouse. The paths and the default lakehouse are corrected
    mixed = dict(props, executableFile=props["executableFile"].replace(WS1, WS2))
    assert LH1 not in str(retarget.sjd(mixed, T2))
    assert retarget.sjd(retarget.sjd(props, T2), T2) == retarget.sjd(props, T2)  # pointing it again changes nothing


def test_an_approval_belongs_to_a_workspace(generated):  # noqa: F811
    store, pid = generated
    w = _w(store.load_workload_manifest(pid), "nb_clean")
    assert not approved_for(w, WS1)
    lifecycle.approve(store, pid, w.id, by="Pat", now=NOW, workspace=WS1)
    w = _w(store.load_workload_manifest(pid), w.id)
    assert approved_for(w, WS1) and not approved_for(w, WS2) and w.approval.status == "approved"
    assert w.id not in {x.id for x in lifecycle.notebooks_to_create(store, pid, WS2)}  # not approved there: Deploy does not create it
    assert w.id in {x.id for x in lifecycle.notebooks_to_create(store, pid, WS1)}
    lifecycle.approve(store, pid, w.id, by="Sam", now=NOW, workspace=WS2)
    w = _w(store.load_workload_manifest(pid), w.id)
    assert approved_for(w, WS2) and w.workspace_approvals[WS2].by == "Sam"
    lifecycle.approve(store, pid, w.id, by="Sam", approve=False, now=NOW, workspace=WS2)  # a rejection for one workspace only
    w = _w(store.load_workload_manifest(pid), w.id)
    assert not approved_for(w, WS2) and approved_for(w, WS1) and w.approval.status == "approved"


def test_an_approval_given_before_workspaces_counted_covers_where_it_is_and_the_first_workspace(generated):  # noqa: F811
    store, pid = generated
    w = _w(store.load_workload_manifest(pid), "nb_clean")
    lifecycle.approve(store, pid, w.id, by="Pat", now=NOW)  # no workspace named, as before 2026-12-07
    w = _w(store.load_workload_manifest(pid), w.id)
    assert approved_for(w, WS1) and approved_for(w, WS2)  # nowhere yet: it counts for the first workspace it goes to
    m = store.load_workload_manifest(pid)
    _w(m, w.id).artifact.fabric_item_ids[WS1] = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"  # it was deployed to WS1
    store.save_workload_manifest(pid, m)
    w = _w(store.load_workload_manifest(pid), w.id)
    assert approved_for(w, WS1) and not approved_for(w, WS2)  # a second workspace needs its own approval
    assert approved_for(w, None)  # without a workspace, the item's approval decides
