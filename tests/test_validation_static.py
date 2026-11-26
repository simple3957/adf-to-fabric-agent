

def test_change_data_capture_files_are_part_of_the_source_scan(tmp_path):
    """Intake retrieves change data capture resources; the validator did not scan their folder, so the manifest check reported the file
    'listed but absent' (live factory, 2026-11-24)."""
    import json as _json

    from adf2fabric.agent.validation.views import scan_source

    for folder, name in (("pipeline", "PL_A"), ("changeDataCapture", "cdc1")):
        (tmp_path / folder).mkdir()
        (tmp_path / folder / f"{name}.json").write_text(_json.dumps({"name": name, "properties": {}}), encoding="utf-8")
    scan = scan_source(tmp_path)
    assert {(f.kind, f.path) for f in scan.files} == {("pipeline", "pipeline/PL_A.json"), ("change_data_capture", "changeDataCapture/cdc1.json")}
