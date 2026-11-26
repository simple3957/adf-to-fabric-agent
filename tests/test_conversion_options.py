"""Conversion options (agent/assist/options.py, trial.py; 2026-11-23): several ways to write each step of a U-SQL script, SSIS package or
data flow, ranked after a trial in Fabric, a person chooses one, and the translator uses it. These tests run the real translators and the
real ranking; the trial itself runs in Fabric (checked live, docs/workload-migration.md), so here only the notebook it runs is checked."""
from __future__ import annotations

import ast
import json
from pathlib import Path

import pytest

from adf2fabric.agent.assist import options as O
from adf2fabric.agent.assist import script_steps
from adf2fabric.agent.assist import trial as T
from adf2fabric.agent.workloads import ssis, usql

SCRIPT = """DECLARE EXTERNAL @in string = "/in.csv";
@sales = EXTRACT SaleId string, Product string, Amount double FROM @in USING Extractors.Csv(skipFirstNRows: 1);
@big = SELECT Product, Amount FROM @sales WHERE Amount > 10;
@byProduct = SELECT Product, SUM(Amount) AS Total FROM @big GROUP BY Product;
OUTPUT @byProduct TO "/out.csv" USING Outputters.Csv(outputHeader: true);
"""
MODEL_CODE = "df___byProduct = df___big.groupBy('Product').agg(F.sum('Amount').alias('Total'))\n"


def test_each_translator_lists_its_steps_with_their_roles():
    tr = usql.translate(SCRIPT, "abfss://c@a.dfs.core.windows.net/")
    assert [(s.key, s.role) for s in tr.steps] == [("@sales", "source"), ("@big", "transform"), ("@byProduct", "transform"), ("OUTPUT#1", "sink")]
    assert tr.steps[0].schema.startswith("StructType([StructField('SaleId'") and tr.steps[1].rule_code.startswith("df___big = ")
    pkg = ssis.translate((Path(__file__).parent / "fixtures" / "ssis" / "orders_etl.dtsx").read_text(encoding="utf-8-sig"))
    roles = {s.role for s in pkg.steps}
    assert {"source", "transform", "sink"} <= roles and all(s.rule_code for s in pkg.steps if s.role == "transform")


def test_flags_find_what_a_reviewer_must_know():
    assert [f["code"] for f in O.flags("x = df.collect()\n")] == ["driver_collect"]
    assert "python_udf" in [f["code"] for f in O.flags("f = F.udf(lambda v: v)\ndf2 = df.select(f('a'))\n")]
    assert "syntax_error" in [f["code"] for f in O.flags("df2 = (df\n")]
    assert "extra_import" in [f["code"] for f in O.flags("import pandas\n")]
    assert O.flags(MODEL_CODE) == []


def _options(tmp_path):
    O.propose(tmp_path, "usql", "s.usql", SCRIPT, allowed=False, alternatives=False)  # the rules' options only: no model asked
    data = O.load(tmp_path, "usql", "s.usql")
    data["steps"]["@byProduct"]["options"].append({"id": "model-dataframe", "source": "model", "approach": "dataframe", "code": MODEL_CODE,
                                                   "flags": O.flags(MODEL_CODE), "notes": [], "confidence": "high"})
    O._save(tmp_path, "usql", "s.usql", data)
    return data


def test_without_the_model_only_the_rules_options_are_written(tmp_path):
    data = O.propose(tmp_path, "usql", "s.usql", SCRIPT, allowed=False, alternatives=False)
    assert set(data["steps"]) == {"@big", "@byProduct"}  # sources and sinks get no options
    assert [o["id"] for o in data["steps"]["@big"]["options"]] == ["rules"]
    with pytest.raises(O.OptionsError, match="switch it on in Consult"):
        O.propose(tmp_path, "usql", "s.usql", SCRIPT, allowed=False)  # an alternative needs the model


def test_ranking_puts_the_option_with_the_rules_result_first_and_explains_the_others(tmp_path):
    _options(tmp_path)
    trial = {"run": "r1", "at": "now", "steps": {"@byProduct": {"input_error": None, "results": {
        "rules": {"ok": True, "hash": "H", "rows": 5, "seconds": 2.0},
        "model-dataframe": {"ok": True, "hash": "H", "rows": 5, "seconds": 1.0}}}}}
    data = O.record_trial(tmp_path, "usql", "s.usql", trial)
    ranked = data["steps"]["@byProduct"]["ranking"]
    assert [r["id"] for r in ranked] == ["model-dataframe", "rules"]  # same result, faster
    assert ranked[0]["verdict"] == "same result as the rules' result"
    trial["steps"]["@byProduct"]["results"]["model-dataframe"] = {"ok": True, "hash": "OTHER", "rows": 4, "seconds": 0.5}
    ranked = O.record_trial(tmp_path, "usql", "s.usql", trial)["steps"]["@byProduct"]["ranking"]
    assert ranked[0]["id"] == "rules" and ranked[1]["verdict"].startswith("different result")


def test_with_no_rules_version_the_majority_is_the_reference():
    entry = {"options": [{"id": f"model-{a}", "flags": []} for a in ("dataframe", "sql", "literal")],
             "trial": {"results": {"model-dataframe": {"ok": True, "hash": "A", "seconds": 1}, "model-sql": {"ok": True, "hash": "A", "seconds": 2},
                                   "model-literal": {"ok": True, "hash": "B", "seconds": 0.1}}}}
    ranked = O.rank(entry)
    assert [r["id"] for r in ranked][:2] == ["model-dataframe", "model-sql"] and ranked[2]["verdict"].startswith("different result")


def test_a_chosen_option_is_used_by_the_translator_and_marked(tmp_path):
    _options(tmp_path)
    O.record_trial(tmp_path, "usql", "s.usql", {"run": "r1", "steps": {"@byProduct": {"results": {
        "rules": {"ok": True, "hash": "H", "seconds": 2}, "model-dataframe": {"ok": True, "hash": "H", "seconds": 1}}}}})
    O.choose(tmp_path, "usql", "s.usql", SCRIPT, "@byProduct", "model-dataframe", "Asha")
    drafts = script_steps.accepted(tmp_path, "usql", "s.usql", SCRIPT)
    assert drafts["@byProduct"]["over_rules"] is True and drafts["@byProduct"]["accepted_by"] == "Asha"
    tr = usql.translate(SCRIPT, "abfss://c@a.dfs.core.windows.net/", drafts=drafts)
    code = "".join("".join(c["source"]) for c in tr.cells)
    assert "CHOSEN OPTION: statement @byProduct" in code and MODEL_CODE.strip() in code and "@byProduct" in tr.drafted
    O.choose(tmp_path, "usql", "s.usql", SCRIPT, "@byProduct", "rules", "Asha")  # back to the rules
    assert "@byProduct" not in script_steps.accepted(tmp_path, "usql", "s.usql", SCRIPT)


def test_an_option_that_failed_or_differs_cannot_be_chosen(tmp_path):
    _options(tmp_path)
    O.record_trial(tmp_path, "usql", "s.usql", {"run": "r1", "steps": {"@byProduct": {"results": {
        "rules": {"ok": True, "hash": "H", "seconds": 2}, "model-dataframe": {"ok": False, "error": "AnalysisException: no column"}}}}})
    with pytest.raises(O.OptionsError, match="failed"):
        O.choose(tmp_path, "usql", "s.usql", SCRIPT, "@byProduct", "model-dataframe", "Asha")
    with pytest.raises(O.OptionsError, match="script changed"):
        O.choose(tmp_path, "usql", "s.usql", SCRIPT + "\n", "@byProduct", "rules", "Asha")


def test_the_trial_notebook_is_valid_python_and_carries_every_option(tmp_path):
    data = _options(tmp_path)
    nb = T.notebook("usql", "s.usql", data, O.steps("usql", SCRIPT), O.params("usql", SCRIPT),
                    "abfss://w@onelake.dfs.fabric.microsoft.com/l/Files/adf2fabric_trials/r.json", "r")
    for cell in nb["cells"]:
        ast.parse("".join(cell["source"]))
    run = "".join(nb["cells"][1]["source"])
    plan = json.loads(ast.literal_eval(run.split("_steps = json.loads(", 1)[1].split(")\n", 1)[0]))
    assert [p["role"] for p in plan] == ["source", "transform", "transform"]  # the sink is not run
    assert [o["id"] for o in plan[2]["options"]] == ["rules", "model-dataframe"] and "_params['in_'] = " in run


# --- more deterministic model answers (2026-11-24): reference facts, the shape check, the pinned model and the answer cache ---------------

def test_the_shape_check_rejects_missing_outputs_and_unknown_inputs():
    """The answer the model gave on 2026-11-24 for the SSIS Aggregate: wrong output name, and an input that does not exist."""
    bad = "df_Totals = df_Split_by_size.groupBy('Region').count()\n"
    assert O.structure(bad, ["df_Totals_by_region__Aggregate_Output_1"], ["df_Split_by_size__Big"], []) == [
        "it does not assign `df_Totals_by_region__Aggregate_Output_1` (later steps read it)",
        "it reads `df_Split_by_size`, which does not exist at this point"]
    good = "c = F.col('Total') >= F.lit(v_Threshold)\ndf_b = df_a.where(c)\n"
    assert O.structure(good, ["df_b"], ["df_a"], ["v_Threshold"]) == []


def test_the_model_is_given_the_documentation_that_decides_the_step():
    from adf2fabric.agent.assist import reference as R

    xml = (Path(__file__).parent / "fixtures" / "ssis" / "orders_etl.dtsx").read_text(encoding="utf-8-sig")
    agg = next(s for s in O.steps("ssis", xml) if s.key.endswith("~Totals by region"))
    facts = R.for_step("ssis", xml, agg)
    assert "**Count all** (2)" in facts and "**Minimum** (6)" in facts and "learn.microsoft.com" in facts and "|DT_R8|" in facts
    usql_facts = R.for_step("usql", SCRIPT, O.steps("usql", SCRIPT)[1])
    assert "Integer division" in usql_facts and "rounded toward zero" in usql_facts and "NULL" in usql_facts
    flow = "source(output(Amount as long)) ~> S\nS derive(Band = iif(Amount >= 5L, 'high', 'low')) ~> Banded\n"
    assert "Data flow function iif()" in R.for_step("dataflow", flow, next(s for s in O.steps("dataflow", flow) if s.key == "Banded"))


def test_the_same_request_returns_the_stored_answer_without_asking_again(tmp_path):
    model = O._OptionModel("usql")
    assert model.model == (__import__("os").environ.get("ADF2FABRIC_LLM_MODEL") or O.PINNED_MODEL)
    text = "the exact request"
    key = __import__("hashlib").sha256(f"{model.model}\n{model.system()}\n{text}".encode("utf-8")).hexdigest()
    stored = {"code": MODEL_CODE, "notes": [], "unconverted": [], "confidence": "high", "model": model.model, "request_sha256": key}
    (tmp_path / "assist" / "cache").mkdir(parents=True)
    (tmp_path / "assist" / "cache" / f"{key}.json").write_text(json.dumps(stored), encoding="utf-8")
    seen = []
    assert O._ask(tmp_path, "usql", model, text, seen.append) == stored  # no CLI call: the stored answer
    assert seen == ["  (the same request was answered before: stored answer used)"]
