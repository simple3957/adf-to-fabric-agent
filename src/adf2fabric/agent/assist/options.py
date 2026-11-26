"""Conversion options for U-SQL scripts, SSIS packages and mapping data flows: several ways to write each step, tested in Fabric, the best
one ranked first, a person approves it (2026-11-23, the user's decisions: "gaps + alternatives", "tested, then approved", switched on per
project in Consult).

For every step a translator lists (``workloads/steps.Step``):

* a step the fixed rules translate gets the rules' code as option ``rules`` and one model-written alternative (DataFrame API);
* a step the rules cannot translate gets one model-written option per approach (DataFrame API, Spark SQL, the most literal version);
* sources and sinks get none: they read and write storage, which a model never writes.

Each option is checked without running it (``flags``: Python UDFs, row-by-row loops, collecting data to the driver, other imports, file
I/O in a transform, parts the model says it could not convert), then all of them run in Fabric on rows generated from the declared
schemas (``trial.py``; no client data is read). ``rank`` orders them: the same result as the rules (or, with no rules version, as most
of the others), then no blocking flag, fewer flags, faster. A person chooses one (``choose``): the rules option keeps the translation as it
is; any other is written as an accepted draft (marked ``over_rules`` when it replaces the rules), which the translators use the next time
the notebook is generated, marked in the notebook as a chosen option.

What leaves the machine when options are asked for: the script or package (secrets are not stored in it; SSIS removes sensitive values
unless its protection level keeps them) and the step's key, to the model; generated sample rows and the options' code, to Fabric.

File: ``projects/<p>/assist/options/<kind>/<item>.json``.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from adf2fabric.agent.assist import model as M
from adf2fabric.agent.workloads.steps import Step

KINDS = ("usql", "ssis", "dataflow")
APPROACHES = {
    "dataframe": "Use the PySpark DataFrame API (select, withColumn, filter, groupBy/agg, join, Window), the way a Spark engineer writes it.",
    "sql": "Register the input DataFrames as temporary views and express the step as Spark SQL with spark.sql(...), assigning the result.",
    "literal": "Write the most literal translation: keep the source's column names, order, null and type behaviour exactly; no optimisation.",
}
_SYSTEM = ("You write ONE step of a {what} as PySpark for a Microsoft Fabric notebook. Answer only with the JSON object asked for. The code "
           "reads the DataFrame variables named in the request and assigns the step's output DataFrame variable. pyspark.sql functions are "
           "imported as F, Window and the pyspark.sql.types names exist, `spark` is the session; no other imports, no reads, writes or prints, no "
           "Python UDFs. Keep the result identical to the source's: same rows, columns, types and null behaviour. If any part cannot be "
           "written faithfully, say so in 'unconverted' rather than approximating.")
_WHAT = {"usql": "U-SQL script (Azure Data Lake Analytics)", "ssis": "SQL Server Integration Services package",
         "dataflow": "Azure Data Factory mapping data flow (data flow script)"}
BLOCKING = ("python_udf", "unconverted", "syntax_error", "wrong_variables")
# The model these options are asked of, pinned so the same request gets the same model (2026-11-24, "same input, same answer");
# ADF2FABRIC_LLM_MODEL overrides it. Its answers are cached by a hash of the whole request (``_ask``).
PINNED_MODEL = "claude-sonnet-5-5"


class OptionsError(Exception):
    pass


def _safe(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.@#-]", "_", text)[:120] or "item"


def path(project_dir: Path, kind: str, item: str) -> Path:
    if kind not in KINDS:
        raise OptionsError(f"Unknown kind '{kind}' (use one of: {', '.join(KINDS)}).")
    return Path(project_dir) / "assist" / "options" / kind / f"{_safe(item)}.json"


def script_hash(script: str) -> str:
    return hashlib.sha256((script or "").encode("utf-8")).hexdigest()


def load(project_dir: Path, kind: str, item: str) -> Optional[dict[str, Any]]:
    p = path(project_dir, kind, item)
    return json.loads(p.read_text(encoding="utf-8")) if p.exists() else None


def _save(project_dir: Path, kind: str, item: str, data: dict[str, Any]) -> Path:
    p = path(project_dir, kind, item)
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return p


def translation(kind: str, script: str) -> Any:
    """The script's translation with no drafts applied (the rules' own code): ``.steps`` and ``.parameters``."""
    if kind == "usql":
        from adf2fabric.agent.workloads import usql

        return usql.translate(script, "abfss://trial@trial.dfs.core.windows.net/")
    if kind == "ssis":
        from adf2fabric.agent.workloads import ssis

        return ssis.translate(script)
    from adf2fabric.agent.workloads import dataflow as DF

    return DF.translate(script, {}, {}, {})


def steps(kind: str, script: str) -> list[Step]:
    """The script's steps as its translator sees them (no drafts applied: the rules' own code)."""
    return translation(kind, script).steps


def params(kind: str, script: str) -> dict[str, str]:
    """Notebook parameter -> Python literal of its default (what the trial notebook starts with)."""
    return {name: default for name, default in translation(kind, script).parameters}


# --- checks that need no run ---------------------------------------------------------------------------------------------------------

_FLAG_RULES = (
    ("python_udf", r"\b(F\.)?(pandas_)?udf\s*\(|@\s*(F\.)?(pandas_)?udf\b", "a Python UDF: rows go through Python one by one (slow on Spark)"),
    ("row_loop", r"\.(collect|toLocalIterator)\s*\(\s*\)\s*\)?\s*:|for\s+\w+\s+in\s+\w+\.(collect|toLocalIterator)\(", "a loop over rows on the driver"),
    ("driver_collect", r"\.(collect|toPandas)\s*\(", "brings data to the driver"),
    ("extra_import", r"^\s*(import|from)\s+(?!pyspark)", "imports another library"),
    ("file_io", r"\b(spark\.read|\.write\b|notebookutils|mssparkutils|open\s*\()", "reads or writes files in a transform step"),
)


def flags(code: str, unconverted: Optional[list] = None, role: str = "transform") -> list[dict[str, str]]:
    """What a reviewer should know about an option before it runs."""
    out = []
    if unconverted:
        out.append({"code": "unconverted", "detail": "the model says parts are not converted: " + "; ".join(str(u) for u in unconverted[:3])})
    try:
        compile(code or "", "<option>", "exec")
    except SyntaxError as exc:
        out.append({"code": "syntax_error", "detail": f"not valid Python ({exc.msg}, line {exc.lineno})"})
    for name, pattern, detail in _FLAG_RULES:
        if name == "file_io" and role != "transform":
            continue
        if re.search(pattern, code or "", re.M):
            if name == "driver_collect" and any(f["code"] == "row_loop" for f in out):
                continue
            out.append({"code": name, "detail": detail})
    return out


# --- the structure an answer must have -------------------------------------------------------------------------------------------------

_SPARK_NAMES = frozenset({"spark", "F", "Window", "re", "_parse_type", "StructType", "StructField", "StringType", "IntegerType", "LongType",
                          "ShortType", "ByteType", "DoubleType", "FloatType", "DecimalType", "BooleanType", "DateType", "TimestampType",
                          "BinaryType", "ArrayType", "MapType", "NullType", "DataType"})


def structure(code: str, required: list[str], available: list[str], params: list[str]) -> list[str]:
    """What is wrong with an answer's shape: it must assign every DataFrame variable the rules' version assigns (later steps read them by
    name) and read nothing but those already assigned, the notebook's parameters, the Spark names the notebook provides, Python's built-ins
    and what it assigns itself. Empty when the shape is right. (2026-11-24: the model once read a variable that does not exist.)"""
    import ast
    import builtins

    try:
        tree = ast.parse(code or "")
    except SyntaxError:
        return []  # the syntax_error flag says it
    stored, loaded = set(), set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Name):
            (stored if isinstance(node.ctx, (ast.Store, ast.Del)) else loaded).add(node.id)
        elif isinstance(node, ast.arg):
            stored.add(node.arg)
        elif isinstance(node, ast.FunctionDef):
            stored.add(node.name)
    out = [f"it does not assign `{v}` (later steps read it)" for v in required if v not in stored]
    known = stored | set(available) | set(params) | _SPARK_NAMES | set(dir(builtins))
    out += [f"it reads `{n}`, which does not exist at this point" for n in sorted(loaded - known)]
    return out


# --- asking the model ------------------------------------------------------------------------------------------------------------------

class _OptionModel(M.ClaudeCli):
    def __init__(self, kind: str, **kw: Any) -> None:
        kw.setdefault("model", os.environ.get("ADF2FABRIC_LLM_MODEL") or PINNED_MODEL)
        super().__init__(**kw)
        self._kind = kind

    def system(self) -> str:
        return _SYSTEM.format(what=_WHAT[self._kind])

    def command(self, exe: str) -> list[str]:
        args = super().command(exe)
        args[args.index("--system-prompt") + 1] = _SYSTEM.format(what=_WHAT[self._kind])
        return args


def prompt(kind: str, script: str, step: Step, approach: str, frames: list[str], facts: str = "") -> str:
    rules = (f"The fixed translation rules already produce this code for the step; write a different, equally faithful version:\n```python\n"
             f"{step.rule_code}\n```\n") if step.rule_code else f"The fixed translation rules do not translate this step ({step.why}).\n"
    names = ", ".join(f"`{v}`" for v in step.assigned())
    assign = (f"Assign exactly these DataFrame variables, as the rules' version does (later steps read them by these names): {names}.\n"
              if names else "This is a control-flow step: it assigns no DataFrame.\n")
    return (f"Source:\n```\n{script}\n```\n\nWrite only the step '{step.key}'.\nStep detail:\n```\n{step.text[:1500]}\n```\n{rules}"
            f"DataFrame variables already assigned before it (read your inputs from these, by these names): {', '.join(frames) or '(none)'}.\n"
            f"{assign}Approach: {APPROACHES[approach]}\n"
            + (f"\nReference, quoted from the official documentation. Where it applies, it decides the meaning: follow it, not memory.\n"
               f"<<<\n{facts}\n>>>\n" if facts else "")
            + "Answer with JSON: {\"code\": \"<python>\", \"notes\": [..], \"unconverted\": [..], \"confidence\": \"low|medium|high\"}.")


def _ask(project_dir: Path, kind: str, model: Any, text: str, log: Any) -> dict[str, Any]:
    """One answer for one exact request. Cached under ``assist/cache/`` by a hash of the model, the system prompt and the request (the script,
    step, approach, reference facts and prompt wording are all in it): asking the same thing again returns the stored answer."""
    system = model.system() if hasattr(model, "system") else ""
    key = hashlib.sha256(f"{getattr(model, 'model', '') or ''}\n{system}\n{text}".encode("utf-8")).hexdigest()
    path = Path(project_dir) / "assist" / "cache" / f"{key}.json"
    if path.exists():
        log("  (the same request was answered before: stored answer used)")
        return json.loads(path.read_text(encoding="utf-8"))
    ans = model.complete(text)
    data = {"code": ans.code, "notes": ans.notes, "unconverted": ans.unconverted, "confidence": ans.confidence, "model": ans.model,
            "asked_model": getattr(model, "model", None), "at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "request_sha256": key}
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    return data


def propose(project_dir: Path, kind: str, item: str, script: str, *, keys: Optional[list[str]] = None, alternatives: bool = True,
            allowed: Optional[bool] = None, model: Optional[M.ClaudeCli] = None, log: Any = lambda _m: None) -> dict[str, Any]:
    """Write the options file: the rules' option for each translated step, and model-written options (one alternative for a translated
    step, one per approach for a step the rules cannot translate). Only for ``keys`` when given. Asking the model needs it switched on
    (``allowed``: the project's switch, ``model.enabled_for``; default the machine's)."""
    allowed = M.enabled() if allowed is None else allowed
    from adf2fabric.agent.assist import reference

    tr = translation(kind, script)
    all_steps = tr.steps
    param_names = [n for n, _ in tr.parameters]
    old = load(project_dir, kind, item) or {}
    keep = old.get("steps", {}) if old.get("script_sha256") == script_hash(script) else {}
    data: dict[str, Any] = {"kind": kind, "item": item, "script_sha256": script_hash(script), "steps": {},
                            "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    frames: list[str] = []
    wanted = {k.lower() for k in keys} if keys else None
    for st in all_steps:
        if st.role in ("source", "sink"):
            frames += st.assigned()
            continue
        entry = keep.get(st.key) if wanted is not None and st.key.lower() not in wanted else None
        if entry is None:
            entry = {"role": st.role, "output": st.output, "why": st.why, "text": st.text[:1500], "options": [], "trial": None, "ranking": [],
                     "chosen": (keep.get(st.key) or {}).get("chosen")}
            if st.rule_code:
                entry["options"].append({"id": "rules", "source": "rules", "approach": "fixed rules", "code": st.rule_code,
                                         "flags": flags(st.rule_code, role=st.role), "notes": [], "confidence": "rules"})
            if wanted is None or st.key.lower() in wanted:
                approaches = (["dataframe"] if alternatives else []) if st.rule_code else list(APPROACHES)
                for i, approach in enumerate(approaches, 1):
                    if not allowed:
                        raise OptionsError("The model is off for this project: switch it on in Consult (or set ADF2FABRIC_LLM=on).")
                    log(f"asking the model for {st.key} ({approach})")
                    m = model or _OptionModel(kind)
                    text = prompt(kind, script, st, approach, frames, reference.for_step(kind, script, st))
                    ans = _ask(project_dir, kind, m, text, log)
                    problems = structure(ans["code"], st.assigned(), frames, param_names)
                    if problems:  # one more request, saying exactly what was wrong; it is cached like any other
                        log(f"  answer rejected ({'; '.join(problems)}); asking once more")
                        ans = _ask(project_dir, kind, m, text + "\nYour previous answer was rejected: " + "; ".join(problems)
                                   + ". Answer again, keeping the variable names exactly as given.\n", log)
                        problems = structure(ans["code"], st.assigned(), frames, param_names)
                    fl = flags(ans["code"], ans.get("unconverted"), st.role)
                    if problems:
                        fl.append({"code": "wrong_variables", "detail": "; ".join(problems)})
                    entry["options"].append({"id": f"model-{approach}", "source": "model", "approach": approach, "code": ans["code"],
                                             "flags": fl, "notes": ans.get("notes") or [], "unconverted": ans.get("unconverted") or [],
                                             "confidence": ans.get("confidence"), "model": ans.get("model"), "request_sha256": ans.get("request_sha256")})
        data["steps"][st.key] = entry
        frames += st.assigned()
    _save(project_dir, kind, item, data)
    return data


# --- ranking after a trial -----------------------------------------------------------------------------------------------------------

def rank(entry: dict[str, Any]) -> list[dict[str, Any]]:
    """The options of one step, best first, each with its verdict. Reference: the rules' result when the rules option ran; otherwise the
    result most successful options agree on. Without a trial, options are ordered by their flags only (verdict 'not tested')."""
    results = (entry.get("trial") or {}).get("results") or {}
    opts = entry.get("options") or []
    ok = {o["id"]: results[o["id"]] for o in opts if (results.get(o["id"]) or {}).get("ok")}
    ref = ok.get("rules", {}).get("hash") if "rules" in ok else None
    basis = "the rules' result" if ref else ""
    if ref is None and ok:
        counts: dict[str, int] = {}
        for r in ok.values():
            counts[r["hash"]] = counts.get(r["hash"], 0) + 1
        best = max(counts.values())
        tops = [h for h, n in counts.items() if n == best]
        if best >= 2 and len(tops) == 1:
            ref, basis = tops[0], f"the result {best} options agree on"
    out = []
    for o in opts:
        r = results.get(o["id"])
        blocking = [f["code"] for f in o.get("flags", []) if f["code"] in BLOCKING]
        if r is None:
            verdict = "not tested"
        elif not r.get("ok"):
            verdict = "failed: " + str(r.get("error", ""))[:160]
        elif ref is None:
            verdict = "ran (nothing to compare with)"
        elif r.get("hash") == ref:
            verdict = f"same result as {basis}"
        else:
            verdict = f"different result from {basis}"
        score = (0 if r is not None and r.get("ok") and (ref is None or r.get("hash") == ref) else 1 if r is not None and r.get("ok") else 2,
                 1 if blocking else 0, len(o.get("flags", [])), (r or {}).get("seconds", 1e9), 0 if o["id"] == "rules" else 1)
        out.append({"id": o["id"], "verdict": verdict, "blocking": blocking, "score": score, "rows": (r or {}).get("rows"),
                    "seconds": (r or {}).get("seconds"), "columns": (r or {}).get("columns")})
    return sorted(out, key=lambda x: x["score"])


def record_trial(project_dir: Path, kind: str, item: str, trial: dict[str, Any]) -> dict[str, Any]:
    """Store a trial's results (``trial.py``) on each step and rank its options."""
    data = load(project_dir, kind, item)
    if data is None:
        raise OptionsError("There are no options for this item yet.")
    for key, entry in data["steps"].items():
        got = (trial.get("steps") or {}).get(key)
        if got is not None:
            entry["trial"] = {"run": trial.get("run"), "at": trial.get("at"), "results": got.get("results") or {},
                              "input_error": got.get("input_error")}
        entry["ranking"] = rank(entry)
    _save(project_dir, kind, item, data)
    return data


# --- a person's choice ---------------------------------------------------------------------------------------------------------------

def choose(project_dir: Path, kind: str, item: str, script: str, key: str, option_id: str, by: str, *, dataflow: str = "") -> dict[str, Any]:
    """A person chooses one option for a step after reading it. The rules option removes any earlier choice; another option becomes an
    accepted draft the translator uses (``over_rules`` when the rules translate the step). Refused when the script changed, when the
    option has a blocking flag, or when it was tested and did not give the reference result (a person must not approve a known-different
    result without seeing that it differs: the verdict says why)."""
    if not by.strip():
        raise OptionsError("Say who is choosing it.")
    data = load(project_dir, kind, item)
    if data is None or data.get("script_sha256") != script_hash(script):
        raise OptionsError("The script changed since the options were made (or there are none): make them again.")
    entry = data["steps"].get(key)
    if entry is None:
        raise OptionsError(f"Step '{key}' has no options.")
    opt = next((o for o in entry["options"] if o["id"] == option_id), None)
    if opt is None:
        raise OptionsError(f"Step '{key}' has no option '{option_id}'.")
    blocking = [f["detail"] for f in opt.get("flags", []) if f["code"] in BLOCKING]
    if blocking:
        raise OptionsError("This option cannot be chosen: " + "; ".join(blocking))
    verdict = next((r["verdict"] for r in entry.get("ranking") or [] if r["id"] == option_id), "not tested")
    if verdict.startswith(("failed", "different")):
        raise OptionsError(f"This option {verdict}: choose one that ran and gave the same result, or fix the step by hand.")
    at = datetime.now(timezone.utc).date().isoformat()
    drafts_dir = _draft_dir(project_dir, kind, item, dataflow)
    draft_file = drafts_dir / f"{_draft_name(kind, key)}.json"
    if option_id == "rules":
        if draft_file.exists():
            old = json.loads(draft_file.read_text(encoding="utf-8"))
            if old.get("over_rules") or old.get("option"):
                draft_file.unlink()  # back to the rules' own translation
    else:
        drafts_dir.mkdir(parents=True, exist_ok=True)
        draft_file.write_text(json.dumps({
            "kind": kind, "item": item, "step": key, "status": "accepted", "code": opt["code"], "notes": opt.get("notes", []),
            "unconverted": [], "confidence": opt.get("confidence"), "model": opt.get("model"), "script_sha256": script_hash(script),
            "accepted_by": by.strip(), "accepted_at": at, "over_rules": entry["role"] == "transform" and any(o["id"] == "rules" for o in entry["options"]),
            "option": option_id, "source": opt.get("source"), "trial": verdict}, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    entry["chosen"] = {"id": option_id, "by": by.strip(), "at": at, "verdict": verdict}
    _save(project_dir, kind, item, data)
    return entry


def _draft_dir(project_dir: Path, kind: str, item: str, dataflow: str) -> Path:
    if kind == "dataflow":
        from adf2fabric.agent.assist import dataflow_steps

        return dataflow_steps._dir(project_dir, dataflow or item)
    from adf2fabric.agent.assist import script_steps

    return script_steps._dir(project_dir, kind, item)


def _draft_name(kind: str, key: str) -> str:
    if kind == "dataflow":
        return re.sub(r"[^A-Za-z0-9_.-]", "_", key)
    from adf2fabric.agent.assist import script_steps

    return script_steps._safe(key)
