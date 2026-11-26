"""Reference facts the model is given for one step, quoted from the official documentation instead of left to its memory (2026-11-24, the
user's decision: "Reference facts + checks").

The model once "corrected" an SSIS Aggregate because it remembered ``AggregationType`` 2 as Count; Microsoft's table says 2 is Count all.
So every request now carries the documentation sections that decide the step's meaning, selected by what the step uses:

* SSIS: the custom-properties section of the component's transformation type, and the data type rows of the types in its package;
* U-SQL: its simple built-in types, and the C# operators its expressions follow (integer division, remainder, string ``+``, lifted operators
  on nullable values, ``??``);
* mapping data flows: the reference entry of every expression function the step's statement calls;
* every kind: Apache Spark's NULL semantics (the target side: comparisons, aggregates, WHERE, GROUP BY, ORDER BY, set operators).

The files in ``reference/`` are the pages themselves (examples left out), each headed with its address and the date it was read; refresh
them by fetching the same pages again.
"""

from __future__ import annotations

import re
from functools import lru_cache
from pathlib import Path
from typing import Any

REF_DIR = Path(__file__).parent / "reference"
_MAX_SECTION = 4000


@lru_cache(maxsize=None)
def _read(name: str) -> str:
    return (REF_DIR / name).read_text(encoding="utf-8")


def _source(name: str) -> str:
    m = re.match(r"<!--\s*(.*?)\s*-->", _read(name), re.S)
    return m.group(1) if m else name


def _block(title: str, name: str, body: str) -> str:
    body = body.strip()
    if len(body) > _MAX_SECTION:
        body = body[:_MAX_SECTION].rsplit("\n", 1)[0] + "\n[...]"
    return f"### {title}\n({_source(name)})\n{body}\n"


def _ssis_type(step: Any) -> str:
    m = re.search(r"data flow component '[^']*' \(([^)]+)\)", step.text or "")
    return m.group(1).strip() if m else ""


def _ssis_properties(ctype: str) -> str:
    """The '<Type> Transformation Custom Properties' section of Microsoft's page, or ''."""
    text = _read("ssis-transformation-custom-properties.md")
    parts = re.split(r"(?m)^##\s+", text)
    for p in parts:
        title = p.split("\n", 1)[0]
        clean = re.sub(r"<a name=\"[^\"]*\"></a>", "", title).strip()
        if clean.lower().startswith(ctype.lower() + " transformation"):
            return "## " + clean + "\n" + p.split("\n", 1)[1] if "\n" in p else ""
    return ""


_SSIS_CODES = re.compile(r'dataType="([a-z0-9]+)"')


def _ssis_types(script: str) -> str:
    """The rows of Microsoft's SSIS data type table for the types the package uses (DT_<code>)."""
    used = {f"DT_{c.upper()}" for c in _SSIS_CODES.findall(script or "")}
    rows = [ln for ln in _read("ssis-data-types.md").splitlines() if ln.startswith("|") and ln.split("|")[1].strip() in used]
    return "\n".join(["|Data type|Description|", "|---|---|", *rows]) if rows else ""


def _dataflow_statement(script: str, key: str) -> str:
    """The text of one data flow statement: everything after the previous ``~> name`` up to ``~> <key>``."""
    m = re.search(r"~>\s*" + re.escape(key) + r"\b", script or "")
    if not m:
        return ""
    before = script[:m.start()]
    prev = list(re.finditer(r"~>\s*[A-Za-z_][A-Za-z0-9_@]*", before))
    return before[prev[-1].end():] if prev else before


def _dataflow_functions(statement: str) -> list[tuple[str, str]]:
    """(function, its reference entry) for every function the statement calls that Microsoft's data flow reference documents."""
    text = _read("dataflow-expression-functions.md")
    out = []
    for fn in sorted(set(re.findall(r"\b([A-Za-z][A-Za-z0-9]*)\s*\(", statement))):
        m = re.search(r"(?ms)^###\s*<code>" + re.escape(fn) + r"</code>\s*$(.*?)(?=^###\s|\Z)", text)
        if m:
            out.append((fn, m.group(1)))
    return out


def for_step(kind: str, script: str, step: Any) -> str:
    """The reference text for one step's request ('' when nothing applies)."""
    parts: list[str] = []
    if kind == "ssis":
        ctype = _ssis_type(step)
        sec = _ssis_properties(ctype) if ctype else ""
        if sec:
            parts.append(_block(f"SSIS {ctype}: custom properties", "ssis-transformation-custom-properties.md", sec))
        types = _ssis_types(script)
        if types:
            parts.append(_block("SSIS data types used by this package", "ssis-data-types.md", types))
    elif kind == "usql":
        parts.append(_block("U-SQL simple built-in types", "usql-types.md", _read("usql-types.md").split("-->", 1)[-1]))
        parts.append(_block("C# operators (U-SQL expressions follow C#)", "csharp-operators.md", _read("csharp-operators.md").split("-->", 1)[-1]))
    elif kind == "dataflow":
        for fn, entry in _dataflow_functions(_dataflow_statement(script, step.key)):
            parts.append(_block(f"Data flow function {fn}()", "dataflow-expression-functions.md", entry))
    parts.append(_block("Apache Spark NULL semantics (the target)", "spark-null-semantics.md", _read("spark-null-semantics.md").split("-->", 1)[-1]))
    return "\n".join(parts)
