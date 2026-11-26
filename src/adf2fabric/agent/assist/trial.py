"""Run the conversion options of a script in Fabric and read back how each one did (2026-11-23, the user's decision: "In Fabric").

One notebook, ``adf2fabric_option_trials``, is created (or its content replaced) in the chosen workspace and run once per trial:

* each source step gets rows generated from its declared schema (``_synth``: nulls, empty and padded strings, zero and negative numbers,
  repeated values so grouping and joins have work to do). **No client data is read**;
* each transform step runs every option in its own copy of the notebook's variables, on the same inputs, and records whether it ran, its
  columns, row count, time and a hash of its rows (order-free; floats rounded to 9 significant digits; column types compared by kind, so
  ``int`` and ``bigint`` agree);
* the step then continues with one option (the chosen one, else the rules', else the first that ran) so later steps get inputs;
* sinks and control-flow steps are not run;
* the results go to ``Files/adf2fabric_trials/<run>.json`` in the lakehouse given, read back with the person's own storage sign-in.

Creating or replacing the notebook and running it are writes: they happen only with ``apply`` (the CLI's ``--apply``, the API's
``confirm``). The notebook is reused by every trial and never deleted by the tool.
"""

from __future__ import annotations

import json
import tempfile
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Optional

from adf2fabric import cloud
from adf2fabric.agent.deployment.fabric_deploy import FABRIC_API, DeployError, FabricClient, _GUID, _error_text

NOTEBOOK = "adf2fabric_option_trials"
ONELAKE_HOST = "onelake.dfs.fabric.microsoft.com"

_HELPERS = r'''
import json, time, hashlib, datetime, decimal, re, traceback
from pyspark.sql import functions as F
from pyspark.sql import Window
from pyspark.sql import DataFrame
from pyspark.sql import types as _T
from pyspark.sql.types import *  # noqa: F403
from pyspark.sql.types import _parse_datatype_string as _parse_type

_STR = ["a", "", " B ", "ab", "AB", "x y", "é", "a", "123", "-1", "null", "Z"]
_INT = [0, 1, -1, 2, 100, 7, 1, -5, 3, 2, 42, 9]
_DBL = [0.0, 1.5, -2.25, 3.0, 1000000.0, 0.1, 1.5, -0.5, 2.0, 7.75, 9.0, 4.4]


def _value(dt, n):
    n = n % 12
    if n == 0:
        return None
    t = dt.typeName()
    if t == "string":
        return _STR[n]
    if t in ("integer", "long", "short", "byte"):
        return _INT[n]
    if t in ("double", "float"):
        return _DBL[n]
    if t == "decimal":
        return decimal.Decimal(str(_DBL[n])).quantize(decimal.Decimal(1).scaleb(-dt.scale))
    if t == "boolean":
        return n % 2 == 0
    if t == "date":
        return datetime.date(2024, 1, 1) + datetime.timedelta(days=n * 17)
    if t == "timestamp":
        return datetime.datetime(2024, 1, 1, 8) + datetime.timedelta(hours=n * 13)
    return None


def _synth(schema, rows=36):
    return spark.createDataFrame([tuple(_value(f.dataType, i * 7 + j * 3 + (i // 12)) for j, f in enumerate(schema.fields)) for i in range(rows)], schema)


def _kind(dt):
    t = dt.typeName()
    return "num" if t in ("integer", "long", "short", "byte", "double", "float", "decimal") else t


def _canon(v):
    if isinstance(v, float):
        return float(f"{v:.9g}")
    if isinstance(v, (decimal.Decimal,)):
        return float(f"{float(v):.9g}")
    if isinstance(v, (datetime.date, datetime.datetime)):
        return v.isoformat()
    return v


def _summary(frames, seconds):
    parts, rows, cols, sample = [], 0, [], []
    for name in sorted(frames):
        df = frames[name]
        data = df.limit(5000).collect()
        rows += len(data)
        cols = [(f.name, _kind(f.dataType)) for f in df.schema.fields]
        lines = sorted(json.dumps([_canon(x) for x in r], default=str) for r in data)
        parts.append(json.dumps(cols) + "\n" + "\n".join(lines))
        sample = sample or [[str(x) for x in r] for r in data[:3]]
    return {"ok": True, "hash": hashlib.sha256("\n--\n".join(parts).encode()).hexdigest(), "rows": rows, "columns": cols,
            "sample": sample, "seconds": round(seconds, 3)}


def _run_step(st, ns):
    results = {}
    for opt in st["options"]:
        local = dict(ns)
        t0 = time.time()
        try:
            exec(opt["code"], local)
            new = {k: v for k, v in local.items() if isinstance(v, DataFrame) and (k not in ns or ns[k] is not v)}
            if st.get("output") and st["output"] in local and isinstance(local[st["output"]], DataFrame):
                new[st["output"]] = local[st["output"]]
            if not new:
                raise RuntimeError("the option assigned no DataFrame")
            results[opt["id"]] = _summary(new, time.time() - t0)
            results[opt["id"]]["_frames"] = new
        except Exception as e:  # noqa: BLE001
            results[opt["id"]] = {"ok": False, "error": f"{type(e).__name__}: {e}"[:400], "seconds": round(time.time() - t0, 3)}
    return results


def _trial(steps, params, result_path, run_id):
    ns = {"spark": spark, "F": F, "Window": Window, "re": re, "_parse_type": _parse_type}
    ns.update({k: getattr(_T, k) for k in dir(_T) if not k.startswith("_")})
    ns.update(params)
    out = {"run": run_id, "at": datetime.datetime.utcnow().isoformat(timespec="seconds") + "Z", "steps": {}}
    broken = None
    for st in steps:
        if st["role"] == "source":
            try:
                ns[st["output"]] = _synth(eval(st["schema"], ns))
            except Exception as e:  # noqa: BLE001
                broken = f"source {st['key']} could not be generated ({type(e).__name__}: {e})"[:300]
            continue
        if st["role"] != "transform":
            continue
        if broken:
            out["steps"][st["key"]] = {"results": {}, "input_error": broken}
            continue
        res = _run_step(st, ns)
        order = [st.get("prefix")] + ["rules"] + [o["id"] for o in st["options"]]
        pick = next((i for i in order if i and res.get(i, {}).get("ok")), None)
        if pick:
            ns.update(res[pick]["_frames"])
        else:
            broken = f"no option of {st['key']} ran, so later steps have no input"
        out["steps"][st["key"]] = {"results": {k: {x: y for x, y in v.items() if x != "_frames"} for k, v in res.items()}, "input_error": None}
    notebookutils.fs.put(result_path, json.dumps(out), True)
    return out
'''


def notebook(kind: str, item: str, data: dict[str, Any], steps: list[Any], params: dict[str, str], result_path: str, run_id: str) -> dict:
    """The trial notebook (ipynb) for one script's options. ``steps``: the script's steps in order (``workloads/steps.Step``);
    ``data``: its options file; ``params``: notebook parameter -> Python literal of its default."""
    plan = []
    for st in steps:
        entry = (data.get("steps") or {}).get(st.key) or {}
        if st.role == "source":
            if st.schema and st.output:
                plan.append({"key": st.key, "role": "source", "output": st.output, "schema": st.schema})
            else:
                plan.append({"key": st.key, "role": "source", "output": st.output, "schema": "None"})
        elif st.role == "transform":
            opts = [{"id": o["id"], "code": o["code"]} for o in entry.get("options") or [] if o.get("code")]
            if not opts and st.rule_code:
                opts = [{"id": "rules", "code": st.rule_code}]
            plan.append({"key": st.key, "role": "transform", "output": st.output, "options": opts,
                         "prefix": (entry.get("chosen") or {}).get("id")})
    lines = [f"{k} = {v}\n" for k, v in params.items()]
    head = (f"# adf2fabric: trial of the conversion options of {kind} '{item}' (generated {datetime.now(timezone.utc).date().isoformat()}).\n"
            "# Every option runs on rows generated from the declared schemas: no client data is read. Results: the JSON written at the end.\n")
    cells = [
        {"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [], "source": [head] + _HELPERS.splitlines(keepends=True)},
        {"cell_type": "code", "metadata": {}, "execution_count": None, "outputs": [], "source": (
            ["_params = {}\n"] + [f"_params[{k!r}] = {v}\n" for k, v in params.items()]
            + [f"_steps = json.loads({json.dumps(plan)!r})\n",
               f"_result = _trial(_steps, _params, {result_path!r}, {run_id!r})\n",
               "print(json.dumps({k: {i: (r.get('ok'), r.get('rows'), r.get('error')) for i, r in v['results'].items()} for k, v in _result['steps'].items()}, indent=1))\n"])},
    ]
    del lines
    return {"nbformat": 4, "nbformat_minor": 5, "cells": cells,
            "metadata": {"language_info": {"name": "python"}, "kernel_info": {"name": "synapse_pyspark"},
                         "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark"}}}


def result_location(workspace: str, lakehouse: str, run_id: str) -> tuple[str, str]:
    """(abfss path the notebook writes, path inside the workspace's OneLake file system to read it back)."""
    rel = f"{lakehouse}/Files/adf2fabric_trials/{run_id}.json"
    return f"abfss://{workspace}@{ONELAKE_HOST}/{rel}", rel


def _run_notebook(client: FabricClient, workspace: str, item_id: str, *, timeout_seconds: int = 1800,
                  sleep: Callable[[float], None] = time.sleep, log: Callable[[str], None] = lambda _m: None) -> dict[str, Any]:
    resp = client._call("POST", f"{FABRIC_API}/workspaces/{workspace}/items/{item_id}/jobs/instances?jobType=RunNotebook")
    if resp.status_code != 202:
        raise DeployError(f"Starting the trial notebook failed (HTTP {resp.status_code}): {_error_text(resp)}")
    job = resp.headers.get("Location", "").split("?", 1)[0].rstrip("/").rsplit("/", 1)[-1]
    if not _GUID.match(job):
        raise DeployError("Fabric accepted the trial run but returned no usable job instance address.")
    location = f"{FABRIC_API}/workspaces/{workspace}/items/{item_id}/jobs/instances/{job}"  # built here: the token never goes to another host
    wait, waited = float(resp.headers.get("Retry-After", 15)), 0.0
    while True:
        sleep(wait)
        waited += wait
        state = client._call("GET", location)
        if state.status_code != 200:
            raise DeployError(f"Reading the trial run failed (HTTP {state.status_code}): {_error_text(state)}")
        data = state.json()
        status = str(data.get("status", ""))
        log(f"trial run: {status or 'running'}")
        if status.lower() in ("completed", "failed", "cancelled", "deduped"):
            return data
        if waited >= timeout_seconds:
            return {"status": "Timeout", "failureReason": {"message": f"still running after {timeout_seconds}s"}}
        wait = min(float(state.headers.get("Retry-After", wait)), 30.0)


class _Token:
    """A storage token the person's own sign-in gave, as the Azure SDK asks for one (``get_token``)."""

    def __init__(self, token: str) -> None:
        self._t = token

    def get_token(self, *scopes: str, **kw: Any) -> Any:
        from azure.core.credentials import AccessToken

        return AccessToken(self._t, int(time.time()) + 600)


def read_result(workspace: str, rel_path: str, storage_token: str) -> dict[str, Any]:
    from azure.storage.filedatalake import DataLakeServiceClient

    svc = DataLakeServiceClient(f"https://{ONELAKE_HOST}", credential=_Token(storage_token))
    return json.loads(svc.get_file_system_client(workspace).get_file_client(rel_path).download_file().readall())


def run(client: FabricClient, workspace: str, lakehouse: str, kind: str, item: str, data: dict[str, Any], steps: list[Any],
        params: dict[str, str], *, apply: bool, storage_token: Optional[Callable[[], str]] = None,
        log: Callable[[str], None] = lambda _m: None) -> dict[str, Any]:
    """Create or update the trial notebook, run it and read the results. Without ``apply`` only says what it would do."""
    from adf2fabric.agent.deployment import notebook_deploy

    if not _GUID.match(workspace or "") or not _GUID.match(lakehouse or ""):
        raise DeployError("The trial needs the Fabric workspace id and the id of a lakehouse in it (for the results file).")
    run_id = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')}-{uuid.uuid4().hex[:8]}"
    write_path, rel = result_location(workspace, lakehouse, run_id)
    nb = notebook(kind, item, data, steps, params, write_path, run_id)
    n_opts = sum(len(s.get("options") or []) for s in (data.get("steps") or {}).values())
    with tempfile.TemporaryDirectory() as tmp:
        f = Path(tmp) / f"{NOTEBOOK}.ipynb"
        f.write_text(json.dumps(nb), encoding="utf-8")
        r = notebook_deploy.deploy_notebook(client, workspace, NOTEBOOK, notebook_deploy.build_definition(f), apply=apply)
    if not apply:
        return {"done": False, "detail": f"would {'create' if r.action == 'create' else 'replace the content of'} the notebook '{NOTEBOOK}' "
                                          f"and run {n_opts} option(s) on generated rows; the results go to Files/adf2fabric_trials/ in the lakehouse"}
    log(f"notebook '{NOTEBOOK}' {r.action}d; running it")
    job = _run_notebook(client, workspace, str(r.item_id), log=log)
    if str(job.get("status", "")).lower() != "completed":
        raise DeployError(f"The trial run ended {job.get('status')}: {(job.get('failureReason') or {}).get('message', '')}")
    if storage_token is None:
        raise DeployError("The results cannot be read without a storage sign-in.")
    out = read_result(workspace, rel, storage_token())
    out["done"] = True
    return out
