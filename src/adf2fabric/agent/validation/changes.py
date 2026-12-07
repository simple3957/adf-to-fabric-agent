"""Items the tool deployed that a person changed in Fabric afterwards, and why (2026-12-07).

The user's rule: when a deployed notebook or Spark job definition no longer equals what the tool generated, validation keeps saying so,
and the reason must be recorded properly: who changed it, why, and when. Without a reason the difference is a required failure. With one,
it stays in the report as an explained difference (it no longer blocks MIGRATION_VERIFIED). A reason belongs to the exact deployed
definition it was given for (a SHA-256 of its comparable content): if the item is changed again, the reason no longer applies.

Pure functions here; reading Fabric is ``remote.py``'s job. Nothing secret is stored: a difference names the field and shows a shortened,
redacted value; the reason is text a person typed.
"""

from __future__ import annotations

import base64
import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from adf2fabric.agent.validation.diffing import redact_value
from adf2fabric.project.locks import lock_for, write_atomic

FILE = "recorded-changes.json"
REASON_MAX = 500
# the Spark job definition fields the tool writes (sjd_deploy.build_properties); anything else Fabric adds is not compared
SJD_FIELDS = ("executableFile", "mainClass", "commandLineArguments", "defaultLakehouseArtifactId", "additionalLakehouseIds",
              "additionalLibraryUris", "language", "environmentArtifactId", "retryPolicy")


class ChangeNoteError(ValueError):
    pass


# ---- what is compared -----------------------------------------------------------------------------------------------------------


def notebook_comparable(nb: dict) -> dict:
    """A notebook as it is compared: its code cells (stripped, in order) and the Fabric Environment attached to it. Markdown cells and the
    metadata Fabric adds are not compared."""
    cells = [("".join(c.get("source", "")) if isinstance(c.get("source"), list) else str(c.get("source", ""))).strip()
             for c in nb.get("cells", []) if c.get("cell_type") == "code"]
    env = ((nb.get("metadata") or {}).get("dependencies") or {}).get("environment") or {}
    return {"code": cells, "environment": (str(env.get("environmentId") or "").lower() or None)}


def sjd_comparable(props: dict) -> dict:
    return {k: props.get(k) for k in SJD_FIELDS if k in props}


def generated_notebook(project_dir: Path, artifact_file: str, workspace: str) -> dict:
    """The notebook Deploy sent to ``workspace``: its own copy when one was made (OneLake paths pointed at that workspace's lakehouse, an
    Environment attached), otherwise the generated file."""
    f = project_dir / artifact_file
    copy = f.parent / "workspaces" / f"{workspace.lower()}.ipynb"
    return json.loads((copy if copy.is_file() else f).read_text(encoding="utf-8"))


def generated_sjd(project_dir: Path, definition_file: str, workspace: Optional[str] = None) -> dict:
    """The Spark job definition properties Deploy sent to ``workspace``: its own copy when one was made (paths and default lakehouse pointed
    at that workspace's lakehouse), otherwise the generated definition (the SparkJobDefinitionV1.json part)."""
    f = project_dir / definition_file
    copy = f.parent / "workspaces" / f"{(workspace or '').lower()}.json"
    d = json.loads((copy if workspace and copy.is_file() else f).read_text(encoding="utf-8"))
    for part in d.get("parts", []):
        if part.get("path") == "SparkJobDefinitionV1.json":
            return json.loads(base64.b64decode(part["payload"]).decode("utf-8"))
    raise ChangeNoteError(f"{definition_file} has no SparkJobDefinitionV1.json part.")


def _text(value: Any) -> str:
    return value if isinstance(value, str) else json.dumps(value, sort_keys=True)


def _pair(key: str, old: Any, new: Any, around: int = 30, keep: int = 80) -> str:
    """'old -> new', each cut to the part where the two first differ (a long path usually changes near its end), then redacted."""
    a, b = _text(old), _text(new)
    p = 0
    while p < min(len(a), len(b)) and a[p] == b[p]:
        p += 1
    start = max(0, p - around)
    cut = lambda t: ("..." if start else "") + t[start:start + keep] + ("..." if len(t) > start + keep else "")  # noqa: E731
    return f"{redact_value(key, cut(a))} -> {redact_value(key, cut(b))}"


def _args(value: Any) -> list[str]:
    """The arguments as Deploy joined them: one space apart, none containing whitespace (sjd_deploy.build_properties refuses that)."""
    return str(value or "").split()


def differences(expected: dict, live: dict) -> list[str]:
    """What differs, in words a person can act on. Works on ``notebook_comparable`` and ``sjd_comparable`` values."""
    out: list[str] = []
    if "code" in expected or "code" in live:
        a, b = expected.get("code") or [], live.get("code") or []
        if len(a) != len(b):
            out.append(f"code cells: {len(a)} generated, {len(b)} in Fabric")
        out += [f"code cell {i + 1} changed" for i, (x, y) in enumerate(zip(a, b)) if x != y]
        if expected.get("environment") != live.get("environment"):
            out.append(f"attached environment: {'none' if not expected.get('environment') else 'the generated one'} -> "
                       f"{'none' if not live.get('environment') else 'another one' if expected.get('environment') else 'one'}")
        return out
    for k in SJD_FIELDS:
        x, y = expected.get(k), live.get(k)
        if x == y or (k not in expected and k not in live):
            continue
        if k == "commandLineArguments":
            a, b = _args(x), _args(y)
            if len(a) != len(b):
                out.append(f"commandLineArguments: {len(a)} argument(s) generated, {len(b)} in Fabric")
            out += [f"commandLineArguments, argument {i + 1}: {_pair(k, s, t)}" for i, (s, t) in enumerate(zip(a, b)) if s != t]
        else:
            out.append(f"{k}: {_pair(k, x, y)}")
    return out


def fingerprint(comparable: dict) -> str:
    return hashlib.sha256(json.dumps(comparable, sort_keys=True).encode("utf-8")).hexdigest()


# ---- the record -----------------------------------------------------------------------------------------------------------------


def path(project_dir: Path) -> Path:
    return project_dir / "validation" / FILE


def load(project_dir: Path) -> list[dict]:
    p = path(project_dir)
    if not p.is_file():
        return []
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
    except ValueError:
        return []
    return [x for x in data if isinstance(x, dict)] if isinstance(data, list) else []


def find(project_dir: Path, workspace: str, kind: str, item: str, current: str) -> tuple[Optional[dict], Optional[dict]]:
    """(the reason recorded for exactly this deployed definition, the latest reason recorded for this item for another definition)."""
    mine = [x for x in load(project_dir) if str(x.get("workspace", "")).lower() == workspace.lower()
            and x.get("kind") == kind and str(x.get("item", "")).lower() == item.lower()]
    exact = next((x for x in reversed(mine) if x.get("fingerprint") == current), None)
    return exact, (None if exact else (mine[-1] if mine else None))


def add(project_dir: Path, *, workspace: str, kind: str, item: str, by: str, reason: str, current: str, diffs: list[str],
        now: Optional[datetime] = None) -> dict:
    """Record who changed a deployed item, why and when. Refused without a name or a reason, or when nothing differs."""
    by, reason = " ".join(by.split()), " ".join(reason.split())
    if not by:
        raise ChangeNoteError("Say who changed it (--by).")
    if len(reason) < 10:
        raise ChangeNoteError("Give the reason in a sentence (--reason, at least 10 characters).")
    if len(reason) > REASON_MAX:
        raise ChangeNoteError(f"Keep the reason under {REASON_MAX} characters.")
    if not diffs:
        raise ChangeNoteError(f"'{item}' in Fabric equals what the tool generated: there is no change to explain.")
    entry = {"workspace": workspace.lower(), "kind": kind, "item": item, "by": by, "reason": reason,
             "at": (now or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ"), "fingerprint": current, "differences": diffs[:20]}
    p = path(project_dir)
    p.parent.mkdir(parents=True, exist_ok=True)
    with lock_for(p):
        write_atomic(p, json.dumps(load(project_dir) + [entry], indent=2, ensure_ascii=False) + "\n")
    return entry
