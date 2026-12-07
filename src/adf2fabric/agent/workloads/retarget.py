"""Point generated code's OneLake paths at ONE workspace's lakehouse (2026-12-07).

Generated notebooks and Spark job definitions read storage through a lakehouse's OneLake shortcuts. A path names the workspace and the
lakehouse either by id (``abfss://<ws-guid>@onelake.dfs.fabric.microsoft.com/<lh-guid>/Files/...``) or by name
(``abfss://<ws-name>@onelake.dfs.fabric.microsoft.com/<lh-name>.Lakehouse/Files/...``), and the same in the ``https://onelake...`` form.
Deployed to another workspace, every path that does not name THAT workspace's lakehouse is rewritten to it by id. What is below the
lakehouse (``Files/<shortcut>/...``) is kept: the plan makes the shortcuts with the same names in every workspace.

Until 2026-12-07 only id-form paths were recognised and Spark job definitions were never re-pointed, so code deployed to a second
workspace silently read the first workspace's lakehouse (found with the workspace ``test_Adf``). Pure functions; reading Fabric is the
caller's job.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

_PART = r"[^/@\s'\"\\]+"
_ABFSS = re.compile(r"abfss://(" + _PART + r")@onelake\.dfs\.fabric\.microsoft\.com/(" + _PART + r")/", re.I)
_HTTPS = re.compile(r"https://onelake\.dfs\.fabric\.microsoft\.com/(" + _PART + r")/(" + _PART + r")/", re.I)
_GUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.I)


@dataclass(frozen=True)
class Target:
    """The workspace and lakehouse the code must use, by id and by name (a path may use either)."""

    workspace_id: str
    workspace_name: str
    lakehouse_id: str
    lakehouse_name: str

    def owns(self, ws: str, lh: str) -> bool:
        ws, lh = ws.lower(), lh.lower()
        return (ws in (self.workspace_id.lower(), self.workspace_name.lower())
                and lh in (self.lakehouse_id.lower(), f"{self.lakehouse_name.lower()}.lakehouse"))


def _is_lakehouse(lh: str) -> bool:
    """Only lakehouse paths are re-pointed (a warehouse or another item type is left alone)."""
    return bool(_GUID.match(lh)) or lh.lower().endswith(".lakehouse")


def references(text: str) -> list[tuple[str, str]]:
    """(workspace, lakehouse) of every OneLake lakehouse path in ``text``, as written (id or name)."""
    out = []
    for rx in (_ABFSS, _HTTPS):
        out += [(m.group(1), m.group(2)) for m in rx.finditer(text or "") if _is_lakehouse(m.group(2))]
    return out


def foreign(text: str, target: Target) -> list[tuple[str, str]]:
    """The paths in ``text`` that do not name ``target``'s lakehouse."""
    return [r for r in references(text) if not target.owns(*r)]


def text(value: str, target: Target) -> str:
    """``value`` with every OneLake lakehouse path that is not ``target``'s pointed at it, by id."""
    def abfss(m: re.Match) -> str:
        if not _is_lakehouse(m.group(2)) or target.owns(m.group(1), m.group(2)):
            return m.group(0)
        return f"abfss://{target.workspace_id}@onelake.dfs.fabric.microsoft.com/{target.lakehouse_id}/"

    def https(m: re.Match) -> str:
        if not _is_lakehouse(m.group(2)) or target.owns(m.group(1), m.group(2)):
            return m.group(0)
        return f"https://onelake.dfs.fabric.microsoft.com/{target.workspace_id}/{target.lakehouse_id}/"

    return _HTTPS.sub(https, _ABFSS.sub(abfss, value or ""))


def cells(cells_: list[dict], target: Target) -> list[dict]:
    out = []
    for c in cells_:
        c = dict(c)
        if c.get("cell_type") == "code":
            src = c.get("source", "")
            c["source"] = [text(x, target) for x in src] if isinstance(src, list) else text(str(src), target)
        out.append(c)
    return out


def code_text(cells_: list[dict]) -> str:
    return "\n".join(("".join(c.get("source", "")) if isinstance(c.get("source"), list) else str(c.get("source", "")))
                     for c in cells_ if c.get("cell_type") == "code")


def sjd(props: dict[str, Any], target: Target) -> dict[str, Any]:
    """A Spark job definition's properties for ``target``: its main file and arguments re-pointed, and its default lakehouse set to
    ``target``'s (a definition's default lakehouse must be in its own workspace)."""
    out = dict(props)
    out["executableFile"] = text(str(props.get("executableFile") or ""), target)
    out["commandLineArguments"] = text(str(props.get("commandLineArguments") or ""), target)
    if props.get("defaultLakehouseArtifactId"):
        out["defaultLakehouseArtifactId"] = target.lakehouse_id
    return out


def sjd_needs_lakehouse(props: dict[str, Any]) -> bool:
    return bool(props.get("defaultLakehouseArtifactId")) or bool(references(f"{props.get('executableFile', '')} {props.get('commandLineArguments', '')}"))
