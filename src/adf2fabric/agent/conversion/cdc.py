"""ADF change data capture resource -> Fabric Copy job in CDC mode.

Fabric has no CDC artifact; Microsoft's comparison says incremental data movement moves to Copy jobs. The Copy job item definition
(``copyjob-content.json``) is documented, with a CDC example from Azure SQL Database to Azure SQL Database
(https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/copyjob-definition, example 3). Only that
documented case is generated; anything else is ``manual`` with the reason, never approximated.

How the two behave (https://learn.microsoft.com/en-us/fabric/data-factory/cdc-copy-job-azure-sql-database, 2026-10-23):

* ADF reads the source's native CDC every batch interval and upserts/deletes into the target by its key columns.
* The Copy job (``jobMode`` CDC, ``readMethod`` SnapshotPlusIncremental) copies a full snapshot on its first run, then the changes
  on every later run, merging by the key columns (inserted, updated and deleted rows). It runs when it is run or on its schedule.

The generated definition carries ``<connection:LS>`` (and, when the linked service does not state its database, ``<database:LS>``)
placeholders; Deploy refuses it until they are bound.
"""

from __future__ import annotations

import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta
from typing import Any, Optional

from adf2fabric.agent.conversion.triggers import DEFAULT_END_DAYS
from adf2fabric.project.discovery import AdfCdcTableMapping, AdfChangeDataCapture

FOLDER = "copy-jobs"
DEFINITION_URL = "https://learn.microsoft.com/en-us/rest/api/fabric/articles/item-management/definitions/copyjob-definition"
TUTORIAL_URL = "https://learn.microsoft.com/en-us/fabric/data-factory/cdc-copy-job-azure-sql-database"
# Store types Microsoft's CDC example uses (linkedServiceType -> Copy job connection type, table type).
SUPPORTED = {"AzureSqlDatabase": ("AzureSqlDatabase", "AzureSqlTable")}
_MINUTES = {"minute": 1, "hour": 60}
# The Job Scheduler's job type for a Copy job. Not documented; verified live 2026-11-19: a run started with it is recorded with
# jobType 'CopyJob', and its schedules list answers 200 ('DefaultJob' is refused as InvalidJobType).
JOB_TYPE = "CopyJob"


@dataclass
class CopyJobPlan:
    cdc: str
    status: str  # generated | generated_with_differences | manual
    copy_job: str  # the Fabric item name
    source_linked_service: Optional[str] = None
    target_linked_service: Optional[str] = None
    tables: list[str] = field(default_factory=list)  # "source -> target"
    differences: list[str] = field(default_factory=list)
    reasons: list[str] = field(default_factory=list)  # why it is manual
    notes: list[str] = field(default_factory=list)
    steps: list[str] = field(default_factory=list)  # what a person does
    schedule_minutes: Optional[int] = None  # ADF's batch interval, for the Copy job's schedule
    schedule: Optional[dict] = None  # Create Item Schedule body (jobType CopyJob), always created disabled
    content: Optional[dict] = None  # copyjob-content.json (generated only)

    def to_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d.pop("content")
        return d


def _interval_minutes(c: AdfChangeDataCapture) -> Optional[int]:
    unit = _MINUTES.get((c.frequency or "").lower())
    return c.interval * unit if unit and c.interval and c.interval > 0 else None


def _table_problems(m: AdfCdcTableMapping) -> list[str]:
    pair = f"{m.source} -> {m.target}"
    out: list[str] = []
    if not m.target_found:
        out.append(f"{pair}: the target table is not defined in the resource's target entities")
    if not (m.source_schema and m.source_table and m.target_schema and m.target_table):
        out.append(f"{pair}: schema or table name not stated")
    if m.native_cdc is not True:
        out.append(f"{pair}: the source does not read native CDC (ADF's incremental-column mode); a Copy job in CDC mode needs "
                   "CDC enabled on the source table - use the Copy job's incremental copy with a watermark column instead")
    if not m.keys:
        out.append(f"{pair}: no key columns, so the change cannot be merged by key")
    if m.column_mappings:
        out.append(f"{pair}: {m.column_mappings} explicit column mapping(s), which are not converted")
    if m.delete is not True:
        out.append(f"{pair}: ADF does not delete in the target, while the Copy job's merge replicates deleted rows and has no "
                   "documented switch to keep them")
    if not (m.upsert is True or m.update is True):
        out.append(f"{pair}: ADF does not update the target by key (insert only); the Copy job's CDC merge does")
    return out


def _activity(c: AdfChangeDataCapture, m: AdfCdcTableMapping) -> dict:
    return {
        "id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"adf2fabric:cdc:{c.name}:{m.source}->{m.target}".lower())),
        "properties": {
            "source": {
                "datasetSettings": {"schema": m.source_schema, "table": m.source_table},
                "changeDataSettings": {"readMethod": "SnapshotPlusIncremental"},
                "partitionSettings": {"partitionOption": "None"},
            },
            "destination": {
                "datasetSettings": {"schema": m.target_schema, "table": m.target_table},
                "writeBehavior": "Upsert",
                "upsertSettings": {"useTempDB": True, "keys": list(m.keys)},
                "tableOption": "autoCreate",
            },
            "enableStaging": False,
            "translator": {"type": "TabularTranslator"},
            "typeConversionSettings": {"typeConversion": {"allowDataTruncation": False, "treatBooleanAsNumber": False}},
        },
    }


def _endpoint(conn_type: str, table_type: str, connection: str, database: str) -> dict:
    return {"type": table_type, "connectionSettings": {
        "type": conn_type, "typeProperties": {"database": database}, "externalReferences": {"connection": connection}}}


def plan(c: AdfChangeDataCapture, ctx: Any) -> CopyJobPlan:
    """The Copy job for one CDC resource. ``ctx`` is the conversion's ProjectContext (connections and database bindings)."""
    p = CopyJobPlan(cdc=c.name, status="manual", copy_job=c.name,
                    source_linked_service=c.source_linked_services[0] if len(c.source_linked_services) == 1 else None,
                    target_linked_service=c.target_linked_services[0] if len(c.target_linked_services) == 1 else None,
                    tables=[f"{m.source} -> {m.target}" for m in c.mappings], schedule_minutes=_interval_minutes(c))
    if len(c.source_linked_services) != 1 or len(c.target_linked_services) != 1:
        p.reasons.append(f"{len(c.source_linked_services)} source and {len(c.target_linked_services)} target connection(s): a Copy job "
                         "has one source and one destination connection; create one Copy job per connection pair")
    for side, types in (("source", c.source_types), ("target", c.target_types)):
        other = [t for t in types if t not in SUPPORTED]
        if other or not types:
            p.reasons.append(f"{side} store type {', '.join(other) or 'not stated'}: the generated Copy job covers what Microsoft's "
                             f"documented CDC definition shows ({', '.join(SUPPORTED)}); create this one in the Fabric portal")
    if not c.mappings:
        p.reasons.append("no table mapping (DataMapperMappings) in the resource")
    for m in c.mappings:
        p.reasons += _table_problems(m)
    if c.mapping_count > len(c.mappings):
        p.reasons.append(f"{c.mapping_count - len(c.mappings)} table mapping(s) without a source and target name")

    if c.skip_initial_load is True:
        p.differences.append("ADF skips the initial load (only changes after the start are copied); the Copy job always copies a full "
                             "snapshot on its first run and has no documented switch to skip it. With the merge by key, rows already in "
                             "the target are overwritten with the same values, and rows that only the target has are kept")
    if any(m.net_changes is False for m in c.mappings):
        p.differences.append("ADF reads every change (net changes off); the Copy job reads net changes, so only the last state of a "
                             "row within one run is applied")
    if (c.mode or "").lower() != "microbatch" or p.schedule_minutes is None:
        p.differences.append(f"ADF runs in mode '{c.mode or 'not stated'}'"
                             + (f" every {c.interval} {c.frequency}" if c.interval and c.frequency else "")
                             + "; the Copy job runs on a schedule: choose its interval in the portal")
    p.notes += [
        "The first run copies a full snapshot of each table; later runs copy the inserted, updated and deleted rows and merge them "
        "into the target by the key columns.",
        "Prerequisite (Microsoft): CDC enabled on the source database and tables, with supports_net_changes, every column captured.",
        "Keep the source's CDC retention longer than the time between runs, or changes are lost before the Copy job reads them.",
        "The destination table is created if it is missing (tableOption autoCreate); an existing one is merged into.",
        "Data truncation is not allowed (allowDataTruncation false): a value that does not fit fails the run instead of being cut.",
    ]
    p.steps.append("Bind the Fabric connection(s) for the linked service(s) (resolutions file), then `deploy --copy-jobs --apply`: it "
                   "creates the Copy job" + (f" and its schedule every {p.schedule_minutes} minute(s), DISABLED" if p.schedule_minutes else "")
                   + ".")
    if p.schedule_minutes:
        p.steps.append(f"Cutover: stop the ADF CDC resource '{c.name}', then enable the Copy job's schedule (Copy job > Schedule), so "
                       "only one of them writes into the target. The first run copies a full snapshot.")
    else:
        p.steps.append(f"Cutover: stop the ADF CDC resource '{c.name}', then schedule the Copy job (Copy job > Schedule) at the interval "
                       "you need, so only one of them writes into the target.")
    if p.reasons:
        p.steps = [f"Create the Copy job by hand (Fabric > New item > Copy job, incremental copy): {TUTORIAL_URL}"] + p.steps[-1:]
        return p

    conn_type, table_type = SUPPORTED[c.source_types[0]]
    dst_type, dst_table_type = SUPPORTED[c.target_types[0]]
    needed = f"Copy job '{c.name}'"
    src = ctx.connection_ref(p.source_linked_service, needed)
    dst = ctx.connection_ref(p.target_linked_service, needed)
    p.content = {
        "properties": {
            "jobMode": "CDC",
            "source": _endpoint(conn_type, table_type, src, _database(ctx, p.source_linked_service, needed)),
            "destination": _endpoint(dst_type, dst_table_type, dst, _database(ctx, p.target_linked_service, needed)),
            "policy": {"timeout": "0.12:00:00", "retry": 0},
        },
        "activities": [_activity(c, m) for m in c.mappings],
    }
    if p.schedule_minutes:
        today = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)  # midnight: the same output between runs
        p.schedule = {"enabled": False, "configuration": {
            "type": "Cron", "interval": p.schedule_minutes, "startDateTime": today.strftime("%Y-%m-%dT%H:%M:%S"),
            "endDateTime": (today + timedelta(days=DEFAULT_END_DAYS)).strftime("%Y-%m-%dT%H:%M:%S"), "localTimeZoneId": "UTC"}}
        p.notes.append(f"Schedule: every {p.schedule_minutes} minute(s) (ADF's batch interval), created disabled; Fabric requires an end "
                       "time, set ten years out. Its start time is in the past, so once enabled it runs at the next interval.")
    p.status = "generated_with_differences" if p.differences else "generated"
    return p


def _database(ctx: Any, ls_name: str, needed_by: str) -> str:
    """The database a SQL linked service states outright, or a ``<database:LS>`` placeholder (bound in the resolutions file as
    ``ItemToId`` ``database:<LS>``). A connection string is never read."""
    ls = ctx.linked_services.get(ls_name.lower())
    db = ls.connection.database if ls is not None else None
    if db and "database" not in {f.lower() for f in ls.connection.parameterized_fields}:
        return db
    bound = ctx.resolutions.items.get(f"database:{ls_name}".lower())
    if bound:
        return bound
    return ctx.placeholder_ref("configuration", f"database:{ls_name}", f"<database:{ls_name}>",
                               f"The database linked service '{ls_name}' connects to (not stated outright in it); bind it in the "
                               f"resolutions file as ItemToId 'database:{ls_name}'.", needed_by)
