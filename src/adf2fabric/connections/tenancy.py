"""Which Microsoft Entra tenant each linked service's data source is in, compared with Fabric's tenant (2026-11-27).

The Consult step used to ask once, for every connection, whether the data and Fabric share a tenant, and recommended "same", which
was wrong in our own lab (the storage account is in another tenant). This module finds the answer per linked service from evidence,
strongest first, and says which evidence it used. What it cannot find stays ``unknown``, and only that is asked.

1. ``stated``: the linked service names its tenant (``typeProperties.tenant``, a service principal's tenant id or domain; Microsoft
   documents it as "the tenant information ... under which your application resides").
2. ``resource id``: the linked service holds an ARM resource id (Databricks ``workspaceResourceId``): its subscription's tenant.
3. ``found in Azure``: Azure Resource Graph (read-only, the person's Azure sign-in) finds the storage account, SQL server, Key Vault
   or Synapse workspace by name in a subscription this sign-in can see: that subscription's tenant.
4. ``managed identity``: ADF signs in with its managed identity, which works only in the factory's own tenant.

Nothing is guessed from a name, a region or a domain that does not belong to a tenant this sign-in knows. Read-only: Resource Graph
queries and ``az account`` reads only; the record holds tenant ids and evidence, never a secret.
Resource Graph: POST {ARM}/providers/Microsoft.ResourceGraph/resources?api-version=2024-04-01 (Microsoft Learn, read 2026-11-27);
``subscriptionId`` is read (``tenantId`` is not listed in the docs read, so the tenant comes from ``az account list``).
"""

from __future__ import annotations

import json
import re
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Optional

from adf2fabric.project.locks import read_text_retry, write_atomic

RECORD = "tenancy.json"
GRAPH_API_VERSION = "2024-04-01"

_GUID = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$", re.IGNORECASE)
_NAME = re.compile(r"^[a-z0-9][a-z0-9-]{1,62}$")  # storage, SQL server, Key Vault, Synapse names: safe to put in a query
_MSI = {"msi", "managedidentity", "systemassignedmanagedidentity", "managedserviceidentity", "userassignedmanagedidentity"}
# host suffix -> Resource Graph type (Microsoft Learn: supported resource types, read 2026-11-27)
_HOSTS = ((".dfs.core.", "microsoft.storage/storageaccounts"), (".blob.core.", "microsoft.storage/storageaccounts"),
          (".database.", "microsoft.sql/servers"), (".vault.", "microsoft.keyvault/vaults"),
          (".sql.azuresynapse.", "microsoft.synapse/workspaces"), (".dev.azuresynapse.", "microsoft.synapse/workspaces"))


@dataclass
class Place:
    """What a linked service says about where its data source is."""

    linked_service: str
    resource_type: Optional[str] = None  # Resource Graph type, when the host names a resource
    resource_name: Optional[str] = None
    subscription: Optional[str] = None  # from an ARM resource id in the linked service
    stated: Optional[str] = None  # typeProperties.tenant as authored (id or domain)
    managed_identity: bool = False


@dataclass
class Entry:
    linked_service: str
    tenant: Optional[str]  # the data source's tenant id, or None when not found
    relation: str  # same | different | unknown (compared with Fabric's tenant)
    evidence: str  # stated | resource id | found in Azure | managed identity | none
    detail: str = ""
    needed: Optional[bool] = None  # whether it still needs a Fabric connection (connections/needs.py) when looked up; None = not known


@dataclass
class Record:
    fabric_tenant: Optional[str]
    factory_tenant: Optional[str]
    entries: list[Entry] = field(default_factory=list)
    read_at: str = ""
    problems: list[str] = field(default_factory=list)  # reads that failed (said, never turned into "same")

    def summary(self) -> dict[str, list[str]]:
        out: dict[str, list[str]] = {"same": [], "different": [], "unknown": []}
        for e in self.entries:
            out[e.relation].append(e.linked_service)
        return out


def place(ls: Any) -> Place:
    """Pure: the evidence one linked service (``AdfLinkedService``) carries in its own definition."""
    p = Place(ls.name, stated=getattr(ls.connection, "tenant", None),
              managed_identity=(ls.authentication_type or "").replace(" ", "").lower() in _MSI)
    host = (ls.endpoint or ls.connection.server or "").strip().lower()
    host = re.sub(r"^[a-z]+://", "", host).split("/")[0].split(":")[0].split(",")[0]
    for suffix, rtype in _HOSTS:
        if suffix in host:
            name = host.split(".")[0]
            if rtype == "microsoft.synapse/workspaces":
                name = name.removesuffix("-ondemand")
            if _NAME.match(name):
                p.resource_type, p.resource_name = rtype, name
            break
    rid = getattr(getattr(ls, "compute", None), "workspace_resource_id", None) or ""
    m = re.search(r"/subscriptions/([0-9a-f-]{36})/", rid, re.IGNORECASE)
    if m:
        p.subscription = m.group(1).lower()
    return p


def decide(places: Iterable[Place], *, fabric_tenant: Optional[str], factory_tenant: Optional[str], sub_tenant: dict[str, str],
           found: dict[str, str], domains: dict[str, str], searched: bool = True) -> list[Entry]:
    """Pure: each linked service's tenant from the strongest evidence, and how it compares with Fabric's.

    ``sub_tenant``: subscription id -> tenant id (``az account list``); ``found``: linked service -> subscription where Resource Graph
    found its resource; ``domains``: tenant domain (lower case) -> tenant id, for the tenants this sign-in knows."""
    out = []
    for p in places:
        tenant, evidence, detail = None, "none", ""
        stated = (p.stated or "").strip().lower()
        if stated.strip("0-") == "":  # the all-zero GUID is a placeholder, not a tenant
            stated = ""
        if stated and _GUID.match(stated):
            tenant, evidence, detail = stated, "stated", "the linked service names its tenant"
        elif stated and stated in domains:
            tenant, evidence, detail = domains[stated], "stated", f"the linked service names the tenant domain {stated}"
        elif p.subscription and p.subscription in sub_tenant:
            tenant, evidence, detail = sub_tenant[p.subscription], "resource id", "its resource id's subscription"
        elif p.linked_service in found and found[p.linked_service] in sub_tenant:
            tenant, evidence, detail = sub_tenant[found[p.linked_service]], "found in Azure", f"{p.resource_name} found in a subscription you can read"
        elif p.managed_identity and factory_tenant:
            tenant, evidence, detail = factory_tenant, "managed identity", "ADF's managed identity reaches only the factory's tenant"
        else:
            detail = ("the linked service names a tenant domain this sign-in does not know" if stated else
                      ("not found in any subscription this sign-in can read" if searched else
                       f"{p.resource_name} could not be looked up: Azure could not be searched in every tenant") if p.resource_name else
                      "nothing in the linked service tells its tenant")
        t = tenant.lower() if tenant else None
        f = (fabric_tenant or "").lower()
        relation = "unknown" if not (t and f) else "same" if t == f else "different"
        out.append(Entry(p.linked_service, t, relation, evidence, detail))
    return out


def graph_query(places: Iterable[Place]) -> Optional[str]:
    """The Resource Graph query that finds the named resources (names checked against a strict pattern first), or None."""
    terms = sorted({(p.resource_type, p.resource_name) for p in places if p.resource_type and p.resource_name and _NAME.match(p.resource_name)})
    if not terms:
        return None
    where = " or ".join(f"(type =~ '{t}' and name =~ '{n}')" for t, n in terms)
    return f"resources | where {where} | project name, type, subscriptionId"


def read(store: Any, pid: str, provider: Any, fabric_tenant: Optional[str], *, post: Optional[Callable[[str, str, dict], dict]] = None) -> Record:
    """Read-only: look up what the linked services do not state, and write the record. ``provider`` is the Azure CLI provider
    (``subscriptions()``, ``tenants()``, ``token(tenant=...)``); ``post(url, token, body)`` sends one Resource Graph query (default:
    ``requests``, to the ARM host only)."""
    from adf2fabric.agent.deployment.verify import Factory
    from adf2fabric.cloud import ARM_ENDPOINT

    disc = store.load_adf_semantic_discovery(pid)
    places = [place(ls) for ls in disc.linked_services]
    problems: list[str] = []
    try:
        subs = provider.subscriptions()
    except Exception as exc:  # noqa: BLE001 - said, and nothing found through subscriptions
        subs = []
        problems.append(f"The Azure subscriptions could not be listed ({type(exc).__name__}): sign in with az login.")
    sub_tenant = {s.id.lower(): (s.tenant_id or "").lower() for s in subs if s.tenant_id}
    # a sign-in without subscriptions in a tenant lists a tenant-level entry whose id is the tenant's own: nothing to search there
    searchable: dict[str, list[str]] = {}
    for sid, tid in sub_tenant.items():
        if sid != tid:
            searchable.setdefault(tid, []).append(sid)
    try:
        domains = {str(t.get("name") or "").lower(): str(t.get("id") or "").lower() for t in provider.tenants() if t.get("id") and t.get("name")}
    except Exception:  # noqa: BLE001 - only stated domains need it
        domains = {}
    proj = store.load(pid)
    factory = Factory.from_source(proj.repository.repository_url if proj.repository else None)
    factory_tenant = sub_tenant.get(factory.subscription.lower()) if factory else None
    found: dict[str, str] = {}
    query = graph_query(p for p in places if not (p.stated or p.subscription))
    if query:
        post = post or _post
        url = f"{ARM_ENDPOINT}/providers/Microsoft.ResourceGraph/resources?api-version={GRAPH_API_VERSION}"
        by_name: dict[tuple[str, str], str] = {}
        for tenant, sids in sorted(searchable.items()):  # a token is per tenant; only its own subscriptions are searched
            try:  # a token for one of the tenant's own subscriptions: the CLI picks the account that holds it. A token asked by tenant
                # uses the default account, which has no session in another account's tenant (2026-12-04: the trial storage stayed unknown)
                data = post(url, provider.token(subscription=sorted(sids)[0]), {"query": query, "subscriptions": sorted(sids)[:1000],
                                                                 "options": {"resultFormat": "objectArray"}})
            except Exception as exc:  # noqa: BLE001 - one tenant that cannot be read hides nothing else; it is said
                why = getattr(getattr(exc, "response", None), "status_code", None)
                text = f"HTTP {why}" if why else str(exc).splitlines()[0][:160] if str(exc) else type(exc).__name__
                problems.append(f"Azure could not be searched in tenant …{tenant[-4:]} ({text}). Sign in to it again (az login --tenant) "
                                "and look again.")
                continue
            for row in data.get("data") or []:
                key = (str(row.get("type", "")).lower(), str(row.get("name", "")).lower())
                by_name.setdefault(key, str(row.get("subscriptionId", "")).lower())
        found = {p.linked_service: by_name[(p.resource_type, p.resource_name)] for p in places
                 if p.resource_type and (p.resource_type, p.resource_name) in by_name}
    rec = Record(fabric_tenant=(fabric_tenant or "").lower() or None, factory_tenant=factory_tenant,
                 entries=decide(places, fabric_tenant=fabric_tenant, factory_tenant=factory_tenant, sub_tenant=sub_tenant, found=found,
                                domains=domains, searched=not problems),
                 read_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), problems=problems)
    try:  # worked out once here: it can need a forecast conversion, too slow for every read of the consultation
        from adf2fabric.connections.needs import needs as connection_needs

        need = connection_needs(store, pid) or {}
        for e in rec.entries:
            n = need.get(e.linked_service.lower())
            e.needed = n.needed if n is not None else None
    except Exception:  # noqa: BLE001 - unknown need: the entry is kept (asked about), never dropped
        pass
    save(store, pid, rec)
    return rec


def _post(url: str, token: str, body: dict) -> dict:
    from urllib.parse import urlsplit

    import requests

    from adf2fabric.cloud import ARM_ENDPOINT

    if urlsplit(url).netloc != urlsplit(ARM_ENDPOINT).netloc:  # the ARM token only ever goes to ARM
        raise ValueError("Refusing to send an ARM token to a non-ARM URL.")
    r = requests.post(url, json=body, headers={"Authorization": f"Bearer {token}"}, timeout=60)
    r.raise_for_status()
    return r.json()


def path(store: Any, pid: str) -> Path:
    return store.project_dir(pid) / "connections" / RECORD


def save(store: Any, pid: str, rec: Record) -> None:
    write_atomic(path(store, pid), json.dumps(asdict(rec), indent=2, sort_keys=True))


def load(store: Any, pid: str) -> Optional[Record]:
    """The saved record, or None when tenants were never looked up (or the file cannot be read)."""
    try:
        data = json.loads(read_text_retry(path(store, pid)))
        return Record(fabric_tenant=data.get("fabric_tenant"), factory_tenant=data.get("factory_tenant"),
                      entries=[Entry(**e) for e in data.get("entries") or []], read_at=data.get("read_at", ""),
                      problems=list(data.get("problems") or []))
    except (FileNotFoundError, ValueError, TypeError):
        return None
