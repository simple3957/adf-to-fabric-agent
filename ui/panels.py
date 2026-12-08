"""The body of each migration step, shown under the step boxes on the Migration page.

Secrets (Connect step): typed into password fields and sent ONLY to the secrets endpoint, held in the API's memory for
30 minutes, never saved and never returned. Everything else goes into the saved choice.
"""

from __future__ import annotations

import streamlit as st

import theme
from api_client import ApiClient, ApiError
import options
from components import STATE_LABELS, call, can, empty_state, intent, read, run_job, short_source, state_badge, status_badge, test_report, typed_confirm
import panels_assist
from journey import PROBLEM_STATES, READY_STATES
import panels_bindings
from panels_ext import explain_for_step, readback
import panels_results


# ---- 1. discover ----------------------------------------------------------------------------------------------------------
def discover(api: ApiClient, pid: str, project: dict | None, found: dict | None) -> None:
    src = (project or {}).get("source") or {}
    st.markdown(f"Source: **{src.get('provider') or '-'}** {short_source(src.get('url'))} · commit `{(src.get('commit') or '-')[:12]}`")
    label = "Run discovery again" if (project or {}).get("has_semantic") else "Run discovery"
    if (project or {}).get("semantic_stale"):
        st.warning("The source changed after discovery last ran, so conversion would use old data. Run discovery again.")
    if st.button(label, type="primary", key="run-discover"):
        for n, stage in enumerate(("discovery", "semantic"), 1):
            job = run_job(lambda s=stage: api.run_stage(pid, s, idempotency_key=intent(f"discover-{s}")), f"Step {n} of 2: {stage}", intent_name=f"discover-{stage}")
            if not job or job["state"] != "succeeded":
                return
        st.rerun()
    if not found:
        empty_state("Nothing discovered yet", "Run discovery to read the pipelines, linked services and runtimes. Nothing is changed in the source.")
        return
    lss, irs = found["linked_services"], found["integration_runtimes"]
    c = st.columns(3)
    c[0].metric("Linked services", len(lss))
    c[1].metric("Integration runtimes", len(irs))
    c[2].metric("Self-hosted runtimes", sum(1 for r in irs if r.get("kind") == "self_hosted"),
                help="These need an on-premises data gateway in Fabric.")
    t1, t2 = st.tabs(["Linked services", "Integration runtimes"])
    t1.dataframe(lss, hide_index=True)
    t2.dataframe(irs, hide_index=True)


# ---- 2. connect -----------------------------------------------------------------------------------------------------------
READY, PROBLEM = READY_STATES, PROBLEM_STATES  # one definition of which connection states count as done / needing attention (journey.py)


def _grid(items: list, render) -> None:
    """Lay ``items`` out two to a row so a form is not one long column."""
    for i in range(0, len(items), 2):
        for col, item in zip(st.columns(2), items[i:i + 2]):
            with col:
                render(item)


def share_targets(siblings: list[dict] | None, method_id: str, method: dict) -> list[dict]:
    """The other linked services of the same connector type that can take the answer just given, so it is asked once for the type.

    Never an existing-connection id (it belongs to one account), and only services where that sign-in method is offered."""
    if any(f["name"] == "connection_id" for f in method.get("fields", [])):
        return []
    return [s for s in (siblings or []) if method_id in {o["id"] for o in s.get("auth_options", []) if o.get("available")} and not _needs_own_answer(s)]


def _needs_own_answer(card: dict) -> bool:
    """A service whose answer is not the same as its siblings': it reaches its data through a gateway, or a required server value is not in the source."""
    if (card.get("runtime") or {}).get("fabric_path") not in (None, "cloud_connection"):
        return True
    return any(f.get("required") and not f.get("value") for f in card.get("endpoint_fields", []))


def state_text(card: dict) -> str:
    """The status words for a card. 'Test failed' is only true after a test: a card that merely lacks a required value says so instead."""
    if card.get("state") == "validation_failed" and card.get("missing"):
        return "Needs details"
    return STATE_LABELS.get(card["state"], (card["state"],))[0]


def preferred_method(usable: list[dict], secrets_from: str | None, matches: int = 0) -> str | None:
    """The sign-in method the form starts on, from where the person said the secrets come from. A saved choice always wins over this.
    'Reuse existing connections' starts on the existing connection only when Fabric has one that fits (``matches``): with none, the
    person would be sent to a list with nothing to choose (2026-11-27)."""
    if secrets_from == "keyvault":
        return next((o["id"] for o in usable if o.get("key_vault")), None)
    if secrets_from == "existing" and matches:
        return next((o["id"] for o in usable if o["id"] == "existing_connection"), None)
    return None


def vault_default(field: str, card: dict, settings: dict | None) -> str:
    """What the Key Vault form starts with: the vault ADF used for this service, else the one named in the consultation; the secret's name from ADF."""
    hint = card.get("key_vault_hint") or {}
    if field == "vault_url":
        return hint.get("vault_url") or (settings or {}).get("key_vault_url") or ""
    if field == "secret_name":
        return hint.get("secret_name") or ""
    return ""


def _editor(api: ApiClient, pid: str, card: dict, known: dict[str, str], siblings: list[dict] | None = None, settings: dict | None = None) -> None:
    """The one linked service being set up: its state once, the few facts that matter, and one form."""
    name = card["name"]
    held = set(card.get("secrets_held", []))
    st.markdown(f"#### {name} &nbsp; {':orange-badge[Needs details]' if state_text(card) == 'Needs details' else state_badge(card['state'])}" + (" 🔑" if held else ""))
    st.caption(f"{card.get('adf_type') or '?'} → {card.get('connector_label') or 'no matching Fabric connector'}"
               f"{' (' + card['fabric_connection_type'] + ')' if card.get('fabric_connection_type') else ''}"
               f" · authored auth: {card.get('authentication_type') or '-'}")
    if card["state"] == "not_needed":  # what replaced its activities is made by the tool: nothing to set up, nothing to ask
        st.success(" ".join(card.get("next_steps") or ["No converted activity uses it, so no Fabric connection is needed."]))
        return
    if card.get("planned"):  # the tool decided by itself (a matching connection, or ADF's own sign-in); Create in Fabric carries it out
        st.success(f"**The tool does this:** {card['planned']} Press **Create in Fabric** below; nothing to fill in.")
        if not st.toggle("Choose differently", key=f"diff-{name}"):
            return
    if not card.get("supported"):
        # one message: the card's own missing/warning/next-step lines say the same thing for a type with no connector
        st.warning("No automatic Fabric connector for this type. Create the connection in Fabric, then choose "
                   "'Use an existing Fabric connection' below, or handle it manually.")
    else:
        problems = [*card.get("missing", []), *card.get("warnings", [])]
        if problems:
            st.warning("\n".join(f"- {x}" for x in problems))
        if card.get("next_steps"):
            st.info("**Next:** " + " ".join(card["next_steps"]))

    options = card.get("auth_options", [])
    usable = [o for o in options if o.get("available")]
    blocked = [o for o in options if not o.get("available")]
    chosen = card.get("choice") or {}
    # A linked service need not get a connection: skipping is a decision, accepted as done. Pipelines that use it keep an
    # unbound placeholder and the deploy says so.
    skipped = chosen.get("method") == "skip"
    if skipped and not st.session_state.get(f"reopen-{name}"):
        st.info("Skipped: no Fabric connection will be created or bound for this linked service.")
        if st.button("Set up a connection after all", key=f"reopen-btn-{name}"):
            st.session_state[f"reopen-{name}"] = True
            st.rerun()
        return
    if skipped:  # reopened: the stored choice is still "skip" until something is saved, so offer the way back
        if st.button("Keep it skipped", key=f"keep-skip-{name}", help="Nothing is saved: it stays skipped."):
            st.session_state.pop(f"reopen-{name}", None)
            st.rerun()
    else:
        if st.button("Skip this one: it needs no connection", key=f"skip-{name}",
                     help="Nothing is created for it. Pipelines that use it stay unbound until you bind it."):
            if call(api.set_choice, pid, name, "skip") is not None:
                st.rerun()
    if not usable:
        st.caption("No sign-in method can be set up for this linked service here; skip it, or bind it by hand.")
        return
    ids = [o["id"] for o in usable]
    method_id = st.selectbox("How should Fabric sign in?", ids, key=f"m-{name}",
                             index=ids.index(chosen["method"]) if chosen.get("method") in ids else
                             ids.index(preferred_method(usable, (settings or {}).get("secrets_from"), len(card.get("existing_matches") or [])) or ids[0]),
                             format_func=lambda i: next(o["label"] for o in usable if o["id"] == i))
    method = next(o for o in usable if o["id"] == method_id)
    if method.get("notes"):
        st.caption(method["notes"])
    if not method.get("api_creatable", True):
        st.info("This kind of connection can't be created automatically. Create it in the Fabric portal, "
                "then choose 'existing connection'.")

    with st.form(f"f-{name}", clear_on_submit=True, border=False):
        endpoint: dict = {}

        def endpoint_field(f: dict) -> None:
            current = (chosen.get("endpoint") or {}).get(f["name"]) or f.get("value") or ""
            help_ = f"from: {f.get('source')}"
            if f.get("candidates"):
                opts = list(dict.fromkeys([current, *f["candidates"]] if current else f["candidates"]))
                endpoint[f["name"]] = st.selectbox(f["label"], opts, key=f"e-{name}-{f['name']}", help=help_)
            else:
                endpoint[f["name"]] = st.text_input(f["label"] + (" *" if f.get("required") else ""), value=current,
                                                    key=f"e-{name}-{f['name']}", help=help_)

        _grid(card.get("endpoint_fields", []), endpoint_field)
        values: dict = {}
        secrets: dict = {}

        def method_field(f: dict) -> None:
            label = f["label"] + (" *" if f.get("required") else "")
            if f["kind"] == "secret":
                state = "held for this session" if f["name"] in held else "not given"
                secrets[f["name"]] = st.text_input(f"{label} ({state})", type="password", key=f"s-{name}-{f['name']}",
                                                   help="Kept in the accelerator's memory for 30 minutes. Never saved or shown again.")
            elif f["name"] == "connection_id":
                current = (chosen.get("values") or {}).get("connection_id", "")
                names = {f"{n} · {i[:8]}…": i for n, i in known.items()}
                labels = ["- choose a Fabric connection -", *names]
                at = next((k for k, v in names.items() if v == current), labels[0])
                kind = card.get("fabric_connection_type") or "matching"
                picked = st.selectbox(f"Fabric connection ({kind}) *", labels, index=labels.index(at), key=f"c-{name}",
                                      help=f"Existing {kind} connections in your Fabric workspace. Only the same type is listed.")
                if current and current not in names.values():
                    st.warning("The saved connection ID isn't one of this type's known connections.")
                pasted = st.text_input("…or paste a connection ID", value="" if current in names.values() else current,
                                       key=f"v-{name}-connection_id",
                                       help="Fabric: Settings ⚙ → Manage connections and gateways → the connection → Settings.")
                values["connection_id"] = pasted.strip() or names.get(picked, "")
            else:
                values[f["name"]] = st.text_input(label, value=(chosen.get("values") or {}).get(f["name"]) or vault_default(f["name"], card, settings),
                                                  key=f"v-{name}-{f['name']}", help=f.get("help") or None)

        _grid(method.get("fields", []), method_field)
        display = st.text_input("Fabric connection name (optional)", value=chosen.get("display_name") or "", key=f"d-{name}")
        # The same questions for every service of one connector type are answered once: an existing-connection id belongs to one account, so it is never shared.
        same_as = share_targets(siblings, method_id, method)
        left_out = [s["name"] for s in (siblings or []) if s not in same_as]
        same = bool(same_as) and st.checkbox(
            f"Use this sign-in method and these details for the {len(same_as)} other {card.get('connector_label') or 'matching'} linked service(s) still to do",
            value=True, key=f"same-{name}", help="Each keeps its own server or account from the source. Applies to: " + ", ".join(s["name"] for s in same_as[:8]) +
            (" …" if len(same_as) > 8 else "") + ". You can still change any of them afterwards.")
        if same_as and left_out:
            st.caption("Not included, because each needs its own answer (a gateway, a server that is not in the source, or no such method): " + ", ".join(left_out[:8]))
        a, b, _ = st.columns([1, 1.7, 6])
        save = a.form_submit_button("Save")
        save_test = b.form_submit_button("Save and test", type="primary")
        if save or save_test:
            saved = call(api.set_choice, pid, name, method_id, {k: v for k, v in endpoint.items() if v},
                         {k: v for k, v in values.items() if v}, display or None)
            if saved is not None:
                for field, value in secrets.items():
                    if value:
                        call(api.put_secret, pid, name, field, value)
                for sib in (same_as if same else []):
                    own = {f["name"]: f["value"] for f in sib.get("endpoint_fields", []) if f.get("value")}
                    if call(api.set_choice, pid, sib["name"], method_id, own, {k: v for k, v in values.items() if v}, None) is not None:
                        for field, value in secrets.items():
                            if value:
                                call(api.put_secret, pid, sib["name"], field, value)
                if save_test:
                    st.session_state["conn_test"] = (name, call(api.test_connection, pid, name))
                st.rerun()
    shown = st.session_state.get("conn_test")
    if shown and shown[0] == name and shown[1]:
        test_report(shown[1])

    rt = card.get("runtime") or {}
    with st.expander("Details"):
        if rt:
            st.markdown(f"Runtime `{rt.get('runtime_name') or 'default Azure'}` ({rt.get('runtime_kind')}) → Fabric path: "
                        f"**{(rt.get('fabric_path') or '-').replace('_', ' ')}**")
            if rt.get("recommendation"):
                st.caption(rt["recommendation"])
            for r in rt.get("requirements", []):
                st.caption(f"• {r}")
        if blocked:
            st.markdown("**Unavailable sign-in methods**")
            for o in blocked:
                st.caption(f"• {o['label']}: {o.get('reason') or 'not available'}")
        if card.get("existing_matches"):
            st.markdown(f"**Existing Fabric connections that may fit ({len(card['existing_matches'])})**")
            st.dataframe([{"Connection": m.get("display_name"), "Type": m.get("type") or m.get("connection_type") or ""} for m in card["existing_matches"]], hide_index=True)
        if card.get("used_by_activities"):
            st.markdown(f"**Used by {len(card['used_by_activities'])} activity(ies)**")
            st.dataframe(card["used_by_activities"], hide_index=True)


def _what_happens(card: dict) -> str:
    """One line for the table: what the tool does for this linked service, or what it needs from the person."""
    if card["state"] == "not_needed":
        return "Nothing to set up: " + (card.get("next_steps") or [""])[0].removeprefix("No Fabric connection is needed: ")
    if card.get("planned"):
        return card["planned"]
    choice = card.get("choice") or {}
    if choice.get("method") == "skip":
        return "Skipped by choice"
    if card["state"] in ("connection_configured", "connection_tested"):
        cid = (choice.get("values") or {}).get("connection_id")
        named = next((m.get("display_name") for m in card.get("existing_matches", []) if cid and m.get("id") == cid), None)
        return f"Uses the Fabric connection '{named}'" if named else "Set: " + (choice.get("method") or "").replace("_", " ")
    return "Needs you: choose how Fabric signs in (select the row)"


def _apply_table(res: dict) -> None:
    made = sum(1 for i in res.get("items", []) if i.get("action") == "created")
    bound = sum(1 for i in res.get("items", []) if i.get("bound"))
    st.markdown(theme.badge("Preview: nothing was created", "info") if res.get("dry_run")
                else theme.badge(f"Applied: {made} created in Fabric · {bound} bound", "success"), unsafe_allow_html=True)
    if res.get("pipeline_connection"):
        st.caption(res["pipeline_connection"])
    st.dataframe([{"linked service": i["linked_service"], "action": i["action"], "bound": i["bound"],
                   "Fabric validated": i["fabric_validated"], "detail": i["detail"]} for i in res.get("items", [])], hide_index=True)
    for i in res.get("items", []):
        for a in i.get("actions", []):
            st.caption(f"• {i['linked_service']}: {a}")


def fabric_read_notice(read: dict | None) -> None:
    """Say why the 'existing connection' list may be empty: no Fabric sign-in, a read that failed, or nothing visible to this account."""
    read = read or {}
    state = read.get("state")
    if state in ("not_connected", "unreadable") or (state == "ok" and not read.get("connections")):
        text = {"not_connected": "Fabric is not connected for this session, so existing connections can't be listed.",
                "unreadable": "Fabric's connections could not be read, so the list of existing ones is empty.",
                "ok": "Fabric returned no connections for this account."}[state]
        st.warning(f"{text} {read.get('todo', '')}".strip())
        if read.get("detail") and state != "ok":
            st.caption(f"Reason: {read['detail']}")


def connect(api: ApiClient, pid: str, cards: list[dict] | None, workspace_id: str | None) -> None:
    if not cards:
        st.info("No linked services found." if cards == [] else "Run discovery first.")
        return
    fabric_read_notice((getattr(api, "fabric_read", None) or {}).get(pid))
    settings = options.agreed(api, pid)  # the saved consultation answers: where secrets come from, which vault, one tenant or two
    other = (settings or {}).get("cross_tenant_services") or []
    if other:  # found per linked service (Consult: Find tenants): said where it is true, not for every connection
        st.info(f"In another tenant than Fabric: {', '.join(other)}. A workspace identity or Entra sign-in cannot reach them; use a service "
                "principal or a key (or Key Vault) for those.")
    elif (settings or {}).get("cross_tenant"):
        st.info("Source data and Fabric are in different tenants, so a workspace identity or Entra sign-in cannot reach the other side. "
                "Use a service principal or a key (or Key Vault) below.")
    # Only the linked services that need a connection are listed (2026-12-04, the user's rule: show only what needs a decision); the
    # others are named once, closed, with what replaced them
    unneeded = [c for c in cards if c["state"] == "not_needed"]
    cards = [c for c in cards if c["state"] != "not_needed"]
    if unneeded:
        with st.expander(f"{len(unneeded)} linked service(s) need no Fabric connection"):
            st.dataframe([{"Linked service": c["name"], "Why": _what_happens(c)} for c in unneeded], hide_index=True)
    if not cards:
        st.success("No linked service needs a Fabric connection.")
        _pipeline_connection(api, pid)
        return
    ready = sum(1 for c in cards if c["state"] in READY)
    problems = sum(1 for c in cards if c["state"] in PROBLEM)
    auto = sum(1 for c in cards if c.get("planned"))
    st.markdown(f"**{len(cards)} linked service(s) need a Fabric connection**"
                + (f" · {auto} set up by the tool" if auto else "")
                + (f" · {problems} need attention" if problems else "")
                + (f" · {len(cards) - ready - problems} need you" if len(cards) - ready - problems else ""))
    # Existing Fabric connections seen on any card, keyed by Fabric connection type so a storage linked service is never
    # offered a SQL connection (and vice versa).
    known: dict[str, dict[str, str]] = {}
    for c in cards:
        for m in c.get("existing_matches", []):
            known.setdefault(c.get("fabric_connection_type") or "?", {})[m["display_name"]] = m["id"]

    rows = [{"Linked service": c["name"], "Fabric connector": c.get("connector_label") or "none", "Status": state_text(c),
             "What happens": _what_happens(c)} for c in cards]
    event = st.dataframe(rows, hide_index=True, on_select="rerun", selection_mode="single-row", key="conn-table", width="stretch",
                         column_config={"Linked service": st.column_config.TextColumn(width="medium"),
                                        "Fabric connector": st.column_config.TextColumn(width="medium"),
                                        "Status": st.column_config.TextColumn(width="small"),
                                        "What happens": st.column_config.TextColumn(width="large")})
    picked = event.selection.rows
    todo = [i for i, c in enumerate(cards) if c["state"] not in READY]
    first_open = next((i for i in todo if cards[i]["state"] != "manual_action_required"), todo[0] if todo else None)  # start where something can be done
    card = cards[picked[0] if picked else (first_open if first_open is not None else 0)]
    if not picked:
        st.caption("Showing the first one still to do. Select a row above to set up another." if first_open is not None
                   else "Every linked service is set. Select a row above to change one.")
    with st.container(border=True):
        kind = card.get("fabric_connection_type")
        _editor(api, pid, card, known.get(kind or "?", {}),
                [c for c in cards if c["name"] != card["name"] and kind and c.get("fabric_connection_type") == kind and c["state"] not in READY], settings)
    _pipeline_connection(api, pid)

    st.markdown("#### Create the connections in Fabric")
    if not workspace_id:
        st.warning("Connect a Fabric workspace on the **Connections** page first.")
    names = st.session_state.get("apply-names", [])
    auto = True  # the tool's own decisions (a matching connection, ADF's own sign-in) are what Create in Fabric carries out
    sig = (tuple(sorted(names)), auto, workspace_id)
    prev = st.session_state.get("apply_preview")
    valid = bool(prev and prev["sig"] == sig)
    a, b, c = st.columns([1, 1.4, 1])
    if a.button("Preview", key="apply-dry", disabled=not workspace_id, help="Shows what would be created. Changes nothing."):
        res = call(api.apply_connections, pid, names, dry_run=True, auto_match=auto, workspace_id=workspace_id)
        if res:
            st.session_state.apply_preview = {"sig": sig, "res": res}
            st.session_state.pop("apply_result", None)
            st.rerun()
    allowed = can("migration:execute")
    sure = typed_confirm("Create these connections in Fabric", "CREATE", "apply-confirm", disabled=not (workspace_id and valid and allowed))
    if b.button("Create in Fabric", type="primary", key="apply-go", disabled=not (workspace_id and valid and allowed and sure),
                help=None if (valid and allowed and sure) else ("Your role cannot change Fabric (needs migration:execute)." if not allowed
                                                              else "Run Preview first, then type CREATE.")):
        res = call(api.apply_connections, pid, names, dry_run=False, auto_match=auto, workspace_id=workspace_id, confirm=True)
        if res:
            st.session_state.apply_result = res
            st.session_state.pop("apply_preview", None)
            st.rerun()
    with c.popover("More", width="stretch"):
        st.multiselect("Only these linked services (empty = all)", [x["name"] for x in cards], key="apply-names")
        if st.button("Set up workspace identity", disabled=not workspace_id, key="apply-wi",
                     help="Needed by connections that sign in as the workspace."):
            out = call(api.provision_workspace_identity, pid, workspace_id, True)
            if out:
                (st.success if out.get("provisioned") else st.error)(out.get("next") or out.get("error") or str(out))
        if st.button("Build connections report", key="apply-report"):
            rep = call(api.connections_report, pid)
            if rep:
                st.session_state.conn_report = rep["markdown"]
        if st.button("Forget all secrets for this project", key="apply-forget"):
            n = call(api.clear_secrets, pid)
            if n is not None:
                st.success(f"Cleared {n} secret(s).")
        st.caption("🔒 Passwords and keys are never saved: they stay in the accelerator's memory for 30 minutes.")
    if valid:
        _apply_table(prev["res"])
    elif st.session_state.get("apply_result"):
        _apply_table(st.session_state.apply_result)
    if st.session_state.get("conn_report"):
        with st.expander("Connections report"):
            st.markdown(st.session_state.conn_report)


def convert_verdict(result: dict) -> tuple[str, str]:
    """One plain sentence for a conversion, from its counts: 'partial' was shown whenever any activity had a difference to check, which read as
    'not everything is converted' although nothing was blocked or left manual (changed 2026-11-18)."""
    counts = result.get("status_counts") or {}
    pipes = result.get("pipelines") or []
    waiting = result.get("waiting", 0)  # blocked only until Deploy creates their generated notebook: not a dead end (2026-11-19)
    blocked, manual, failed = max(counts.get("blocked", 0) - waiting, 0), counts.get("manual_required", 0), counts.get("failed", 0)
    diff = counts.get("converted_with_differences", 0)
    total = sum(counts.values())
    invalid = [p["name"] for p in pipes if not p.get("structurally_valid")]
    if not total:
        return "Nothing was converted", "warning"
    if not (blocked or manual or failed or invalid):
        text = (f"Everything is converted: {len(pipes)} pipeline(s), {total} activities"
                + (f"; {diff} activit{'y has' if diff == 1 else 'ies have'} differences to check" if diff else ""))
        if waiting:
            return (f"Converted as far as it can before Deploy: {len(pipes)} pipeline(s), {total} activities; {waiting} wait{'s' if waiting == 1 else ''} "
                    "for a Fabric notebook that Deploy creates"), "info"
        return text, "success"
    left = ", ".join(x for x in (f"{blocked} blocked" if blocked else "", f"{manual} need manual work" if manual else "",
                                 f"{failed} failed" if failed else "", f"{len(invalid)} pipeline(s) not valid" if invalid else "") if x)
    return f"Not everything is converted: {left} (of {total} activities)", "warning"


# ---- 3. convert -----------------------------------------------------------------------------------------------------------
def convert(api: ApiClient, pid: str, result: dict | None) -> None:
    import panels_ext

    panels_ext.code_translation(api, pid)  # notebooks first: the converted pipelines point at them (moved from Review, 2026-11-25)
    st.caption("'Converted' is not the same as 'ready to run': a pipeline is ready only when all its connections are bound. "
               "Apply connections in the Connect step first.")
    brief = options.agreed(api, pid)
    known = [p["name"] for p in (call(api.inventory, pid) or {}).get("pipelines", [])]
    ver = brief["version"] if brief else 0
    with options.card("convert", "Conversion options", "What this run converts and how. A choice here is for this run only.", options.source_label(brief)):
        pipes = options.scope_picker(pid, known, f"conv-pipes-{pid}-{ver}", brief)
        options.seed(f"conv-store-{pid}-{ver}", "lakehouse" if (brief or {}).get("lakehouse") else "connections")
        route = st.radio("Storage", ["connections", "lakehouse"], key=f"conv-store-{pid}-{ver}", horizontal=True,
                         format_func=lambda v: {"connections": "Keep Fabric connections to the original storage",
                                                "lakehouse": "Repoint to a lakehouse through OneLake shortcuts"}[v],
                         help="Repointing reads and writes a lakehouse for CSV and Parquet datasets (Copy, Lookup, GetMetadata). Others stay on their connection, "
                              "each with the reason. Run the storage map first so the shortcuts are planned.")
        lake, problem = "", ""
        if route == "lakehouse":
            options.seed(f"conv-lake-{pid}-{ver}", (brief or {}).get("lakehouse") or "")
            lake = st.text_input("Lakehouse name", key=f"conv-lake-{pid}-{ver}", placeholder="e.g. LH_Migration").strip()
            problem = options.lakehouse_problem(lake)
            if problem:
                st.error(problem)
        options.seed(f"conv-recon-{pid}-{ver}", bool((brief or {}).get("apply_reconstruction")))
        recon = st.checkbox("Apply the safe reconstruction proposals for incomplete pipelines (every inferred element is marked)",
                            key=f"conv-recon-{pid}-{ver}", help="Off: incomplete pipelines stay blocked until the source is fixed.")
        offer = panels_assist.accepted(api, pid)
        assisted = False
        if offer:
            assisted = st.checkbox(f"Use the accepted model-assisted drafts ({len(offer)}: {', '.join(offer[:3])}{'...' if len(offer) > 3 else ''})",
                                   key=f"conv-assisted-{pid}", help="Each replaces that pipeline's original source for this conversion. The converter is still deterministic, "
                                                                     "the original file is unchanged, and every such pipeline is marked in the report.")
    if st.button("Convert again" if result else "Convert", type="primary", key="conv-go", disabled=bool(problem)):
        job = run_job(lambda: api.run_stage(pid, "convert", pipelines=pipes, lakehouse=lake if route == "lakehouse" else "", apply_reconstruction=recon,
                                            assisted=assisted, idempotency_key=intent("convert-step")), "Stage: convert", intent_name="convert-step")
        if job and job["state"] == "succeeded":
            st.session_state.setdefault("conversion", {})[pid] = job["result"]
            st.rerun()
    if not result:
        panels_assist.section(api, pid)
        return
    verdict, kind = convert_verdict(result)
    st.markdown(theme.badge(verdict, kind), unsafe_allow_html=True)
    st.markdown(f"Connection bindings "
                f"{'used' if result.get('resolutions_used') else '**not applied yet**'} · "
                f"{result.get('compatibility_findings', 0)} compatibility finding(s)")
    counts = result.get("status_counts") or {}
    if counts:
        short = {"converted_with_differences": "with differences", "manual_required": "manual work"}  # a long label is cut off in a narrow tile
        shown = dict(counts)
        if result.get("waiting"):
            shown["blocked"] = max(shown.get("blocked", 0) - result["waiting"], 0)
            shown["waiting"] = result["waiting"]
        for col, (k, n) in zip(st.columns(len(shown)), shown.items()):
            col.metric(short.get(k, k.replace("_", " ")), n)
    rows = [{"pipeline": p["name"], "status": ("waiting for its notebook" if p.get("waiting") and p["status"] == "blocked" else p["status"].replace("_", " ")), "structurally valid": "✅" if p["structurally_valid"] else "❌",
             "ready to run": "✅" if p["runtime_ready"] else "⬜"} for p in result.get("pipelines", [])]
    clean = all(p["structurally_valid"] and p["runtime_ready"] and p["status"] == "converted" for p in result.get("pipelines", []))
    with st.expander(f"{len(rows)} pipeline(s)" + (": all converted and ready to run" if clean else ""), expanded=not clean or len(rows) <= 5):
        st.dataframe(rows, hide_index=True)
    triggers = list({t["name"]: t for t in result.get("triggers", [])}.values())
    if triggers:
        st.markdown("##### Triggers")
        st.dataframe([{"trigger": t["name"], "type": t.get("type") or "?", "Fabric schedule": str(t.get("schedule", "manual")).replace("_", " "),
                       "what to do": t.get("action") or ""} for t in triggers], hide_index=True)
        st.caption("Schedules are created switched off and never duplicated. 'manual' means it must be recreated by hand in Fabric.")
    _source_checks(result.get("preflight", []))
    open_ids = [u for u in result.get("unbound") or [] if u != "workspace"]  # the workspace id is filled in at deploy: not something to set here
    if open_ids:
        st.info(f"{len(open_ids)} item(s) still open ({', '.join(open_ids[:5])}): pipelines that need them are not ready to run. "
                "Notebooks the tool generated are created by Deploy; convert again afterwards and they are bound.")
    panels_bindings.section(api, pid, result.get("unbound") or [])
    explain_for_step(api, pid, "convert")
    if result.get("filled_at_deploy"):
        st.caption(f"{len(result['filled_at_deploy'])} child pipeline id(s) are filled in automatically when you deploy.")
    if result.get("assisted"):
        st.info("Converted from a reviewed model-assisted edit of the source (the original file is unchanged): " + ", ".join(f"`{n}`" for n in result["assisted"]))
    panels_assist.section(api, pid)


def _source_checks(findings: list[dict]) -> None:
    """Problems (error, warning) stay in view. Notes (info) of one kind are one entry inside one expander, so many of the same note are one."""
    for f in (x for x in findings if x.get("severity") in ("error", "warning")):
        {"error": st.error, "warning": st.warning}[f["severity"]](f"**{f['subject']}**: {f['message']}  \n*Fix:* {f['fix']}")
    notes: dict[str, list[dict]] = {}
    for f in (x for x in findings if x.get("severity") not in ("error", "warning")):
        notes.setdefault(f.get("code") or f["message"], []).append(f)
    if notes:
        with st.expander(f"{len(notes)} note(s) about the source, nothing blocked"):
            for group in notes.values():
                where = "; ".join(f"{p}: {x['subject']}" if p else x["subject"] for x in group for p in (x.get("pipelines") or [""]))
                st.markdown(f"**{group[0]['message']}**  \n*Where:* {where}  \n*Fix:* {group[0]['fix']}")


# ---- 4. deploy ------------------------------------------------------------------------------------------------------------
def extras_defaults(brief: dict | None, conversion: dict | None) -> dict:
    """Which of the extras Deploy offers (schedules, Copy jobs) and their starting values. Schedules follow the approved brief
    ('Recreate them switched off' or 'Leave them out'); without one, the Consult recommendation (switched off). Copy jobs are ticked when
    the project has any: a created Copy job does not run until someone runs it or enables its schedule, which is created disabled."""
    conv = conversion or {}
    has_sched = bool(conv.get("schedules"))
    return {"schedules": has_sched, "schedules_on": has_sched and (bool(brief.get("schedules")) if brief else True),
            "copy_jobs": bool(conv.get("copy_jobs")), "copy_jobs_on": bool(conv.get("copy_jobs"))}


def deploy(api: ApiClient, pid: str, dest: dict, conversion: dict | None, result: dict | None) -> None:
    if not dest.get("workspace_id"):
        st.warning("Connect a Fabric workspace on the **Connections** page first.")
        return
    if dest.get("provider", "azure_cli") != "azure_cli":
        st.warning("Deploying uses the Azure CLI sign-in. Switch the destination to Azure CLI on the **Connections** page.")
    st.markdown(f"Target: the Fabric workspace you connected (…{dest['workspace_id'][-6:]})")
    known = [p["name"] for p in (conversion or {}).get("pipelines", [])]
    brief = options.agreed(api, pid)
    ver = brief["version"] if brief else 0
    with options.card("deploy", "Deployment options", "What is published, and how. Deploying always starts with a dry run of exactly these pipelines.",
                      options.source_label(brief)):
        pipes = options.scope_picker(pid, known, f"dep-pipes-{pid}-{ver}", brief)
        children = st.checkbox("Include child pipelines they call", value=True, key="dep-children",
                               help="A caller is refused unless every child is selected or already in the workspace.")
        unbound = st.checkbox("Allow unbound connections (not recommended)", value=False, key="dep-unbound",
                              help="Deploys pipelines whose connections aren't set yet. They won't run until fixed.")
        overwrite = st.checkbox("Overwrite pipelines this project did not deploy", value=False, key="dep-overwrite",
                                help="A pipeline of the same name made by hand in Fabric, or by another project, is replaced. Check it in Fabric "
                                     "first: what was changed there is lost. Pipelines this project deployed before are always updated.")
        ex = extras_defaults(brief, conversion)
        sched = jobs = False
        if ex["schedules"]:
            n = sum((conversion or {})["schedules"].values())
            options.seed(f"dep-sched-{pid}-{ver}", ex["schedules_on"])
            sched = st.checkbox(f"Create the schedules, switched off ({n} from ADF triggers)", key=f"dep-sched-{pid}-{ver}",
                                help="Each deployed pipeline gets the schedules made from its ADF triggers, switched off so nothing runs twice "
                                     "while ADF still runs. A schedule that already exists is left as it is. Switch them on in Fabric at cutover.")
        if ex["copy_jobs"]:
            options.seed(f"dep-cj-{pid}-{ver}", ex["copy_jobs_on"])
            jobs = st.checkbox(f"Create the Copy jobs ({len(conversion['copy_jobs'])} from ADF change data capture)", key=f"dep-cj-{pid}-{ver}",
                               help="A Copy job in CDC mode per ADF change data capture resource, with its schedule switched off. A Copy job "
                                    "already in the workspace is never changed (that would reset its position). It does not run until "
                                    "someone runs it or switches its schedule on, after stopping the ADF change data capture.")
    refused = (read(api, "brief", pid) or {}).get("deploy_refused") or ""
    if refused:  # the server refuses the real deploy for this workspace: say so before the dry run, not after the last click
        st.error("The real deploy to this workspace will be refused. " + refused)
    a, b = st.columns(2)
    stage = None
    a.markdown(theme.badge("Dry run: changes nothing", "info"), unsafe_allow_html=True)
    if a.button("Dry run", type="primary", key="dep-dry"):
        stage = "deploy_dry_run"
    if st.session_state.pop("dep-autorun", False):
        stage = "deploy_dry_run"
    refused = [r["name"] for r in (result or {}).get("results", []) if r.get("action") in ("failed", "refused")]
    sig = (tuple(sorted(pipes)), bool(children), bool(unbound), bool(overwrite), bool(sched), bool(jobs))
    stale_dry = bool(result) and not result.get("applied") and st.session_state.get("deploy_sig", {}).get(pid) != sig
    dry_done = bool(result) and not refused and not stale_dry  # the server wants a dry run of these pipelines and options with nothing refused
    if stale_dry:
        st.info("The scope or options changed since the last dry run. Run the dry run again before deploying.")
    not_ours = (result or {}).get("not_ours") or []
    if result and not result.get("applied") and not_ours:
        st.warning(f"{len(not_ours)} pipeline(s) already exist in the workspace and were not deployed by this project: "
                   f"{', '.join(not_ours[:6])}{' …' if len(not_ours) > 6 else ''}. Deploying would replace them. Check them in Fabric; to replace "
                   "them, tick 'Overwrite pipelines this project did not deploy' and run the dry run again. Otherwise leave them out.")
    if result and not result.get("applied") and refused:
        why = {r["name"]: (r.get("detail") or "").removeprefix("not pushed: ") for r in result["results"] if r.get("action") in ("failed", "refused")}
        st.warning(f"The dry run refused {len(refused)} pipeline(s). Fix the cause, or leave them out, and run the dry run again; the real "
                   "deploy unlocks only after a clean one.\n\n" + "\n".join(f"- **{theme.esc(n)}**: {theme.esc(why.get(n, '')[:220])}" for n in refused[:6])
                   + (f"\n- … and {len(refused) - 6} more (table below)" if len(refused) > 6 else ""))
        passed = [r["name"] for r in result["results"] if r.get("action") not in ("failed", "refused") and r["name"] in known]
        if passed:
            def _only_passed(names=passed):  # set before the picker is drawn on the next run
                st.session_state[f"dep-pipes-{pid}-{ver}"] = names
                st.session_state.setdefault("scope", {})[pid] = names
                st.session_state["dep-autorun"] = True
            st.button(f"Leave out the refused and dry-run the other {len(passed)}", key="dep-only-passed", on_click=_only_passed,
                      help="Narrows the scope to the pipelines that passed and runs the dry run again. The refused ones stay unconverted for Fabric until their cause is fixed.")
    b.markdown(theme.badge("Deploy: changes Fabric", "warning"), unsafe_allow_html=True)
    b.caption("Creates or updates the dry-run pipelines in Fabric. Unlocks after a clean dry run of the same pipelines and options.")
    asking = st.session_state.get("dep-ask") == (pid, sig)  # a second click confirms: the question names exactly what will be deployed
    if not asking and b.button("Deploy", disabled=not (dry_done and can("migration:execute")) or bool(refused), key="dep-go",
                               help="Refused for this workspace: see the message above." if refused else
                               None if can("migration:execute") else "Your role cannot deploy (needs migration:execute)."):
        st.session_state["dep-ask"] = (pid, sig)
        st.rerun()
    if asking:
        n = len([r for r in (result or {}).get("results", []) if r.get("action") not in ("failed", "refused")])
        waits = [r for r in (result or {}).get("results", []) if r.get("action") == "pending"]
        new_s = sum(1 for x in (result or {}).get("schedules") or [] if x.get("action") == "create")
        new_j = sum(1 for x in (result or {}).get("copy_jobs") or [] if x.get("action") == "create")
        b.warning(f"Deploy {n} pipeline(s) to Fabric for real? This creates or updates them in the workspace."
                  + (f" It also creates {new_s} schedule(s), switched off." if new_s else "")
                  + (f" It also creates {new_j} Copy job(s) (schedules switched off)." if new_j else "")
                  + (f" {len(waits)} of them run generated notebooks this workspace does not have yet: Deploy first creates those notebooks "
                     "here (you are recorded as accepting them) and converts again with their ids." if waits else ""))
        yes, no = b.columns(2)
        if yes.button("Yes, deploy", type="primary", key="dep-yes", disabled=not (dry_done and can("migration:execute"))):
            st.session_state.pop("dep-ask", None)
            stage = "deploy_apply"
        if no.button("Cancel", key="dep-no"):
            st.session_state.pop("dep-ask", None)
            st.rerun()
    if stage:
        job = run_job(lambda: api.run_stage(pid, stage, pipelines=pipes, with_children=children, allow_unbound=unbound, confirm=(stage == "deploy_apply"),
                                            idempotency_key=intent(stage), allow_overwrite=overwrite, schedules=bool(sched), copy_jobs=bool(jobs)),
                      "Deploy (dry run)" if stage == "deploy_dry_run" else "Deploy", intent_name=stage)
        if job and job["state"] == "succeeded":
            st.session_state.setdefault("deploy", {})[pid] = job["result"]
            st.session_state.setdefault("deploy_sig", {})[pid] = sig
            st.rerun()
    for w in (result or {}).get("warnings", []):
        st.warning(w)
    if result:
        st.markdown(theme.badge("Deployed to Fabric", "success") if result.get("applied")
                    else theme.badge("Dry run: nothing was changed in Fabric", "info"), unsafe_allow_html=True)
        st.dataframe([{"pipeline": x["name"], "action": x["action"], "detail": x.get("detail") or "", "children": ", ".join(x.get("children") or [])}
                      for x in result.get("results", [])], hide_index=True)
        if result.get("libraries"):  # the Variable Library holding the factory's global parameters, handled before the pipelines
            st.dataframe([{"variable library": x["name"], "action": x["action"], "detail": x.get("detail") or ""}
                          for x in result["libraries"]], hide_index=True)
        if result.get("schedules"):
            st.markdown("##### Schedules (switched off)")
            st.dataframe([{"pipeline": x["pipeline"], "ADF trigger": x["trigger"], "action": x["action"], "detail": x.get("detail") or ""}
                          for x in result["schedules"]], hide_index=True)
            st.caption("Switch them on in Fabric at cutover, after stopping the ADF triggers, so nothing runs twice.")
        if result.get("copy_jobs"):
            st.markdown("##### Copy jobs")
            st.dataframe([{"Copy job": x["name"], "action": x["action"], "detail": x.get("detail") or "", "schedule": x.get("schedule") or ""}
                          for x in result["copy_jobs"]], hide_index=True)
            if result.get("copy_job_steps"):
                with st.expander("Steps for a person, per Copy job"):
                    for s in result["copy_job_steps"]:
                        st.markdown(f"- {theme.esc(s)}")
    readback(api, pid, result)
    explain_for_step(api, pid, "deploy")
    panels_results.results(api, pid, key="dep-res")
    _approvals(api, pid)
    _live_items(api, pid, dest)
    _notebooks(api, pid)
    _compare(api, pid)  # read-only: compare the latest runs (it sat inside the package section until 2026-11-17, so it was hidden until a package was built)
    _package(api, pid)


def _approvals(api: ApiClient, pid: str) -> None:
    """Generated notebooks, Spark job definitions and Environments wait for a person's approval before Deploy creates them. Read the code,
    tick what you accept, approve: you are recorded as the approver. Nothing is created in Fabric here."""
    got = read(api, "workload_approvals", pid) or {}
    items = got.get("items") or []
    if not items:
        return
    waiting = [i for i in items if i["status"] != "approved"]
    st.markdown(f"#### Generated code to approve for this workspace · {len(waiting)} waiting"
                + (f" · {len(items) - len(waiting)} approved" if len(items) > len(waiting) else ""))
    st.caption("Each workspace gets its own copy of the code, with its storage paths pointed at that workspace's lakehouse, so it is approved "
               "for each workspace. Deploy creates only what a person approved for the chosen workspace. Read each one, then approve: you are "
               "recorded as accepting it. Approving creates nothing in Fabric." + ("" if got.get("workspace_chosen") else
               " No workspace is chosen yet: an approval now counts for the first workspace you deploy to."))
    st.dataframe([{"item": i["name"], "kind": i["kind"], "from": i["source"], "status": i["status"], "approved by": i.get("approved_by") or ""}
                  for i in items], hide_index=True)
    for i in waiting:
        with st.expander(f"Read: {i['name']} ({i['kind']})"):
            if i["kind"] == "environment":
                st.caption("Libraries: " + ", ".join(i.get("libraries") or []))
            elif st.button("Show the generated code", key=f"code-{pid}-{i['ref']}"):
                got = call(api.workload_code, pid, i["ref"])
                if got:
                    st.code(got["code"], language="python")
    if not waiting:
        return
    labels = {f"{i['name']} ({i['kind']})": i["ref"] for i in waiting}
    every = st.checkbox(f"Select all {len(labels)}", value=True, key=f"approve-all-{pid}")
    chosen = list(labels) if every else st.multiselect("Approve these", list(labels), default=[], key=f"approve-pick-{pid}")
    allowed = can("provision:approve")
    if st.button(f"Approve {len(chosen)} selected", type="primary", key=f"approve-go-{pid}", disabled=not (chosen and allowed),
                 help=None if allowed else "Approving generated code needs provision:approve."):
        res = call(api.approve_workloads, pid, [labels[c] for c in chosen])
        if res is not None:
            for r in res.get("refused") or []:
                st.warning(f"{r['ref']}: {r['why']}")
            if not res.get("refused"):
                st.rerun()


def _pipeline_connection(api: ApiClient, pid: str) -> None:
    """The connection Invoke pipeline activities use (FabricDataPipelines, OAuth). Fabric's API cannot create one, so a person picks one the
    tenant already has; 'Create in Fabric' below sets it by itself when the tenant has exactly one."""
    got = read(api, "pipeline_connection", pid) or {}
    if not got.get("needed_by"):
        return
    choices = {f"{c['name']} · {c['id'][:8]}…": c["id"] for c in got.get("choices") or []}
    current = got.get("current")
    with st.container(border=True):
        st.markdown("**Invoke pipeline connection**")
        st.caption(f"{len(got['needed_by'])} pipeline(s) run another pipeline ({', '.join(got['needed_by'][:4])}"
                   f"{' …' if len(got['needed_by']) > 4 else ''}). Fabric's Invoke pipeline activity signs in through a 'Fabric Data Pipelines' "
                   "connection, chosen from the ones in your tenant.")
        if got.get("note"):
            st.info(got["note"])
        if current:
            name = next((k for k, v in choices.items() if v == current), None)
            st.success(f"Set: {name or 'a connection id not among those this account can see'}.")
        elif len(choices) == 1:
            st.info("Only one exists in the tenant: 'Create in Fabric' below sets it, or save it here.")
        elif not choices:
            st.warning("None exists in the tenant. Create a 'Fabric Data Pipelines' connection in Fabric (Settings > Manage connections and "
                       "gateways), then pick it here.")
        labels = [CHOOSE_PIPELINE_CONNECTION, *choices]
        at = next((k for k, v in choices.items() if v == current), labels[0])
        with st.form(f"pipeconn-{pid}", border=False):
            picked = st.selectbox("Fabric Data Pipelines connection", labels, index=labels.index(at), key=f"pipeconn-pick-{pid}")
            pasted = st.text_input("…or paste a connection ID", key=f"pipeconn-id-{pid}")
            if st.form_submit_button("Save", disabled=not can("plans:generate")):
                value = pasted.strip() or choices.get(picked, "")
                if not value:
                    st.warning("Choose a connection or paste its id.")
                elif call(api.set_pipeline_connection, pid, value) is not None:
                    st.rerun()


CHOOSE_PIPELINE_CONNECTION = "- choose a Fabric Data Pipelines connection -"


def _package(api: ApiClient, pid: str) -> None:
    """The migration as a Fabric Git-format package a client deploys themselves (fabric-cicd or Git sync): built from the project's
    records, nothing read from or written to Fabric."""
    import base64

    st.markdown("#### Fabric package: deploy it yourself")
    st.caption("Every complete pipeline, the approved notebooks it runs, their Environments and the Variable Library of global parameters, in Fabric's source-control format, with a "
               "parameter.yml for the connections and paths that differ per workspace. A client deploys it with Microsoft's fabric-cicd or a "
               "Git-connected workspace, without this tool or the Fabric CLI. Building it changes nothing in Fabric.")
    if st.button("Build the package", key="pkg-build", disabled=not can("reports:view")):
        st.session_state.setdefault("pkg", {})[pid] = call(api.fabric_package, pid)
    got = (st.session_state.get("pkg") or {}).get(pid)
    if not got:
        return
    kinds: dict[str, int] = {}
    for i in got["items"]:
        kinds[i["kind"]] = kinds.get(i["kind"], 0) + 1
    st.markdown(theme.badge(" · ".join(f"{n} {k}" for k, n in sorted(kinds.items())) or "Nothing to package", "info" if kinds else "warning"),
                unsafe_allow_html=True)
    if got["left_out"]:
        with st.expander(f"{len(got['left_out'])} left out: not complete, so not packaged"):
            for x in got["left_out"]:
                st.caption(x)
    if got["parameters"]:
        st.caption("Set per target in parameter.yml: " + "; ".join(got["parameters"]))
    st.download_button("Download the package (ZIP)", base64.b64decode(got["zip"]), file_name=got["file_name"], mime="application/zip",
                       key="pkg-dl", type="primary")


def _live_items(api: ApiClient, pid: str, dest: dict) -> None:
    """Notebooks, Spark job definitions and Environments as Fabric holds them now (2026-12-07). Nothing here is read from the project's own
    records and needs no click: the server asks Fabric (read-only) in the background when it is required (the step is opened, or something
    changed) and keeps the answer. Bound, validated, parameters and the latest run are all what Fabric said."""
    st.markdown("#### Notebooks, Spark jobs and Environments: what is in Fabric now")
    current = str(dest.get("workspace_id") or "")
    names = {current: "the chosen workspace"} if current else {}
    try:
        for w in call(api.workspaces, dest.get("provider"), dest.get("account")) or []:
            wid = str(w.get("id") or "")
            if wid:
                names[wid] = str(w.get("name") or w.get("display_name") or w.get("displayName") or wid)
    except Exception:  # noqa: BLE001 - the picker is a convenience; the chosen workspace is always there
        pass
    if not names:
        st.caption("Choose a Fabric workspace on the Connections page first.")
        return
    ids = list(names)
    ws = st.selectbox("Workspace to look at", ids, index=ids.index(current) if current in ids else 0, format_func=lambda i: names[i],
                      key=f"live-ws-{pid}", help="Any workspace you may use; it does not change the workspace chosen for Deploy.")

    def render(got: dict) -> None:
        items = got.get("items") or []
        read_at = got.get("read_at")
        st.caption(("Reading Fabric again… " if got.get("state") == "reading" else "") + (f"Last read from Fabric: {_when(read_at)} (UTC)." if read_at
                   else "Reading Fabric for the first time: this takes up to a minute. This part of the page updates by itself."))
        if got.get("error"):
            st.warning(got["error"])
        for p in got.get("problems") or []:
            st.warning(p)
        if not items:
            return
        life = {"equal": "✅ code equals the generated one", "published": "✅ published", "changed": "🟠 changed in Fabric", "explained": "🟡 changed, explained",
                "unreadable": "⚠️ could not be read", "absent": "⬜ not in this workspace"}

        def check(r: dict) -> str:
            v = r["validated"]
            text = life.get(v["state"], v["state"])
            if v["state"] == "explained":
                text += f" by {v.get('explained_by')}"
            return text + (": " + "; ".join(v["detail"][:2]) if v["state"] in ("changed", "unreadable") and v["detail"] else "")

        def params(r: dict) -> str:
            pa = r["parameters"]
            if pa["problems"]:
                return "⚠️ " + "; ".join(pa["problems"])
            return ("✅ passes " + ", ".join(pa["passed"]) + ", all declared") if pa["passed"] else "none passed"

        def run(r: dict) -> str:
            return f"{r['last_run']['status']} {_when(r['last_run']['at'])}" if r.get("last_run") else "-"

        def appr(r: dict) -> str:
            a = r["approved"]
            return f"{a['by'] or 'approved'}, {_when(a['at'])}" if a["ok"] else "not approved for this workspace"

        things = [r for r in items if r["kind"] != "environment"]
        bound, loose = [r for r in things if r["bound"]["ok"]], [r for r in things if not r["bound"]["ok"]]
        st.markdown(f"**Bound ({len(bound)}):** each deployed pipeline's activity runs this item, and the item was read back from Fabric")
        if bound:
            st.dataframe([{"Item": r["name"], "Kind": r["kind"], "Used by": ", ".join(r["used_by"]), "Made by": r["made_by"], "Approved": appr(r),
                           "Validated (read back)": check(r), "Parameters": params(r), "Latest run": run(r)} for r in bound], hide_index=True)
        else:
            st.caption("Nothing is bound in this workspace yet.")
        st.markdown(f"**Not bound ({len(loose)}):** what is done, what is missing, and the next step")
        if loose:
            st.dataframe([{"Item": r["name"], "Kind": r["kind"], "Made by": r["made_by"], "Approved": appr(r),
                           "In Fabric": "yes" if r["in_fabric"] else "no", "Why not bound": "; ".join(r["bound"]["reasons"]) or "-", "Next": r["next"]}
                          for r in loose], hide_index=True)
        else:
            st.caption("Every notebook and Spark job here is bound.")
        envs = [r for r in items if r["kind"] == "environment"]
        if envs:
            st.markdown(f"**Environments ({len(envs)}):**")
            st.dataframe([{"Item": r["name"], "Approved": appr(r), "In Fabric": "yes" if r["in_fabric"] else "no", "State": check(r),
                           "Attached to": ", ".join(r["used_by"]) or "-", "Next": r["next"]} for r in envs], hide_index=True)

    # Fabric is read when it is required, never on a timer: when this step is opened and after anything changed (a deploy, convert, validation
    # or run finished, a change was made: api.version goes up). The server reads in the background; only while that read is under way does this
    # part poll the server's kept answer (no Fabric call) every few seconds, and it stops by itself once the read is ready.
    seen = f"live-seen-{pid}-{ws}"
    try:
        got = api.workloads_live(pid, ws, refresh=st.session_state.get(seen) != api.version)
    except ApiError as err:
        st.warning(err.message)
        return
    st.session_state[seen] = api.version
    if got.get("state") != "reading":
        render(got)
        return

    @st.fragment(run_every=3)
    def waiting() -> None:
        now = api.workloads_live(pid, ws)
        if now.get("state") != "reading":
            st.rerun()  # the read finished: draw the page again without the timer
        render(now)

    waiting()


def _notebooks(api: ApiClient, pid: str) -> None:
    """The generated notebooks the pipelines run. Binding the deployed one tells validation its code is the generated, checked notebook."""
    items = ((call(api.workload_notebooks, pid) or {}).get("items")) or []
    if not items:
        return
    open_ = [i for i in items if i["state"] != "bound"]
    with st.expander(f"Notebooks the pipelines run: {len(items) - len(open_)} of {len(items)} bound", expanded=bool(open_)):
        st.caption("Validation checks that each notebook a pipeline runs is the generated one. The id the pipeline runs is filled in: "
                   "**Check** reads that notebook from Fabric and compares its code with the generated notebook; **Bind** does the same and records "
                   "you as accepting it. Neither changes Fabric. A generated notebook that is not in the workspace yet can be **created** from "
                   "here (you confirm first); then Convert again so the pipeline runs it.")
        for i in items:
            name = i["name"]
            st.markdown(f"**{theme.esc(name)}** · used by {', '.join(i['used_by']) or '-'} · " + ("✅ bound" if i["state"] == "bound" else "not bound"))
            if not i["generated"]:
                st.caption("No generated notebook to compare with: generate it first (`workloads-generate`).")
                continue
            c1, c2, c3 = st.columns([5, 1, 1])
            nid = c1.text_input(f"Fabric notebook id for {name}", value=i["bound_item_id"] or i["pipeline_item_id"], key=f"nb-id-{pid}-{name}",
                                placeholder="Fabric notebook id (GUID)", label_visibility="collapsed",
                                help="Fabric: open the notebook; the id is the last GUID in the address bar.")
            if c2.button("Check", key=f"nb-check-{pid}-{name}", disabled=not nid.strip() or not can("plans:generate")):
                if (r := call(api.bind_workload_notebook, pid, name, nid.strip())) is not None:
                    (st.success if r["ok"] else st.warning)(r["detail"])
            if c3.button("Bind", type="primary", key=f"nb-bind-{pid}-{name}", disabled=not nid.strip() or not can("provision:approve"),
                         help=None if can("provision:approve") else "Binding accepts the notebook: your role needs provision:approve."):
                if (r := call(api.bind_workload_notebook, pid, name, nid.strip(), True)) is not None and r.get("bound"):
                    st.session_state["nb-bound-note"] = f"{name}: {r['detail']}"
                    st.rerun()
            if i["state"] != "bound" and not i["bound_item_id"]:
                # a Databricks notebook (or a Databricks job's notebook task) is only referred to by the pipeline once it exists in Fabric,
                # so the Convert step's list of ids to set never offers it: create it here
                panels_bindings._create(api, pid, name)
        if note := st.session_state.pop("bind-done", None):
            st.success(note)
        if note := st.session_state.pop("nb-bound-note", None):
            st.success(note)


def _when(stamp: str | None) -> str:
    """A run's time for a table cell: day, month and minute (the full timestamp is cut off in a narrow column)."""
    from datetime import datetime

    try:
        return datetime.fromisoformat(str(stamp).replace("Z", "+00:00")).strftime("%d %b %H:%M")
    except ValueError:
        return "-" if not stamp else str(stamp)[:16]


VERDICT_LABELS = {"matches": "✅ matches", "partial": "🟡 partly compared", "differs": "🟠 differs", "no_baseline": "⬜ no baseline",
                  "failed": "❌ run failed", "same_failure": "🟣 fails like ADF", "not_run": "⬜ not run yet"}


def _compare(api: ApiClient, pid: str) -> None:
    """Run-and-compare on the latest Fabric runs: nothing is started from here (`adf2fabric verify --apply` runs them)."""
    st.markdown("#### Prove it: compare with the ADF runs")
    st.caption("Compares each pipeline's latest Fabric run with its last successful ADF run (or the previous Fabric run): "
               "status, rows and files copied, lookup results. Nothing is started.")
    if st.button("Compare latest runs", key="verify-go"):
        job = run_job(lambda: api.run_stage(pid, "verify"), "Run-and-compare")
        if job and job["state"] == "succeeded":
            st.session_state.setdefault("verify", {})[pid] = job["result"]
            st.rerun()
    res = st.session_state.get("verify", {}).get(pid)
    try:  # quiet: before a conversion exists there is simply no report to offer
        handover = api.handover(pid)
    except Exception:  # noqa: BLE001
        handover = None
    if handover:
        st.download_button("Download handover report (Markdown)", handover.encode("utf-8"), file_name=f"{pid}-handover.md",
                           mime="text/markdown", key="handover-dl",
                           help="Each pipeline's readiness and next step, the source problems and what is still to supply.")
    if not res:
        return
    st.dataframe([{"pipeline": r["pipeline"], "verdict": VERDICT_LABELS.get(r["verdict"], r["verdict"]),
                   "Fabric run": _when(r.get("ran_at")), "baseline": f"{(r.get('baseline') or '-').upper()} {_when(r.get('baseline_at'))}".strip(),
                   "facts": r.get("matched", 0), "detail": r.get("detail") or ""} for r in res["results"]],
                 hide_index=True, column_config={"pipeline": st.column_config.TextColumn(width=230), "verdict": st.column_config.TextColumn(width=150),
                                                 "Fabric run": st.column_config.TextColumn(width=115), "baseline": st.column_config.TextColumn(width=105),
                                                 "facts": st.column_config.NumberColumn(width=60, help="Activity facts (status, counts, lookups) that matched the baseline"),
                                                 "detail": st.column_config.TextColumn(width=260)})
    for r in res["results"]:  # a long explanation does not fit a table cell: say it in full under the table
        if r["verdict"] in ("failed", "same_failure") and r.get("detail"):
            st.caption(f"**{r['pipeline']}**: {r['detail']}")
    for r in res["results"]:
        for d in r.get("differences") or []:
            st.warning(f"**{r['pipeline']}** · `{d['activity']}` {d['fact']}: ADF {d['baseline']} → Fabric {d['fabric']}")
