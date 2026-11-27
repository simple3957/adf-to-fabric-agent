"""The Consult step: how the migration should happen, agreed with the client after discovery and before anything moves.

Only questions about what discovery found are shown, each with a recommendation and the reason for it, and a badge that says
whether the answer drives the run, makes the agent stop for a person, or is only recorded in the brief. Answers are kept by
the API per project; the brief is submitted, then approved by someone who holds the approval permission. Changing an answer
after approval puts the brief back to draft, and the run stops following it until it is approved again.
"""

from __future__ import annotations

import json

import streamlit as st

import theme
from api_client import ApiClient
from components import call, can, empty_state

_SPECIAL = frozenset("\\`*_{}[]()#+-.!|<>~$")


def _plain(text: object) -> str:
    """Text someone typed (an owner, a note, a free-text answer) shown as text: no link, image, heading or HTML from another person's words."""
    return "".join("\\" + c if c in _SPECIAL else c for c in str(text))


EFFECT_TONE = {"run": "info", "gate": "warning", "record": "neutral"}
TOPIC_ICON = {"scope": "🎯", "target": "🏗️", "storage": "🗂️", "compute": "⚙️", "pipelines": "🔁", "connections": "🔌", "security": "🔐",
              "validation": "🧪", "context": "📝"}
SOURCE_TEXT = {"config": "From the configuration", "person": "Answered", "recommendation": "Recommendation (not yet accepted)", "open": "Open"}
STATE_TONE = {"draft": "neutral", "submitted": "info", "approved": "success"}


def consult(api: ApiClient, pid: str, brief: dict | None) -> None:
    if not brief:
        empty_state("Nothing to ask yet", "Run discovery first: the consultation asks only about what discovery found.")
        return
    unread = (brief.get("facts") or {}).get("unreadable") or []
    if unread:  # a question about something that could not be read is not asked: say so, rather than let it look like there was nothing to ask
        st.warning("Some records could not be read, so the questions about them are not asked: " + ", ".join(unread) + ". Run discovery again, or check the project folder.")
    if brief.get("mode") == "simple":
        _simple(api, pid, brief)
        return
    c = brief["counts"]
    head = f"Brief v{brief['current_version']['version']} {brief['state']}" if brief["current_version"] else "Draft brief"
    st.markdown(theme.badge(head, STATE_TONE.get(brief["state"], "neutral")), unsafe_allow_html=True)
    st.caption(f"{c['applicable']} questions apply to this estate. Recommendations come from what discovery found, with the reason; "
               "a recommendation is used only once someone accepts it.")
    cols = st.columns(4)
    cols[0].metric("Answered", f"{c['answered']}/{c['applicable']}")
    cols[1].metric("To accept", c["assumed"], help="Recommendations not yet accepted as answers.")
    cols[2].metric("Required and open", c["need_person"])
    cols[3].metric("Conflicts", c["conflicts"])
    if brief.get("workspace_changed"):
        st.warning("The Fabric workspace chosen now is not the one this brief was agreed for. Deploying and real runs are refused until the brief "
                   "is reviewed and approved for this workspace, or the original workspace is chosen again.")
        if st.button("Use the workspace chosen now", key="consult-rerecord", disabled=not can("plans:generate"),
                     help="Records the current workspace with the brief. The brief goes back to draft: submit and approve it again."):
            if call(api.brief_answers, pid, {}) is not None:
                st.rerun()
    if brief.get("changed_since_approval"):
        st.warning("The answers changed since the last approved version, so the run no longer follows a brief. Submit and approve them again.")
    for x in brief["conflicts"]:
        st.error(x)

    _actions(api, pid, brief)
    by_topic: dict[str, list[dict]] = {}
    for q in brief["questions"]:
        by_topic.setdefault(q["topic"], []).append(q)
    for t in brief["topics"]:
        items = by_topic.get(t["id"])
        if not items:
            continue
        open_required = sum(1 for q in items if q["required"] and q["source"] == "open")
        label = f"{t['title']} · {len(items)} question(s)" + (f" · {open_required} open" if open_required else "")
        with st.expander(label, expanded=bool(open_required)):
            st.caption(t["summary"])
            if t["id"] == "connections":
                _tenants(api, pid, brief)
            _topic_form(api, pid, t["id"], items, editable=can("plans:generate"))
    _settings(brief)
    _exchange(api, pid, brief)


RELATION_TEXT = {"same": "Fabric's tenant", "different": "Another tenant", "unknown": "Not found"}


def _tenants(api: ApiClient, pid: str, brief: dict) -> None:
    """Which Entra tenant each linked service's data source is in, compared with Fabric's: looked up (read-only), so only what cannot
    be found is asked (connections/tenancy.py). Shown when the tenant question applies."""
    if not any(q["id"] == "connections.tenancy" for q in brief["questions"]):
        return
    found = (brief.get("facts") or {}).get("tenancy")
    with st.container(border=True):
        st.markdown("**Tenants** · where each linked service's data is, compared with Fabric")
        if found:
            st.caption(f"Fabric's tenant: {', '.join(found['same']) or 'none'} · another tenant: {', '.join(found['different']) or 'none'} · "
                       f"not found: {', '.join(found['unknown']) or 'none'}. Linked services that need no Fabric connection are left out.")
        else:
            st.caption("Not looked up yet. The lookup reads the linked services and Azure (Resource Graph, with your sign-in); it changes nothing.")
        if st.button("Find tenants (read-only)", key="consult-tenants", disabled=not (can("plans:generate") and can("azure:use"))):
            res = call(api.find_tenants, pid)
            if res is not None:
                st.session_state.setdefault("tenancy", {})[pid] = res
                st.rerun()
        res = (st.session_state.get("tenancy") or {}).get(pid)
        if res:
            if not res.get("fabric_known"):
                st.warning("Fabric's tenant is not known: choose and test the Fabric workspace on Connections, then look again.")
            for p in res.get("problems") or []:
                st.warning(p)
            st.dataframe([{"Linked service": e["linked_service"], "Data source is in": RELATION_TEXT.get(e["relation"], e["relation"]),
                           "How it was found": e["evidence"], "Detail": e["detail"]} for e in res.get("entries") or []], hide_index=True)


def _simple(api: ApiClient, pid: str, brief: dict) -> None:
    """Only what changes the run, already filled in; one button saves it. No submit, no second person: the saved settings are what the run follows."""
    editable = can("plans:generate")
    saved = brief["state"] == "approved"
    st.markdown(theme.badge("Settings saved" if saved else "Nothing saved yet", "success" if saved else "neutral"), unsafe_allow_html=True)
    st.caption("Each setting below is already chosen from what discovery found, with the reason. Change what you need and save. "
               "If you save nothing, the run uses its normal defaults.")
    if brief.get("workspace_changed") or brief.get("deploy_refused"):
        st.warning("The Fabric workspace chosen now is not the one these settings were saved for, so deploying and real runs there are refused. "
                   "Click **Save settings** below: they are then saved for the workspace chosen now.")
    elif not brief.get("workspace_chosen"):
        st.info("No Fabric workspace is chosen in this session, so saving keeps the workspace the settings were saved for before. To use another "
                "workspace, choose it on **Connections** (and Test connection) first, then Save settings here.")
    for x in brief["conflicts"]:
        st.error(x)
    _tenants(api, pid, brief)
    titles = {t["id"]: t["title"] for t in brief.get("topics") or []}
    with st.form("consult-simple", border=False):
        chosen: dict[str, object] = {}
        for q in brief["questions"]:
            with _card(q, titles.get(q.get("topic"), "")):
                if q["source"] == "config":
                    reason = (q.get("recommendation") or {}).get("reason")
                    st.info(f"{_plain(q['label'])}: {reason}" if reason else f"{_plain(q['label'])} (read from the configuration)")
                    continue
                if q.get("help"):  # what the choice means and what it changes: shown in simple mode too (it used to be full mode only)
                    st.caption(q["help"])
                _recommendation(q)
                if q.get("problem"):
                    st.error(f"The saved answer is no longer valid and is ignored: {q['problem']}")
                chosen[q["id"]] = _widget(q, f"consult-q-{q['id']}", preselect=True)
        save = st.form_submit_button("Save settings", type="primary", disabled=not editable)
    if save:
        values = {qid: v for qid, v in chosen.items() if v not in (None, "", [])}
        if call(api.brief_answers, pid, values) is not None:
            st.rerun()
    _settings(brief)


def _actions(api: ApiClient, pid: str, brief: dict) -> None:
    c = brief["counts"]
    a, b, d = st.columns(3)
    if brief["state"] == "draft":
        if a.button(f"Accept {c['assumed']} recommendation(s)", key="consult-accept", disabled=not (c["assumed"] and can("plans:generate")),
                    help="Records every recommendation not yet answered as the answer. You can change any of them afterwards."):
            if call(api.brief_accept, pid) is not None:
                st.rerun()
        blocked = c["need_person"] or c["conflicts"]
        if b.button("Submit for approval", key="consult-submit", type="primary", disabled=bool(blocked) or not can("plans:generate"),
                    help="Answer the open questions and resolve the conflicts first." if blocked else "Freezes these answers as a version to approve."):
            if call(api.brief_submit, pid) is not None:
                st.rerun()
    elif brief["state"] == "submitted":
        v = brief["current_version"]
        a.caption(f"Version {v['version']} submitted by {v.get('submitted_by') or 'someone'}. It is approved by the signed-in approver, "
                  "and only while the answers stay as submitted.")
        if b.button(f"Approve version {v['version']}", key="consult-approve", type="primary", disabled=not can("provision:approve"),
                    help=None if can("provision:approve") else "Your role cannot approve (needs provision:approve)."):
            if call(api.brief_approve, pid, brief["fingerprint"]) is not None:
                st.rerun()
    else:
        v = brief["current_version"]
        a.success(f"Approved by {v['approved_by']}. The run follows this brief until an answer changes.")
    md = call(api.brief_markdown, pid)
    if md:
        d.download_button("Download brief (Markdown)", md.encode("utf-8"), file_name=f"{pid}-migration-brief.md", mime="text/markdown", key="consult-md")


def _card(q: dict, topic_title: str = ""):
    """One question as a card: its topic, what the answer changes and the question. The caller adds the recommendation and the answers."""
    box = st.container(key=f"qcard-{q['id'].replace('.', '-')}")
    with box:
        effect = theme.badge(q["effect_label"], EFFECT_TONE.get(q.get("effect"), "neutral")) if q.get("effect_label") else ""
        required = " " + theme.badge("Required", "neutral") if q.get("required") and q.get("effect") != "run" else ""
        topic = f'<span class="ma-q-topic">{theme.esc(topic_title)}</span>' if topic_title else ""
        theme.html_block(f'<div class="ma-q-head"><span class="ma-q-icon">{TOPIC_ICON.get(q.get("topic"), "❔")}</span>{topic}{effect}{required}</div>'
                         f'<div class="ma-q-title">{theme.esc(q["text"])}</div>')
    return box


def _recommendation(q: dict) -> None:
    rec = q.get("recommendation")
    if rec:
        theme.html_block(f'<div class="ma-q-rec"><span>💡</span><span><b>Recommended: {theme.esc(rec["label"])}</b> · {theme.esc(rec["reason"])}</span></div>')


def _widget(q: dict, key: str, preselect: bool = False):
    opts = [o["value"] for o in q["options"]]
    rec = (q.get("recommendation") or {}).get("value")
    labels = {o["value"]: o["label"] for o in q["options"]}
    captions = [" · ".join(x for x in (o.get("description") or "", "⭐ Recommended" if o["value"] == rec else "") if x) for o in q["options"]]
    # The full consultation never pre-selects a recommendation (saving a form must not accept what nobody chose); the simple one does, because
    # its whole point is that the recommended settings are the starting point.
    current = q["value"] if (q["source"] == "person" or (preselect and q["source"] in ("recommendation", "person"))) else None
    if q["kind"] == "text":
        return st.text_input(q["text"], value=current or "", key=key, placeholder=q.get("placeholder") or "", label_visibility="collapsed")
    if q["kind"] == "multi":
        default = [v for v in (current or []) if v in opts]
        full = {o["value"]: o["label"] + (f" — {o['description']}" if o.get("description") else "") for o in q["options"]}
        return st.multiselect(q["text"], opts, default=default, format_func=lambda v: full.get(v, v), key=key, label_visibility="collapsed")
    index = opts.index(current) if current in opts else None
    # each answer is a tile (theme.py: st-key-qcard-*): its label, and under it what it means and whether it is the recommendation
    return st.radio(q["text"], opts, index=index, format_func=lambda v: _plain(labels.get(v, v)), key=key, label_visibility="collapsed",
                    captions=[_plain(c) for c in captions])


def _topic_form(api: ApiClient, pid: str, topic: str, items: list[dict], editable: bool) -> None:
    with st.form(f"consult-form-{topic}", border=False):
        chosen: dict[str, object] = {}
        for q in items:  # the topic is the expander around these cards, so each card shows only its question
            with _card(q):
                st.caption(q["help"])
                if q["source"] == "config":
                    st.info(f"{_plain(q['label'])} — read from the configuration, not asked. {q['recommendation']['reason'] if q.get('recommendation') else ''}")
                    continue
                if q.get("problem"):
                    st.error(f"The saved answer is no longer valid and is ignored: {q['problem']}")
                _recommendation(q)
                st.caption(f"{SOURCE_TEXT.get(q['source'], q['source'])}" + (f": {_plain(q['label'])}" if q["source"] == "person" else "")
                           + f" · Changes: {q['applies_to']}")
                chosen[q["id"]] = _widget(q, f"consult-q-{q['id']}")
        save = st.form_submit_button("Save answers", type="primary", disabled=not editable)
    if save:
        by_id = {q["id"]: q for q in items}
        changed = {qid: value for qid, value in chosen.items()
                   if value not in (None, "", []) and value != by_id[qid]["value" if by_id[qid]["source"] == "person" else "source"]}
        if changed and call(api.brief_answers, pid, changed) is not None:
            st.rerun()
        elif not changed:
            st.caption("Nothing to save: choose an answer, or use \"Accept recommendations\" above.")


def _settings(brief: dict) -> None:
    s = brief.get("settings") or brief.get("draft_settings") or {}
    simple = brief.get("mode") == "simple"
    title = ("What the run follows" if simple else "What the run follows (approved)") if brief.get("settings") else (
        "What the run would follow once you save" if simple else "What the run would follow once approved")
    with st.expander(title, expanded=bool(brief.get("settings"))):
        production = s.get("production")
        targets = {"nonprod": "Only non-production data", "adf_stopped": "The same data as ADF, after its trigger is stopped"}
        rows = [
            ("Production workspace", "Yes" if production else "No (development / test)" if production is False else "Not answered"),
            ("Pipelines", "All" if s.get("pipelines") is None else f"{len(s['pipelines'])}: " + ", ".join(s["pipelines"][:8]) + (" …" if len(s["pipelines"]) > 8 else "")),
            *([("Added because a chosen pipeline calls them", ", ".join(s["added_for_calls"][:8]) + (" …" if len(s["added_for_calls"]) > 8 else ""))]
              if s.get("added_for_calls") else []),
            ("Repoint storage to lakehouse", s.get("lakehouse") or "No (keep connections)"),
            ("Apply reconstruction proposals", "Yes" if s.get("apply_reconstruction") else "No"),
            ("Notebooks to Fabric Spark", "Yes" if s.get("workloads_to_fabric") else "No (keep the source compute)"),
            ("Same-name pipelines this project did not deploy", "Checked by a person before Deploy overwrites them"
             if s.get("check_before_update", True) or production else "Overwritten by Deploy"),
            # The UI's Deploy creates pipelines only: schedules, Copy jobs, event bridges and Git commits are CLI steps (2026-11-27: this said
            # "Created switched off" although nothing here created them).
            ("Schedules", "Switched off, by the CLI: `adf2fabric deploy --schedules` (not created by Deploy here)" if s.get("schedules") else "Left out"),
            ("Validation stages", ", ".join(s.get("validate_stages") or [])),
            ("Real runs in Fabric", "Allowed" if s.get("allow_real_runs") else "Not allowed"),
            ("Test runs may write to", targets.get(s.get("run_targets") or "", "Not answered")),
            ("Commit to Git", "Yes, by the CLI: `adf2fabric git-commit` (not part of Deploy here)" if s.get("git_commit") else "No"),
        ]
        st.dataframe([{"Setting": k, "Value": v} for k, v in rows], hide_index=True)
        for p in s.get("prerequisites") or []:
            st.warning(f"Prerequisite: {p}")


def _exchange(api: ApiClient, pid: str, brief: dict) -> None:
    with st.expander("Share with the client: questionnaire, import, notes"):
        q = call(api.brief_questionnaire, pid)
        if q:
            st.download_button("Questionnaire for the client (JSON)", json.dumps(q, indent=2).encode("utf-8"), file_name=f"{pid}-questionnaire.json",
                               mime="application/json", key="consult-q-json")
        up = st.file_uploader("Import a filled questionnaire", type=["json"], key="consult-import", disabled=not can("plans:generate"))
        if up is not None and st.button("Import answers", key="consult-import-go"):
            try:
                payload = json.loads(up.getvalue().decode("utf-8"))
            except (ValueError, UnicodeDecodeError):
                st.error("That file is not a questionnaire exported from here (JSON).")
            else:
                r = call(api.brief_import, pid, payload)
                if r is not None:
                    st.success(f"Imported {r['imported']} answer(s). Review them before submitting.")
        note = st.text_input("Add a note to the brief", key="consult-note", max_chars=2000)
        if st.button("Add note", key="consult-note-go", disabled=not (note.strip() and can("plans:generate"))):
            if call(api.brief_note, pid, note) is not None:
                st.rerun()
        for n in reversed(brief.get("notes") or []):
            st.caption(f"{_plain(n['at'])} · {_plain(n.get('by') or n['kind'])}: {_plain(n['text'])}")
