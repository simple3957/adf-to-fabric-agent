"""The Review, Plan, Validate and Report steps of the migration page.

Every number, state and sentence here comes from the API, which builds it on the server from the project's own records and removes
what an ordinary view must not show (paths, secrets, code, generated definitions, identifiers that are not needed). Nothing is decided in
the browser: a hidden button is never the protection, and a step is only "finished" when the backend says the thing happened.
"""

from __future__ import annotations

import streamlit as st

import panels_confidence
import panels_waves
import theme
from api_client import ApiClient
from components import call, can, empty_state, intent, read, run_job, state_legend, typed_confirm

ACTION_TONE = {"create": "warning", "configure": "warning", "reuse": "success", "delegate": "info", "blocked": "error", "conflict": "error", "unknown": "neutral"}
ACTION_TEXT = {"create": "Will create", "configure": "Will configure", "reuse": "Exists: reuse", "delegate": "Done by another step", "blocked": "Blocked",
               "conflict": "Conflict: not changed", "unknown": "State unknown"}
RESULT_ICON = {"PASS": "✅ pass", "FAIL": "❌ fail", "BLOCKED": "⛔ blocked", "NOT_RUN": "➖ not run"}
CHECK_ICON = {"passed": "✅ passed", "failed": "❌ failed", "unknown": "❔ not established", "skipped": "➖ skipped"}


def _table(rows: list[dict], empty: str, **kw) -> None:
    if rows:
        st.dataframe(rows, hide_index=True, **kw)
    else:
        st.caption(empty)


# ---- 2. review ------------------------------------------------------------------------------------------------------------
def review(api: ApiClient, pid: str, inv: dict | None) -> None:
    if not inv:
        empty_state("Nothing to review yet", "Run discovery first: the inventory is built from what was discovered.")
        return
    comp = inv["completeness"]
    st.markdown(theme.badge("Discovery complete" if comp["complete"] else "Discovery has gaps", "success" if comp["complete"] else "warning"),
                unsafe_allow_html=True)
    cols = st.columns(3) + st.columns(3)  # two rows: six narrow tiles cut "Linked services" off
    for col, (label, key) in zip(cols, (("Pipelines", "pipelines"), ("Activities", "activities"), ("Linked services", "linked_services"),
                                        ("Datasets", "datasets"), ("Triggers", "triggers"), ("Data flows", "data_flows"))):
        col.metric(label, comp[key])
    if not comp["complete"]:
        gaps = []
        if comp["failed"]:
            gaps.append(f"{comp['failed']} source file(s) could not be parsed")
        if comp["unprocessed_total"]:
            gaps.append(f"{comp['unprocessed_total']} artifact(s) were seen but not processed")
        if comp["inventory_mismatches"]:
            gaps.append(f"{comp['inventory_mismatches']} pipeline(s) whose activity count did not reconcile with the source")
        if comp["unresolved_references"]:
            gaps.append(f"{comp['unresolved_references']} reference(s) point at something not in the source")
        st.warning("Discovery is not complete, so anything downstream may be missing pieces: " + "; ".join(gaps) + ".")
        _table(comp["unprocessed"], "", column_config={"kind": "Kind", "name": "Name", "reason": "Why it was not processed"})

    with st.expander("What each state means"):
        state_legend(inv.get("states") or {})
    t_pipes, t_acts, t_waves, t_deps, t_compute, t_compat = st.tabs(["Pipelines", "Activities", "Waves & order", "Dependencies", "Compute", "Compatibility"])
    with t_pipes:
        _table([{"Pipeline": p["name"], "State": f"{state_chip_text(p['state'])}", "Activities": p["activities"], "Calls": ", ".join(p["calls"]),
                 "Why": "; ".join(p["reasons"])} for p in inv["pipelines"]], "No pipelines.",
               column_config={"Pipeline": st.column_config.TextColumn(width="large"), "State": st.column_config.TextColumn(width="medium"),
                              "Activities": st.column_config.NumberColumn(width="small"), "Calls": st.column_config.TextColumn(width="large"),
                              "Why": st.column_config.TextColumn(width="large")})
    with t_acts:
        _table([{"Activity type": t, "Count": n} for t, n in inv["activity_types"].items()], "No activities.")
        conf = inv.get("confidence") or {}
        st.caption("Understanding: " + ", ".join(f"{n} {k}" for k, n in sorted(conf.items())) +
                   ". 'medium' and 'low' mean something was dynamic or missing; 'unsupported' means the type is not known.")
    with t_waves:
        panels_waves.waves_panel(api, pid)
    with t_deps:
        _dependencies(api, pid, inv["dependencies"])
    with t_compute:
        _compute(api, pid, inv["compute"])
    with t_compat:
        _compatibility(api, pid)


def state_chip_text(state: str) -> str:
    from components import PSTATE_ICON, PSTATE_LABEL

    return f"{PSTATE_ICON.get(state, '')} {PSTATE_LABEL.get(state, state)}".strip()


def _dependencies(api: ApiClient, pid: str, dep: dict) -> None:
    if not dep.get("available"):
        empty_state("Dependencies not resolved yet", dep.get("needs", ""))
        if st.button("Resolve dependencies", key="rv-deps", type="primary", disabled=not can("discovery:run")):
            if (job := run_job(lambda: api.run_stage(pid, "dependencies", idempotency_key=intent("dependencies")), "Resolving dependencies", intent_name="dependencies")) \
                    and job["state"] == "succeeded":
                st.rerun()
        return
    c = st.columns(4)
    c[0].metric("Dependencies", dep["total"])
    c[1].metric("Blocking", dep["blocking"])
    c[2].metric("Errors", dep["errors"])
    c[3].metric("Circular groups", dep["cycles"])
    if not dep.get("source_complete"):
        st.warning("The source was not fully retrieved, so some references may resolve once it is.")
    st.caption("Access checks: " + dep.get("access_checks", ""))
    _table([{"Severity": f["severity"], "Finding": f["code"], "About": f["subject"], "What": f["message"], "Do this": f["action"]} for f in dep["findings"]],
           "No findings: every reference resolves.")
    st.markdown("**Migration order** (children before the pipelines that call them)")
    _table([{"Wave": o["wave"], "Pipeline": o["pipeline"], "Ready": "yes" if o["ready"] else "no", "Blocked by": o["blocked_by"], "In a cycle": "yes" if o["in_cycle"] else ""}
            for o in dep["order"]], "No pipelines.")


def _assess_button(api: ApiClient, pid: str) -> None:
    if st.button("Assess Spark workloads", key="rv-workloads", disabled=not can("plans:generate"),
                 help="Read-only: classifies each notebook, job, data flow, U-SQL script and SSIS package. No code is fetched without a credential and nothing is sent to Fabric."):
        if (job := run_job(lambda: api.run_stage(pid, "workloads", idempotency_key=intent("workloads")), "Assessing workloads", intent_name="workloads")) \
                and job["state"] == "succeeded":
            st.rerun()


def _compute(api: ApiClient, pid: str, comp: dict) -> None:
    if not comp.get("available"):
        empty_state("No Spark compute plan yet", comp.get("needs", ""))
        # SSIS packages, U-SQL scripts, data flows and HDInsight jobs need no Spark compute plan: they are found in the source, so assessing them must not
        # wait for a convert (before 2026-11-18 a project with only those had no button here and no way to generate their notebooks)
        st.caption("Data flows, U-SQL scripts, SSIS packages and HDInsight Spark jobs are translated to Fabric items too: assess them here.")
        _assess_button(api, pid)
        return
    _table([{"Platform": s["platform"], "Mode": s["mode"], "Runtime": s["runtime"] or "unknown", "Sized": "yes" if s["sized"] else "no", "Activities": s["activities"],
             "Libraries": s["libraries"]} for s in comp.get("sources", [])], "No Spark compute sources.")
    if comp.get("pools"):
        st.markdown("**Fabric Spark pools proposed**")
        _table([{"Pool": p["name"], "Status": p["status"], "Node size": p["node_size"], "Peak vCores": p["peak_vcores"]} for p in comp["pools"]], "")
    est = comp.get("estimate") or {}
    if est.get("largest_pool_capacity_units"):
        st.caption(f"The largest pool peaks at {est['largest_pool_capacity_units']:g} capacity units (at least {est.get('minimum_sku_for_largest_pool', '?')}).")
    for g in comp.get("gaps", [])[:8]:
        st.caption(f"• {g['message']} {g['action']}")
    if comp.get("workloads"):
        st.markdown("**Notebooks, jobs and JARs**")
        _table([{"Workload": w["name"], "Kind": w["kind"], "Classification": w["classification"].replace("_", " "), "Code": w["code"].replace("_", " "),
                 "Generated": w["generation"].replace("_", " "), "Open issues": w["open_issues"]} for w in comp["workloads"]], "")
    for n in comp.get("needs_code") or []:  # an SSIS package / U-SQL script the tool cannot read by itself: the person supplies the file
        with st.expander(f"Supply the file for {n['name']} ({'SSIS package' if n['kind'] == 'adf_ssis' else 'U-SQL script'})"):
            st.caption(f"Not read yet: {n['why']}. Supply the file; the next *Generate* translates it to a Fabric notebook (nothing is sent anywhere).")
            up = st.file_uploader("File", type=[x.lstrip(".") for x in n["accept"].split(",")], key=f"rv-code-{n['ref']}")
            if up is not None and st.button(f"Use this file for {n['name']}", key=f"rv-code-go-{n['ref']}", disabled=not can("plans:generate")):
                if (got := call(api.supply_code, pid, n["ref"], up.getvalue().decode("utf-8-sig", errors="replace"))):
                    st.success(f"{got['lines']} lines kept. {got['next']}")
                    st.rerun()
    _assess_button(api, pid)
    if comp.get("workloads"):
        # generating needs the answers of Consult (whether a model may propose options, storage paths) and the lakehouse of Plan target, so it
        # happens on the Convert step (moved there 2026-11-25; generated here, notebooks kept their original paths and were generated twice)
        st.caption("These are translated to Fabric notebooks and Spark jobs on the **Convert** step, after Consult and Plan target: generation "
                   "uses the agreed answers and the lakehouse's shortcuts.")


def code_translation(api: ApiClient, pid: str) -> None:
    """The Convert step's first part: generate the Fabric notebooks, Spark jobs and Environments, and the conversion options, before the
    pipelines are converted (the pipelines point at what is generated here)."""
    comp = (read(api, "inventory", pid) or {}).get("compute") or {}
    if not comp.get("workloads"):
        return
    rows = comp["workloads"]
    done = sum(1 for w in rows if w["generation"].startswith("generated"))
    st.markdown(f"##### 1. Translate the code · {done} of {len(rows)} generated")
    st.caption("Data flows, U-SQL scripts, SSIS packages and Spark code become Fabric notebooks and Spark jobs. Generation follows the Consult "
               "answers and reads storage through the lakehouse planned in Plan target. Nothing is sent to Fabric here: approve them on Deploy.")
    _table([{"Workload": w["name"], "Kind": w["kind"], "Generated": w["generation"].replace("_", " "), "Open issues": w["open_issues"]} for w in rows], "")
    fetch = st.checkbox("Read the code with my Azure sign-in (Databricks notebooks, U-SQL scripts, SSIS packages in ADLS)", key="cv-wl-fetch",
                        help="Uses the Azure CLI sign-in: an Entra ID token for the Databricks workspace, and the signed-in accounts' own storage access "
                             "to read a U-SQL script; read-only. Without it, only code already in the project is used.")
    if st.button("Generate Fabric notebooks", key="cv-wl-generate", disabled=not can("plans:generate"),
                 help="Writes the Fabric notebooks, Spark jobs and Environments into the project (nothing is sent to Fabric). Approve them "
                      "on the Deploy step; Deploy creates the approved ones."):
        if (job := run_job(lambda: api.run_stage(pid, "workloads", generate=True, fetch_code=fetch, idempotency_key=intent("workloads-generate")),
                           "Generating Fabric notebooks", intent_name="workloads-generate")) and job["state"] == "succeeded":
            for n in (job.get("result") or {}).get("notes") or []:
                st.info(n)
            st.rerun()
    _options(api, pid)
    st.markdown("##### 2. Convert the pipelines")


def _options(api: ApiClient, pid: str) -> None:
    """Conversion options for data flows, U-SQL scripts and SSIS packages (2026-11-23): the model writes other versions of each step, every
    version runs in Fabric on generated rows, the tool ranks them, a person chooses. Off unless the project's Consult answer allows the model."""
    got = read(api, "workload_options", pid) or {}
    items = got.get("items") or []
    if not items:
        return
    st.markdown("**Conversion options** (data flows, U-SQL, SSIS)")
    if not got.get("model_on"):
        st.caption("The model is off for this project. Answer *Yes* to 'Should a model propose other ways to write the translated code?' on the "
                   "Consult step to get options; without it the fixed rules' translation is used.")
    for it in items:
        steps = it.get("steps") or []
        with st.expander(f"{it['name']} ({it['kind']}): {len(steps)} step(s) with options" + (" · tested in Fabric" if it.get("tested") else "")):
            c1, c2 = st.columns(2)
            if c1.button("Ask the model for options", key=f"opt-p-{it['ref']}", disabled=not (got.get("model_on") and can("plans:generate")),
                         help="Sends the script (no stored secrets) to the model; it writes other versions of each step and one for each step the rules miss."):
                if (job := run_job(lambda: api.propose_options(pid, it["ref"], idempotency_key=intent(f"opt-p-{it['ref']}")), "Asking the model",
                                   intent_name=f"opt-p-{it['ref']}")) and job["state"] == "succeeded":
                    st.rerun()
            if c2.button("Test them in Fabric", key=f"opt-t-{it['ref']}", disabled=not (steps and can("migration:execute")),
                         help="Creates or updates the notebook 'adf2fabric_option_trials' in the chosen workspace and runs every option on rows generated "
                              "from the declared schemas (no client data). The results are written to the project's lakehouse."):
                if (job := run_job(lambda: api.trial_options(pid, it["ref"], idempotency_key=intent(f"opt-t-{it['ref']}")), "Testing the options in Fabric",
                                   intent_name=f"opt-t-{it['ref']}")) and job["state"] == "succeeded":
                    st.rerun()
            for stp in steps:
                chosen = (stp.get("chosen") or {}).get("id")
                st.markdown(f"**{theme.esc(stp['key'])}** · {stp['role']}" + (f" · the rules: {theme.esc(stp['why'])}" if stp.get("why") else "")
                            + (f" · chosen: `{chosen}` by {theme.esc(stp['chosen'].get('by') or '?')}" if chosen else ""), unsafe_allow_html=True)
                if stp.get("input_error"):
                    st.caption(f"Not tested: {stp['input_error']}")
                _table([{"Rank": i, "Option": r["id"], "Verdict": r["verdict"], "Rows": r.get("rows") if r.get("rows") is not None else "",
                         "Seconds": r.get("seconds") if r.get("seconds") is not None else ""} for i, r in enumerate(stp.get("ranking") or [], 1)], "")
                opts = {o["id"]: o for o in stp.get("options") or []}
                pick = st.radio("Read an option", list(opts), key=f"opt-r-{it['ref']}-{stp['key']}", horizontal=True,
                                index=list(opts).index(chosen) if chosen in opts else 0) if opts else None
                if pick:
                    o = opts[pick]
                    st.code(o["code"], language="python")
                    for f in o.get("flags") or []:
                        st.caption(f"⚠ {f}")
                    for n in o.get("notes") or []:
                        st.caption(f"Note: {n}")
                    if st.button(f"Choose '{pick}' for {stp['key']}", key=f"opt-c-{it['ref']}-{stp['key']}", disabled=not can("provision:approve") or pick == chosen,
                                 help="Records you as accepting this code. The next Generate uses it; it is approved again with the notebook on the Deploy step."):
                        if (done := call(api.choose_option, pid, it["ref"], stp["key"], pick)) is not None:
                            st.success(f"Chosen. {done['next']}")
                            st.rerun()


def _compatibility(api: ApiClient, pid: str) -> None:
    comp = call(api.compatibility, pid)
    if not comp or not comp.get("available"):
        empty_state("Compatibility is judged against a conversion", (comp or {}).get("needs", "Run the conversion locally to assess it."))
        if st.button("Assess compatibility", key="rv-compat", type="primary", disabled=not can("plans:generate"),
                     help="Runs the conversion on this machine. Nothing is sent to Fabric."):
            if (job := run_job(lambda: api.run_stage(pid, "convert", idempotency_key=intent("convert")), "Assessing compatibility", intent_name="convert")) \
                    and job["state"] == "succeeded":
                st.session_state.pop("conversion", None)
                st.rerun()
        return
    s = comp["activity_status"]
    c = st.columns(4)
    c[0].metric("Converted", s.get("converted", 0))
    c[1].metric("With differences", s.get("converted_with_differences", 0))
    c[2].metric("Manual work", s.get("manual_required", 0))
    c[3].metric("Blocked", s.get("blocked", 0))
    if comp["needs_attention"]:
        st.markdown(f"**{comp['needs_attention_total']} activity(ies) need attention, with the proposed alternative**")
        _table([{"Pipeline": a["pipeline"], "Activity": a["activity"], "Type": a["type"], "Status": a["status"].replace("_", " "), "What changes": a["summary"],
                 "Alternative / next step": "; ".join([*a["alternatives"], *a["manual_steps"]])} for a in comp["needs_attention"]], "")
    if comp["retired_or_preview"]:
        st.markdown("**Retired, deprecated or preview components**")
        _table([{"Component": f["subject"], "Type": f["adf_type"], "Status": f["status"], "Date": f["date"] or "", "Alternative": "; ".join(f["alternatives"])}
                for f in comp["retired_or_preview"]], "")
    if comp["connectors"]:
        st.markdown("**Connectors**")
        _table([{"Linked service": c_["linked_service"], "Type": c_["type"], "Support": c_["level"], "Note": c_["note"]} for c_ in comp["connectors"]], "")
    if comp["source_problems"]:
        st.markdown("**Problems in the source that conversion cannot fix**")
        _table([{"Severity": f["severity"], "About": f["subject"], "Problem": f["message"], "Fix": f["fix"]} for f in comp["source_problems"]], "")
    if comp["workloads"]:
        st.markdown("**Spark workloads that need a different approach**")
        for w in comp["workloads"]:
            with st.expander(f"{w['name']}: {w['classification'].replace('_', ' ')}"):
                for r in w["reasons"]:
                    st.write(r)
                for a in w["alternatives"]:
                    st.info(a["summary"] + (" Limits: " + " ".join(a["limitations"]) if a["limitations"] else ""))


# ---- 4. plan the target ---------------------------------------------------------------------------------------------------
def plan(api: ApiClient, pid: str, dest: dict, prov: dict | None) -> None:
    st.markdown(theme.badge("Planning changes nothing", "info"), unsafe_allow_html=True)
    st.caption("The plan reads what exists in the target and says what this migration needs. Creating anything is a separate, approved step, "
               "and a dry run comes first.")
    has_ws = bool(dest.get("workspace_id"))
    if not has_ws:  # an existing plan can still be read (by anyone who may view reports); a new one needs a workspace
        st.warning("Connect a Fabric workspace on the **Connections** page to build a plan.")
        if not (prov and prov.get("available")):
            return
    with st.form("plan-form", border=False):
        a, b = st.columns(2)
        lakehouses = a.text_input("Lakehouse name(s), comma-separated", key="plan-lh",
                                  help="Leave empty and the plan keeps the lakehouse named in the last plan for this workspace, or else the one chosen "
                                       "for the storage map when the notebooks need one, with the OneLake shortcuts they read through. A name is never "
                                       "invented.")
        warehouses = b.text_input("Warehouse name(s), comma-separated", key="plan-wh")
        identity = st.checkbox("Plan a workspace identity", key="plan-id")
        go = st.form_submit_button("Build / refresh the plan", type="primary", disabled=not (has_ws and can("plans:generate")))
    if go:
        split = lambda s: [x.strip() for x in s.split(",") if x.strip()]  # noqa: E731
        if (job := run_job(lambda: api.plan_provisioning(pid, lakehouses=split(lakehouses), warehouses=split(warehouses), provision_identity=identity,
                                                         idempotency_key=intent("plan")), "Planning the target (read-only)", intent_name="plan")) \
                and job["state"] == "succeeded":
            st.rerun()
    if not prov or not prov.get("available"):
        empty_state("No plan yet", (prov or {}).get("needs", "Build the plan to see what exists and what is needed."))
        return
    s = prov["summary"]
    c = st.columns(5)
    c[0].metric("To create", s["to_create"])
    c[1].metric("To configure", s["to_configure"])
    c[2].metric("Reused", s["reused"])
    c[3].metric("Blocked", s["blocked"] + s["conflicts"], help="Steps that cannot run, or that conflict with what already exists.")
    c[4].metric("Unknown", s["unknown"])
    est = prov.get("estimates") or {}
    if est.get("largest_pool_capacity_units"):
        st.caption(f"Estimated requirement: the largest planned Spark pool peaks at {est['largest_pool_capacity_units']:g} capacity units "
                   f"(at least {est.get('minimum_sku_for_largest_pool', '?')}).")
    for b_ in prov["blockers"]:
        st.error(b_)
    with st.expander("Checks: what was and was not established", expanded=bool(prov["blockers"])):
        _table([{"Check": ch["name"] + (" (blocking)" if ch["blocking"] else ""), "Result": CHECK_ICON.get(ch["status"], ch["status"]), "Detail": ch["detail"],
                 "Proved": ch["proved"], "NOT proved": ch["not_proved"], "Do this": ch["action"]} for ch in prov["checks"]], "")
    st.markdown("**Steps, in the order they would run**")
    rows = [{"Action": ACTION_TEXT.get(x["action"], x["action"]), "Resource": x["type"].replace("_", " "), "Name": x["name"],
             "Approved": "yes" if x["approved"] else ("needs approval" if x["needs_approval"] else ""), "Result": x["result"] or "",
             "Verified": x["verification"] or "", "Why / note": "; ".join([*x["blockers"], *x["notes"]])} for x in prov["steps"]]
    for col in ("Result", "Verified"):  # nothing has run yet: two empty columns only push the notes off the screen
        if not any(r[col] for r in rows):
            for r in rows:
                r.pop(col)
    _table(rows, "", column_config={"Action": st.column_config.TextColumn(width="medium"), "Resource": st.column_config.TextColumn(width="medium"),
                                    "Name": st.column_config.TextColumn(width="large"), "Approved": st.column_config.TextColumn(width="medium"),
                                    "Why / note": st.column_config.TextColumn(width="large")})
    _approval_and_apply(api, pid, prov)


def _approval_and_apply(api: ApiClient, pid: str, prov: dict) -> None:
    ref = prov["plan_ref_full"]
    approvable = [x for x in prov["steps"] if x["needs_approval"] and not x["blockers"] and x["action"] in ("create", "configure")]
    appr = prov.get("approval")
    st.markdown("##### 1. Approve")
    if not approvable:
        st.caption("Nothing in this plan creates or configures anything, so there is nothing to approve.")
    elif appr and appr["current"]:
        st.success(f"{appr['steps']} step(s) approved by {appr['by']} for this plan.")
    else:
        chosen = st.multiselect("Steps to approve", [x["ref"] for x in approvable], default=[x["ref"] for x in approvable], key="plan-approve-steps",
                                format_func=lambda i: next(f"{ACTION_TEXT[x['action']]}: {x['type'].replace('_', ' ')} {x['name']}" for x in approvable if x["ref"] == i))
        if st.button("Approve the selected steps", key="plan-approve", disabled=not (chosen and can("provision:approve")),
                     help=None if can("provision:approve") else "Your role cannot approve provisioning (needs provision:approve). Nothing is created by approving."):
            if call(api.approve_provisioning, pid, ref, chosen) is not None:
                st.rerun()
        st.caption("Approving records your decision. It does not create anything.")
    st.markdown("##### 2. Dry run, then apply")
    run = prov.get("run")
    if not (appr and appr["current"]) and approvable:
        st.caption("Approve first.")
        return
    if not approvable:
        return
    a, b = st.columns(2)
    if a.button("Dry run (nothing is changed)", key="plan-dry", disabled=not can("migration:execute")):
        if (job := run_job(lambda: api.apply_provisioning(pid, ref, apply=False, idempotency_key=intent("plan-dry")), "Provisioning dry run", intent_name="plan-dry")) \
                and job["state"] == "succeeded":
            st.rerun()
    if run:
        st.markdown(theme.badge("Last run: DRY RUN, nothing changed" if run["dry_run"] else "Last run: APPLIED to Fabric (verify it below)",
                                "info" if run["dry_run"] else "warning"), unsafe_allow_html=True)
        if run.get("interrupted"):
            st.warning("A previous run did not finish. Applying again continues; nothing already created is created twice.")
    dry_done = bool(run and run["dry_run"] and run["finished"])
    with b.container():
        sure = typed_confirm("Apply for real: this creates or configures resources in Fabric", "APPLY", "plan-apply-confirm", disabled=not dry_done)
        if st.button("Apply for real", key="plan-apply", type="primary", disabled=not (dry_done and sure and can("migration:execute")),
                     help="Run the dry run first, then type APPLY." if not (dry_done and sure) else None):
            if (job := run_job(lambda: api.apply_provisioning(pid, ref, apply=True, confirm=True, idempotency_key=intent("plan-apply")), "Applying the approved steps",
                               intent_name="plan-apply")) and job["state"] == "succeeded":
                st.rerun()
    st.markdown("##### 3. Verify")
    ver = prov.get("verification")
    if ver:
        st.markdown(theme.badge("Verified: every resource was read back" if ver["all_verified"] else "NOT everything is verified", "success" if ver["all_verified"] else "warning"),
                    unsafe_allow_html=True)
    st.caption("Only this read-back says a resource exists: 'applied' means a call succeeded, nothing more.")
    if st.button("Verify (read-only)", key="plan-verify", disabled=not can("plans:generate")):
        if (job := run_job(lambda: api.verify_provisioning(pid), "Reading the target back", intent_name="plan-verify")) and job["state"] == "succeeded":
            st.rerun()


# ---- 6. validate ----------------------------------------------------------------------------------------------------------
# Each check is run where it belongs (2026-11-11): Validate re-reads the source and the generated files (static); the Deploy step reads the
# workspace back right after a deploy (api, deployment); the runtime check is recorded when pipelines run in Fabric. One verdict covers all.
STAGE_TITLES = {"static": "Static", "api": "API", "deployment": "Deployment", "runtime": "Runtime"}
DEPLOY_NOTES = ("not deployed", "deployed definition differs from the generated file", "deployed item differs from the generated file",
                "deployed item changed in Fabric (explained)")


def validate_plan(brief: dict | None, dest: dict | None) -> tuple[list[str], str]:
    """The checks the Validate button runs, and why: those the approved brief agreed (Consult: validation depth), else the static check.
    The API and deployment checks read the chosen workspace back (read-only); without a workspace only the static check runs, and the
    note says so. Runtime is never started here: it is read from the recorded runs either way (2026-11-27: the button always ran static
    only, whatever the brief said)."""
    agreed = [s for s in (brief or {}).get("validate_stages") or [] if s in ("static", "api", "deployment")]
    if not agreed:
        return ["static"], "Static check (no approved brief says more)." if not brief else "Static check, as the approved brief agreed."
    stages = sorted(set(agreed) | {"static"}, key=["static", "api", "deployment"].index)
    if len(stages) > 1 and not (dest or {}).get("workspace_id"):
        return ["static"], "The approved brief also asks to read the workspace back, but no Fabric workspace is chosen: static check only."
    return stages, f"{', '.join(STAGE_TITLES[s] for s in stages)} checks, as the approved brief agreed."


def validate(api: ApiClient, pid: str, val: dict | None, dest: dict | None = None) -> None:
    import options

    stages, why = validate_plan(options.agreed(api, pid), dest)
    reads = len(stages) > 1
    st.markdown(theme.badge("Re-reads the source and the generated files, and reads the workspace back. Nothing here changes Fabric" if reads else
                            "Re-reads the source and the generated files. Nothing here reads or changes Fabric", "info"), unsafe_allow_html=True)
    st.caption(why)
    if st.button("Run validation", key="val-run", type="primary", disabled=not can("plans:generate"),
                 help="Re-reads the source and the generated files and compares them, independently of the converter."
                      + (" Then reads the deployed pipelines back from the workspace (read-only)." if reads else "")):
        if (job := run_job(lambda: api.run_stage(pid, "validate", validate_stages=stages, idempotency_key=intent("validate")), "Validating",
                           intent_name="validate")) and job["state"] == "succeeded":
            st.rerun()
    if not val or not val.get("available"):
        empty_state("Not validated yet", (val or {}).get("needs", "Run validation."))
        return
    _validation_body(val, show=tuple(stages))
    _checked_elsewhere(val)
    _changed_in_fabric(api, pid, val)
    explain_for_step(api, pid, "validate")


def _changed_in_fabric(api: ApiClient, pid: str, val: dict) -> None:
    """Deployed notebooks / Spark job definitions a person changed in Fabric (2026-12-07): each needs who changed it and why. A recorded reason
    keeps the difference in the report as explained; a later change needs a new one."""
    rows = [c for stage in (val.get("checks_by_stage") or {}).values() for c in stage if c["id"] == "deployment.item_definition_matches"
            and c["result"] != "PASS"]
    notes = (read(api, "change_notes", pid) or {}).get("items") or []
    if not rows and not notes:
        return
    st.markdown("##### Changed in Fabric after deploy")
    open_ = [c for c in rows if c["required"]]
    if rows:
        _table([{"Item": c["component"], "State": "explained" if not c["required"] else "needs a reason", "What": c["summary"]} for c in rows], "")
    if open_:
        names = [str(c["component"]).split(":", 1)[-1] for c in open_]
        with st.form(key=f"change-note-{pid}"):
            item = st.selectbox("Item", names)
            reason = st.text_area("Why was it changed?", max_chars=500, placeholder="e.g. Re-ran the job by hand with a new output folder, "
                                  "because the job never overwrites its output.")
            ok = st.checkbox("Record this under my name")
            if st.form_submit_button("Record why it was changed", disabled=not can("provision:approve"),
                                     help=None if can("provision:approve") else "Recording a reason needs provision:approve."):
                if not ok:
                    st.warning("Tick 'Record this under my name' first.")
                elif (got := call(api.add_change_note, pid, item, reason)) is not None:
                    st.success(f"Recorded by {theme.esc(got['recorded']['by'])}. {theme.esc(got['next'])}")
    if notes:
        with st.expander(f"Recorded reasons ({len(notes)})"):
            _table([{"Item": n["item"], "By": n["by"], "When": _when(n["at"]), "Why": n["reason"], "What differs": "; ".join(n.get("differences") or [])}
                    for n in notes], "")


def _when(stamp: str) -> str:
    from datetime import datetime

    try:
        return datetime.fromisoformat(str(stamp).replace("Z", "+00:00")).strftime("%d %b %H:%M")
    except ValueError:
        return str(stamp)[:16] or "-"


def _checked_elsewhere(val: dict) -> None:
    """Where the other checks are made, as plain lines (never a red mark for something this step does not do)."""
    rb = val.get("readback") or {}
    items = rb.get("items") or []
    if rb.get("current"):
        ok = sum(1 for r in items if r["ok"])
        st.caption(f"Deployment: read back from Fabric on the Deploy step ({_when(rb['at'])}): {ok} of {len(items)} item(s) as expected.")
    else:
        st.caption("Deployment: " + (rb.get("note") or "read back from Fabric on the Deploy step, right after a deploy."))
    rows = [c for c in (val.get("checks_by_stage") or {}).get("runtime") or [] if c["required"]]
    proven = sum(1 for c in rows if c["result"] == "PASS")
    if proven:
        st.caption(f"Runtime: {proven} of {len(rows)} pipeline(s) ran in Fabric and matched ADF. Runs are started on the Report step "
                   "(Run in Fabric and compare), and their result is recorded there.")
    else:
        st.caption("Runtime: recorded when the pipelines run in Fabric (Report step: Run in Fabric and compare).")


def _validation_body(val: dict, show: tuple[str, ...] | None = None, overall: bool = True) -> None:
    """The verdict and the checks of the stages in ``show`` (every recorded stage when None): one dropdown per stage, every check it made."""
    chosen = [s for s in (val.get("stages_selected") or [x["stage"] for x in val["stages"]]) if show is None or s in show]
    status = {s["stage"]: s["status"] for s in val["stages"]}
    badges = []
    if overall:
        tone = {"MIGRATION_VERIFIED": "success", "FAILED": "error", "BLOCKED": "warning", "NOT_VALIDATED": "warning"}.get(val["overall"], "neutral")
        badges.append(theme.badge("Overall: " + val["overall"].replace("_", " "), tone))
    for stage in chosen:  # each shown stage's own result next to the overall one, which stays the engine's verdict
        sv = status.get(stage, "NOT_RUN")
        badges.append(theme.badge(f"{STAGE_TITLES.get(stage, stage)}: {RESULT_ICON.get(sv, sv)}",
                                  {"PASS": "success", "FAIL": "error", "BLOCKED": "warning"}.get(sv, "neutral")))
    st.markdown(" ".join(badges), unsafe_allow_html=True)
    if overall:
        for r in val["reasons"]:
            st.caption(r)
    _table([{"Stage": STAGE_TITLES.get(s["stage"], s["stage"]), "Result": RESULT_ICON.get(s["status"], s["status"]), "Pass": s["passed"], "Fail": s["failed"],
             "Blocked": s["blocked"], "Not run": s["not_run"]} for s in val["stages"] if s["stage"] in chosen], "")
    by_stage = val.get("checks_by_stage") or {}
    for stage in chosen:
        rows = by_stage.get(stage, [])
        open_ = sum(1 for c in rows if c["result"] != "PASS")
        with st.expander(f"{STAGE_TITLES.get(stage, stage)}: {RESULT_ICON.get(status.get(stage, ''), status.get(stage, ''))} · "
                         f"{len(rows)} check(s) performed" + (f", {open_} not passing" if open_ else ""), expanded=bool(open_)):
            if not rows:
                st.caption("This stage recorded no checks.")
                continue
            _table([{"Result": RESULT_ICON.get(c["result"], c["result"]), "Check": c["id"], "About": c["component"], "What": c["summary"],
                     "Do this": c["remediation"]} for c in rows], "")
    review = [c for c in val["components_needing_review"] if "deployment" in chosen or c["note"] not in DEPLOY_NOTES]
    if review:
        with st.expander(f"{len(review)} component(s) missing, extra, altered or unverified"):
            _table([{"Component": c["id"], "Status": c["status"], "Note": c["note"]} for c in review], "")


def readback(api: ApiClient, pid: str, result: dict | None = None) -> None:
    """Deploy step: what is actually in the workspace, read back from Fabric right after the deploy. Nothing is listed that was not read."""
    rb_job = (result or {}).get("readback") or {}
    if result and result.get("applied") and rb_job and not rb_job.get("ok"):
        st.warning("The deploy finished, but the workspace could not be read back: " + (rb_job.get("error") or "unknown error") +
                   " Nothing below is claimed until it is read back: deploy again, or check your access to the workspace.")
    val = call(api.validation, pid) or {}
    rb = val.get("readback") or {}
    st.markdown("#### What is in Fabric (read back)")
    if not val.get("available") or not rb.get("current"):
        st.caption(rb.get("note") or "Read back from Fabric right after a deploy.")
        return
    st.caption(f"Read from the workspace at {_when(rb['at'])}, right after the deploy. Only what was read is listed.")
    _table([{"": "✅" if r["ok"] else "❌", "Kind": r["kind"], "Name": r["name"], "In Fabric": r["state"], "Detail": r["detail"]}
            for r in rb.get("items") or []], "Nothing was read back.")
    _validation_body(val, show=("api", "deployment"), overall=False)


# ---- 8. report ------------------------------------------------------------------------------------------------------------
def report(api: ApiClient, pid: str, rep: dict | None, dest: dict) -> None:
    ws = bool(dest.get("workspace_id"))
    with st.form("report-form", border=False):
        st.caption("The verdict combines the static check, what the Deploy step read back from Fabric, and the recorded runs.")
        go = st.form_submit_button("Update the verdict", type="primary", disabled=not can("plans:generate"))
    if go:
        if (job := run_job(lambda: api.run_stage(pid, "validate", validate_stages=["static"], idempotency_key=intent("report")), "Updating the verdict",
                           intent_name="report")) and job["state"] == "succeeded":
            st.rerun()
    if not rep:
        empty_state("No report yet", "Run validation to get an honest account of what is and is not confirmed.")
        return
    {"success": st.success, "error": st.error, "warning": st.warning}.get(rep["tone"], st.info)(rep["headline"])
    import panels_results  # here, not at the top: panels_results imports this module

    panels_results.results(api, pid, key="rep-res")
    panels_confidence.confidence_panel(api, pid)
    st.markdown("##### Where each pipeline stands")
    with st.expander("What each state means"):
        state_legend(rep["states"])
    _table([{"Pipeline": p["name"], "State": state_chip_text(p["state"]), "Why": "; ".join(p["reasons"])} for p in rep["pipelines"]], "No pipelines.",
           column_config={"Pipeline": st.column_config.TextColumn(width="large"), "State": st.column_config.TextColumn(width="medium"),
                          "Why": st.column_config.TextColumn(width="large")})
    if rep["unresolved"]:
        st.markdown(f"##### Unresolved ({rep['unresolved_total']})")
        _table([{"About": u["scope"], "State": u["state"], "Issue": u["issue"], "Do this": u.get("action", "")} for u in rep["unresolved"]], "",
               column_config={"About": st.column_config.TextColumn(width="large"), "State": st.column_config.TextColumn(width="small"),
                              "Issue": st.column_config.TextColumn(width="large"), "Do this": st.column_config.TextColumn(width="large")})
    if rep["validation"].get("available"):
        with st.expander("Validation detail"):
            _validation_body(rep["validation"])
    _problem_finder(api, pid, ws)
    _run_and_compare(api, pid, rep, ws)
    _output_check(api, pid, rep)
    st.caption("A generated file, a clean check or a successful call is never proof that a pipeline runs correctly: only a recorded real run compared with the source is.")
    panels_confidence.score_panel(api, pid)


def _run_and_compare(api: ApiClient, pid: str, rep: dict, ws: bool) -> None:
    """Prove pipelines by running them: a REAL run in Fabric, compared with the last successful ADF run. Opt-in, confirmed, audited."""
    deployed = [p["name"] for p in rep["pipelines"] if p["state"] in ("deployed", "runtime_validated")]
    with st.expander("Run in Fabric and compare with ADF (real runs)"):
        st.markdown(theme.badge("REAL RUNS: they read the pipelines' sources and write their targets", "warning"), unsafe_allow_html=True)
        if not deployed:
            st.caption("Deploy pipelines first: only deployed pipelines can be run.")
            return
        refused = (read(api, "brief", pid) or {}).get("runs_refused") or ""
        if refused:  # the server refuses real runs here: say so before a pipeline is chosen and RUN typed, not after the last click
            st.error("Real runs will be refused. " + refused)
        chosen = st.multiselect("Pipelines to run (up to 20)", deployed, key="run-pipes", max_selections=20, disabled=bool(refused))
        wait = st.select_slider("Wait for each run up to", [5, 10, 20, 30, 50], value=30, key="run-wait", format_func=lambda m: f"{m} min",
                                help="A run that takes longer keeps running in Fabric; it is simply not compared. Kept within one sign-in's lifetime.")
        sure = typed_confirm("Start real runs of the selected pipelines in Fabric", "RUN", "run-confirm", disabled=not chosen)
        allowed = can("migration:execute")
        if st.button("Run and compare", key="run-go", type="primary", disabled=bool(refused) or not (ws and chosen and sure and allowed),
                     help=refused or (None if allowed else "Your role cannot start runs (needs migration:execute).")):
            ran = run_job(lambda: api.run_stage(pid, "verify", pipelines=chosen, run=True, confirm=True, run_timeout=wait * 60, idempotency_key=intent("run-verify")),
                          "Running in Fabric and comparing", intent_name="run-verify")
            if ran and ran["state"] == "succeeded":  # the server records the runtime check from these runs itself
                st.rerun()
        val = call(api.validation, pid) or {}
        if val.get("available") and (val.get("checks_by_stage") or {}).get("runtime"):
            _validation_body(val, show=("runtime",), overall=False)
        st.caption("A pipeline becomes runtime-validated only when its run completes and matches the ADF baseline.")


STEP_STAGES = {  # the diagnosis stages a step can do something about
    "convert": ("not_converted", "unbound"),
    "validate": ("not_converted", "unbound", "checks_open"),
    "deploy": ("unbound", "deploy_failed", "not_deployed", "deployed_differs"),
}


def explain_for_step(api: ApiClient, pid: str, step: str) -> None:
    """Under a step: the pipelines whose problem that step can fix, each with why and what to do. The server writes the diagnosis again after
    every convert, deploy, run and validation, so this is current without anyone asking for it."""
    d = read(api, "diagnosis", pid) or {}
    if d.get("available") and d.get("ready", True):
        explain_pipelines(d, stages=STEP_STAGES[step])


def explain_pipelines(d: dict, stages: tuple[str, ...] | None = None) -> None:
    """Each pipeline that has a problem: where it stops, why, and what to do (the diagnosis' own sentences)."""
    need = [p for p in d.get("pipelines") or [] if (p["stage"] not in ("proven", "ready_to_deploy") or p.get("problems"))
            and (stages is None or p["stage"] in stages)]
    if not need:
        return
    st.markdown(f"**Why, and what to do** · {len(need)} pipeline(s)")
    for p in need:  # bordered boxes, not expanders: this sits inside an expander, and Streamlit does not nest them
        with st.container(border=True):
            lines = p.get("explanation") or [p["headline"]]
            body = [f"<b>{_plain(p['pipeline'])}</b>: {_plain(lines[0])}"]  # names and messages come from the source: shown as text
            for line in lines[1:]:
                head, sep, rest = line.partition(": ")
                body.append(f"<b>{head}:</b> {_plain(rest)}" if sep and head in ("Why", "What to do") else _plain(line))
            st.markdown("<br>".join(body), unsafe_allow_html=True)


_PLAIN = str.maketrans({c: f"&#{ord(c)};" for c in "&<>\"'[]()*_`#~|!\\"})  # HTML and Markdown both: '&' too, so an entity is shown, not decoded


def _plain(text: object) -> str:
    """Text from the source or from Fabric, safe inside st.markdown: neither HTML nor Markdown (a link, an image, emphasis) is interpreted."""
    return str(text).translate(_PLAIN)


def _problem_finder(api: ApiClient, pid: str, ws: bool) -> None:
    """What stops each pipeline, and the fixes ranked by how many pipelines each one unblocks. Read-only."""
    with st.expander("What to fix first"):
        st.caption("For each pipeline, the first thing that stops it (not converted, not bound, not deployed, differs, never run, run failed, "
                   "differs from ADF), and the fixes ranked by how many pipelines each one unblocks. Nothing is changed."
                   + ("" if ws else " Choose a workspace to include what is deployed and how the latest runs went."))
        allowed = can("plans:generate")
        if st.button("Find what to fix", key="diag-go", disabled=not allowed, help=None if allowed else "Your role cannot run this (needs plans:generate)."):
            if (job := run_job(lambda: api.run_diagnosis(pid), "Finding what to fix")) and job["state"] == "succeeded":
                st.rerun()
        d = call(api.diagnosis, pid) or {}
        if not d.get("available"):
            return
        if not d.get("ready", True):
            st.info(d.get("message", ""))
            return
        st.caption("Read with the workspace." if d.get("workspace_read") else "Conversion and binding only (no workspace was read).")
        fixes = d.get("fix_first") or []
        if not fixes:
            st.success("Nothing to fix: every pipeline is proven or waiting only on what is listed below.")
        for i, g in enumerate(fixes[:8], 1):
            st.markdown(f"**{i}. {g['cause']}** · {len(g['pipelines'])} pipeline(s)")
            st.caption(f"Do this: {g['fix']}  \nPipelines: {', '.join(g['pipelines'][:10])}")
        _table([{"Pipeline": p["pipeline"], "Where it stops": " ".join([p["headline"], *p.get("notes", [])])} for p in d.get("pipelines") or []], "",
               column_config={"Pipeline": st.column_config.TextColumn(width="medium"), "Where it stops": st.column_config.TextColumn(width="large")})
        explain_pipelines(d)
        todo = [s for s in d.get("services") or [] if s["state"] == "not bound" or s["level"] in ("unsupported", "unlisted")]
        if todo:
            st.markdown("**Connections still to sort out**")
            _table([{"Service": s["service"], "Type": s["type"], "State": s["state"], "Do this": s["todo"]} for s in todo], "")
        if d.get("extras"):
            st.caption(f"{len(d['extras'])} pipeline(s) in the workspace are not part of this project: {', '.join(d['extras'][:8])}")


def _output_check(api: ApiClient, pid: str, rep: dict) -> None:
    """Prove a pipeline that has no ADF run to compare with: compare the data it wrote with its source data. Read-only."""
    with st.expander("Check a pipeline's output (when there is no ADF run to compare with)"):
        st.caption("Reads the source data and what the Fabric run wrote, and compares the row count, the column names and a fingerprint of the "
                   "contents. CSV with a header, or Parquet; a file or a folder. Nothing is written. Run the pipeline in Fabric first: only a check "
                   "made after its latest run counts.")
        names = [p["name"] for p in rep["pipelines"]]
        if not names:
            st.caption("Convert pipelines first.")
            return
        with st.form("ocheck-form", border=False):
            pipeline = st.selectbox("Pipeline", names, key="ocheck-pipe")
            name = st.text_input("Name of this check", key="ocheck-name", placeholder="e.g. orders (the same name replaces an earlier check)")
            source = st.text_input("Source data", key="ocheck-src", placeholder="abfss://<container>@<account>.dfs.core.windows.net/<folder or file>")
            target = st.text_input("What the pipeline wrote", key="ocheck-tgt",
                                   placeholder="abfss://<workspace id>@onelake.dfs.fabric.microsoft.com/<lakehouse id>/Files/<folder or file>")
            fmt = st.selectbox("Format", ["from the file names", "csv", "parquet"], key="ocheck-fmt")
            allowed = can("plans:generate")
            go = st.form_submit_button("Check the output", type="primary", disabled=not allowed,
                                       help=None if allowed else "Your role cannot run checks (needs plans:generate).")
        if go:
            if not (source.strip() and target.strip()):
                st.warning("Give both the source data and what the pipeline wrote.")
            else:
                job = run_job(lambda: api.run_output_check(pid, pipeline, source.strip(), target.strip(), name.strip(),
                                                           None if fmt.startswith("from") else fmt, idempotency_key=intent("ocheck")),
                              "Checking the output", intent_name="ocheck")
                if job and job["state"] == "succeeded":
                    res = job.get("result") or {}
                    {"matches": st.success, "counts_match": st.warning}.get(res.get("verdict"), st.error)(res.get("message", ""))
        rows = (call(api.output_checks, pid) or {}).get("items") or []
        if rows:
            _table([{"Pipeline": r["pipeline"], "Check": r["name"], "Result": r["verdict"], "Source rows": r["source_rows"],
                     "Written rows": r["target_rows"], "Detail": r["detail"]} for r in rows], "",
                   column_config={"Detail": st.column_config.TextColumn(width="large")})
            st.caption("A pipeline with no ADF run passes the run check only when every check of it says matches and was made after its latest run. "
                       "Validate again to see it.")
