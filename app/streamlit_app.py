"""Kestrel Provisions: One Set of Numbers.

    uv run streamlit run app/streamlit_app.py

Every number on every page comes from a query that is shown next to it.
"""
from __future__ import annotations

import os
import sys
from decimal import Decimal
from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from kestrel import library  # noqa: E402
from kestrel.config import CATALOGUE, LAKE_DIR  # noqa: E402
from kestrel.envfile import load_env  # noqa: E402

load_env()
st.set_page_config(page_title="Kestrel: One Set of Numbers", layout="wide")

# Fixed categorical order (validated reference palette). Colour follows the
# channel everywhere, never its rank.
CHANNEL_COLORS = {"GT": "#257de0", "MT": "#f47230", "HORECA": "#00b894", "ECOM": "#f2a600"}
SERIES = ["#257de0", "#f47230"]


@st.cache_resource(show_spinner="Starting Spark (first load takes ~15s)...")
def spark():
    from kestrel.spark import get_spark
    return get_spark("kestrel-app")


def to_pandas(df) -> pd.DataFrame:
    pdf = df.toPandas()
    for c in pdf.columns:
        if pdf[c].map(lambda v: isinstance(v, Decimal)).any():
            pdf[c] = pdf[c].astype(float)
    return pdf


@st.cache_data(show_spinner=False)
def sql(q: str) -> pd.DataFrame:
    return to_pandas(spark().sql(q))


def show_query(q: str, title: str = "Query"):
    with st.expander(f"{title}: show the SQL"):
        st.code(q.strip(), language="sql")


if not (LAKE_DIR / "gold" / "fct_sales_line" / "_delta_log").exists():
    st.error("The lakehouse has not been built yet. Run `uv run kestrel run` first (see README).")
    st.stop()

st.title("Kestrel Provisions: One Set of Numbers")
st.caption("Governed metrics over POS, reefer telemetry, WMS and ERP feeds, Jan 2025 - Jun 2026. "
           "Every figure links to the SQL that produced it.")

tab_over, tab_ask, tab_lib, tab_cat, tab_recon, tab_health = st.tabs(
    ["Overview", "Ask", "Query library", "KPI catalogue", "Finance reconciliation", "Data health"])

# ----------------------------------------------------------------------------- overview
with tab_over:
    q_sales = library.get("sales/gross_sales_by_channel_quarter").render()
    sales = sql(q_sales)
    q_cold = library.get("cold_chain/excursion_definition_comparison").render()
    cold = sql(q_cold)
    q_rec = library.get("sales/finance_report_reconciliation_summary").render()
    rec = sql(q_rec)
    q_dq = library.get("data_quality/dq_check_results").render()
    dq = sql(q_dq)

    total = rec[rec["channel"].isna()].iloc[0]
    c1, c2, c3, c4 = st.columns(4)
    c1.metric(f"Gross sales, {sales['fiscal_year_quarter'].iloc[0]}",
              f"₹{sales['gross_sales_inr'].sum() / 1e7:,.1f} cr",
              help="Last complete fiscal quarter. KPI: gross_sales")
    c2.metric("Chilled trip breach rate", f"{cold['pct'].iloc[3]:.1f}%",
              delta=f"vs {cold['pct'].iloc[0]:.0f}% as read today", delta_color="off",
              help="Sustained excursion definition. KPI: chilled_trip_breach_rate")
    c3.metric("Published report vs governed", f"{total['published_vs_governed_pct']:+.1f}%",
              delta=f"₹{(total['published_crore'] - total['governed_crore']):+,.1f} cr over 77 weeks",
              delta_color="off", help="KPI: legacy_report_variance")
    fails = dq[(dq["status"] == "FAIL") & (dq["severity"] == "ERROR")]
    warns = dq[(dq["status"] == "FAIL") & (dq["severity"] == "WARN")]
    c4.metric("Data-quality checks", "OK" if fails.empty else f"{len(fails)} ERROR",
              delta=f"{len(warns)} known source defects sized", delta_color="off")

    left, right = st.columns(2)
    with left:
        st.subheader("Gross sales by channel, last complete quarter")
        chart = alt.Chart(sales).mark_bar(cornerRadiusEnd=4).encode(
            y=alt.Y("channel:N", sort="-x", title=None),
            x=alt.X("gross_sales_crore:Q", title="₹ crore"),
            color=alt.Color("channel:N", scale=alt.Scale(domain=list(CHANNEL_COLORS),
                                                         range=list(CHANNEL_COLORS.values())), legend=None),
            tooltip=["channel", alt.Tooltip("gross_sales_crore:Q", format=",.2f", title="₹ crore"),
                     alt.Tooltip("share_of_gross_pct:Q", title="share %"), "baskets"],
        ).properties(height=220)
        st.altair_chart(chart, use_container_width=True)
        show_query(q_sales)
    with right:
        st.subheader("Why 'a third of trips' breach: definitions compared")
        st.dataframe(cold, hide_index=True, use_container_width=True)
        show_query(q_cold)

    st.subheader("Weekly gross sales: governed vs published to the board")
    q_week = """SELECT week_ending, sum(governed_gross)/1e7 AS governed, sum(published_gross)/1e7 AS published
FROM gold.finance_weekly_reconciliation WHERE published_gross IS NOT NULL AND NOT is_partial_week
GROUP BY week_ending ORDER BY week_ending"""
    wk = sql(q_week).melt("week_ending", var_name="series", value_name="crore")
    line = alt.Chart(wk).mark_line(strokeWidth=2).encode(
        x=alt.X("week_ending:T", title=None), y=alt.Y("crore:Q", title="₹ crore per week"),
        color=alt.Color("series:N", scale=alt.Scale(domain=["governed", "published"], range=SERIES),
                        legend=alt.Legend(orient="top", title=None)),
        tooltip=[alt.Tooltip("week_ending:T", title="week ending"), "series",
                 alt.Tooltip("crore:Q", format=",.2f")])
    st.altair_chart(line.properties(height=260), use_container_width=True)
    st.caption("The published series does not track the feeds: see Finance reconciliation.")
    show_query(q_week)

# ----------------------------------------------------------------------------- ask
with tab_ask:
    st.subheader("Ask a question")
    has_key = bool(os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_AUTH_TOKEN"))
    if not has_key:
        st.warning("Set ANTHROPIC_API_KEY in your environment or in a `.env` file at the repo root, "
                   "then restart the app. Everything else works without it.")
    st.caption("Answers use only governed tables (gold, ops) and the KPI catalogue's definitions. "
               "Every query the assistant ran is listed under the answer, verbatim, with its result.")
    examples = ["Gross sales by channel for the last complete fiscal quarter",
                "How does that compare with the published Finance weekly report, and why does it differ?",
                "Units sold last month, in eaches",
                "What proportion of chilled trips breached temperature, by month and by carrier?",
                "Median dock-to-dispatch cycle time by warehouse",
                "Which days are missing data in any feed?"]
    pick = st.selectbox("Examples", [""] + examples)
    question = st.text_area("Question", value=pick, height=80)
    if st.button("Ask", type="primary", disabled=not (has_key and question.strip())):
        from kestrel.ask import Asker

        @st.cache_resource(show_spinner=False)
        def asker():
            return Asker(spark())

        with st.status("Working...", expanded=True) as status:
            ans = asker().ask(question.strip(),
                              on_step=lambda s: st.write(f"Ran {s.query_id or 'SQL'}: {s.purpose}"))
            status.update(label=f"Done: {len(ans.steps)} queries", state="complete", expanded=False)
        st.markdown(ans.text)
        st.caption(f"Model: {ans.model} · stop reason: {ans.stop_reason}")
        for i, s in enumerate(ans.steps, 1):
            label = f"Query {i}: {s.purpose}" + (f" (library: {s.query_id})" if s.query_id else "")
            with st.expander(label, expanded=(i == len(ans.steps))):
                st.code(s.sql, language="sql")
                if s.error:
                    st.error(s.error)
                else:
                    st.dataframe(pd.DataFrame(s.rows, columns=s.columns), hide_index=True,
                                 use_container_width=True)

# ----------------------------------------------------------------------------- library
with tab_lib:
    qs = library.load_all()
    domains = sorted({q.domain for q in qs})
    d = st.selectbox("Domain", domains)
    chosen = st.selectbox("Query", [q for q in qs if q.domain == d], format_func=lambda q: q.title)
    st.caption(f"`sql/library/{chosen.id}.sql` · answers: {chosen.answers} · KPIs: {', '.join(chosen.kpis)}")
    values = {}
    if chosen.params:
        cols = st.columns(min(4, len(chosen.params)))
        for i, p in enumerate(chosen.params):
            values[p.name] = cols[i % len(cols)].text_input(p.name, value=p.default, help=f"{p.type}: {p.help}")
    try:
        rendered = chosen.render(values)
        st.code(rendered, language="sql")
        if st.button("Run query", type="primary"):
            res = sql(rendered)
            st.dataframe(res, hide_index=True, use_container_width=True)
            st.download_button("Download CSV", res.to_csv(index=False), file_name=f"{chosen.path.stem}.csv")
    except ValueError as e:
        st.error(str(e))

# ----------------------------------------------------------------------------- catalogue
with tab_cat:
    cat = yaml.safe_load(CATALOGUE.read_text())
    status_badge = {"governed": "🟢 governed", "provisional": "🟡 provisional",
                    "indicative": "🟠 indicative", "not_fit": "🔴 not fit for decisions"}
    dsel = st.multiselect("Domain", sorted({k["domain"] for k in cat["kpis"]}))
    for k in cat["kpis"]:
        if dsel and k["domain"] not in dsel:
            continue
        with st.expander(f"{k['name']}  ·  {k['domain']}  ·  {status_badge[k['status']]}"):
            st.markdown(f"**Definition.** {k['definition'].strip()}")
            st.markdown(f"**Formula.** `{k['formula']}`  \n**Grain.** {k['grain']}  \n**Owner.** {k['owner']}")
            st.markdown("**Sources.** " + ", ".join(f"`{s}`" for s in k["source_feeds"])
                        + "  \n**Tables.** " + ", ".join(f"`{t}`" for t in k["gold_tables"])
                        + "  \n**Queries.** " + ", ".join(f"`{q}`" for q in k["queries"]))
            if k["filters_exclusions"]:
                st.markdown("**Filters and exclusions**\n" + "\n".join(f"- {x}" for x in k["filters_exclusions"]))
            if k["limitations"]:
                st.markdown("**Known limitations**\n" + "\n".join(f"- {x}" for x in k["limitations"]))

# ----------------------------------------------------------------------------- reconciliation
with tab_recon:
    st.subheader("Published Finance weekly report vs governed gross sales")
    st.markdown(
        "Each step changes one thing. **Legacy replay** is our reconstruction of the nightly script "
        "(file-arrival date, no dedup, till channel). **Not reproducible** is the part of the published "
        "number the raw feeds cannot explain under any of the documented behaviours.")
    st.dataframe(rec, hide_index=True, use_container_width=True)
    show_query(q_rec)
    ch = st.selectbox("Channel", list(CHANNEL_COLORS))
    q_w = library.get("sales/finance_report_reconciliation_weekly").render({"channel": ch, "limit": "100"})
    w = sql(q_w)
    long = w[["week_ending", "published_gross", "governed_gross"]].melt(
        "week_ending", var_name="series", value_name="inr")
    long["series"] = long["series"].str.replace("_gross", "")
    long["crore"] = long["inr"] / 1e7
    st.altair_chart(alt.Chart(long).mark_line(strokeWidth=2).encode(
        x=alt.X("week_ending:T", title=None), y=alt.Y("crore:Q", title=f"{ch} ₹ crore per week"),
        color=alt.Color("series:N", scale=alt.Scale(domain=["governed", "published"], range=SERIES),
                        legend=alt.Legend(orient="top", title=None)),
        tooltip=[alt.Tooltip("week_ending:T"), "series", alt.Tooltip("crore:Q", format=",.2f")],
    ).properties(height=260), use_container_width=True)
    with st.expander("Week-by-week table"):
        st.dataframe(w, hide_index=True, use_container_width=True)
    show_query(q_w)

# ----------------------------------------------------------------------------- health
with tab_health:
    st.subheader("Data-quality checks (latest run)")
    st.dataframe(dq, hide_index=True, use_container_width=True)
    show_query(q_dq)
    st.subheader("Days with missing or partial data")
    q_g = library.get("data_quality/missing_data_days").render()
    st.dataframe(sql(q_g), hide_index=True, use_container_width=True)
    show_query(q_g)
    st.subheader("Manifest reconciliation")
    q_m = library.get("data_quality/manifest_reconciliation").render()
    st.dataframe(sql(q_m), hide_index=True, use_container_width=True)
    show_query(q_m)
    st.subheader("Last run: problems found and how they were handled")
    st.caption("The pipeline does not stop on bad data. It quarantines, rescues or maps what it can, "
               "reports everything here, and carries on with the good data.")
    q_i = library.get("data_quality/pipeline_issues").render()
    st.dataframe(sql(q_i), hide_index=True, use_container_width=True)
    show_query(q_i)
    st.subheader("Rows quarantined or flagged in silver")
    q_qs = library.get("data_quality/quarantine_summary").render()
    st.dataframe(sql(q_qs), hide_index=True, use_container_width=True)
    show_query(q_qs)
    st.subheader("Columns under a different name than the contract")
    q_cm = library.get("data_quality/column_mapping").render()
    st.dataframe(sql(q_cm), hide_index=True, use_container_width=True)
    show_query(q_cm)
    st.subheader("Last run, table by table: incremental or full")
    q_rs = library.get("data_quality/run_steps").render()
    st.dataframe(sql(q_rs), hide_index=True, use_container_width=True)
    show_query(q_rs)
