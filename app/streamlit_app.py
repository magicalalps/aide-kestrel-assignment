"""Kestrel Provisions: One Set of Numbers.

    uv run streamlit run app/streamlit_app.py

Every number on every page comes from a query that is shown next to it.
"""
from __future__ import annotations

import os
import sys
from collections import Counter, defaultdict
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
CHANNEL_NAMES = {"GT": "General Trade", "MT": "Modern Trade",
                 "HORECA": "Hotels, Restaurants & Cafés", "ECOM": "E-commerce"}
CHANNEL_HELP = {"GT": "neighbourhood kirana and independent stores",
                "MT": "supermarket and hypermarket chains",
                "HORECA": "hotels, restaurants, cafés and caterers",
                "ECOM": "online marketplaces and quick-commerce partners"}
CHANNEL_COLORS = {CHANNEL_NAMES[k]: v for k, v in
                  {"GT": "#257de0", "MT": "#f47230", "HORECA": "#00b894", "ECOM": "#f2a600"}.items()}
SERIES_NAMES = {"governed": "Computed from the raw feeds (governed)",
                "published": "Finance weekly report sent to the board (published)"}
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


@st.cache_data(show_spinner=False, ttl=600)   # the pipeline may have run since: refresh every 10 min
def sql(q: str) -> pd.DataFrame:
    return to_pandas(spark().sql(q))


def show_query(q: str, title: str = "Query"):
    with st.expander(f"{title}: show the SQL"):
        st.code(q.strip(), language="sql")


def table_exists(layer: str, name: str) -> bool:
    return (LAKE_DIR / layer / name / "_delta_log").exists()


def quarter_label(fyq: str) -> tuple[str, str]:
    """('FY27 Q1', '1 Apr 2026 – 30 Jun 2026')"""
    r = sql(f"SELECT min(calendar_date) AS a, max(calendar_date) AS b FROM silver.dim_date "
            f"WHERE fiscal_year_quarter = '{fyq}'").iloc[0]
    a, b = pd.Timestamp(r["a"]), pd.Timestamp(r["b"])
    return fyq.replace("-", " "), f"{a.day} {a:%b %Y} – {b.day} {b:%b %Y}"


def day(d) -> str:
    d = pd.Timestamp(d)
    return f"{d.day} {d:%b %Y}"


def week_span(week_ending) -> str:
    """Reporting weeks run Thursday to Wednesday and are labelled by the Wednesday."""
    end = pd.Timestamp(week_ending)
    start = end - pd.Timedelta(days=6)
    return f"Thu {start.day} {start:%b %Y} – Wed {end.day} {end:%b %Y}"


if not (LAKE_DIR / "gold" / "fct_sales_line" / "_delta_log").exists():
    st.error("The lakehouse has not been built yet. Run `uv run kestrel run` first (see README).")
    st.stop()

head_l, head_r = st.columns([5, 1])
head_l.title("Kestrel Provisions: One Set of Numbers")
if head_r.button("Refresh data", help="Re-read all tables now (auto-refresh every 10 min)."):
    st.cache_data.clear()
    st.rerun()
st.caption("Governed metrics over POS, reefer telemetry, WMS and ERP feeds, Jan 2025 - Jun 2026. "
           "Every figure links to the SQL that produced it.")

tab_over, tab_ask, tab_lib, tab_cat, tab_recon, tab_health, tab_pipe = st.tabs(
    ["Overview", "Ask", "Query library", "KPI catalogue", "Finance reconciliation",
     "Data-quality checks", "Pipeline report"])

# ----------------------------------------------------------------------------- data-quality checks
q_dq = library.get("data_quality/dq_check_results").render()
dq = sql(q_dq)
STATUS_ICON = {"PASS": "✅ passed", "FAIL": "❌ failed", "INFO": "ℹ️ for information", "ERROR_RUNNING": "⚠️ could not run"}


def dq_table(df: pd.DataFrame) -> pd.DataFrame:
    full = sql("SELECT check_name, stage FROM ops.dq_results")
    out = df.merge(full, on="check_name", how="left")
    fmt = lambda v: "" if pd.isna(v) else (f"{v:,.4g}" if abs(v) < 1000 else f"{v:,.0f}")
    return pd.DataFrame({
        "Result": out["status"].map(STATUS_ICON).fillna(out["status"]),
        "Severity": out["severity"].map({"ERROR": "Error: must pass", "WARN": "Warning: known defect sized",
                                         "INFO": "Information"}).fillna(out["severity"]),
        "Check": out["check_name"].str.replace("_", " ").str.capitalize(),
        "Area": out["domain"].str.replace("_", " ").str.capitalize(),
        "When": out["stage"].map({"silver": "Before gold is built", "gold": "After gold is built"}),
        "What it checks": out["why"],
        "Found": out["observed"].map(fmt),
        "Rule": out["operator"].fillna("") + " " + out["threshold"].map(fmt),
    })


# ----------------------------------------------------------------------------- KPI details
CAT = yaml.safe_load(CATALOGUE.read_text())
KPI = {k["id"]: k for k in CAT["kpis"]}
STATUS_BADGE = {"governed": "🟢 governed", "provisional": "🟡 provisional",
                "indicative": "🟠 indicative", "not_fit": "🔴 not fit for decisions"}
SQL_SHOWN: list[tuple[str, str]] = []   # (title, sql) for the dialog being drawn


def kpi_header(*ids: str) -> None:
    for kid in ids:
        k = KPI[kid]
        st.markdown(f"**{k['name']}** · {STATUS_BADGE[k['status']]} · owner: {k['owner']}")
        st.markdown(k["definition"].strip())
        st.code(k["formula"], language="text")
        if k.get("limitations"):
            with st.expander("Known limitations"):
                st.markdown("\n".join(f"- {x}" for x in k["limitations"]))


def dsql(q: str, title: str) -> pd.DataFrame:
    """Run a query for a dialog and remember it, so the dialog can show its SQL."""
    SQL_SHOWN.append((title, q))
    return sql(q)


def lib(qid: str, params: dict | None = None) -> pd.DataFrame:
    return dsql(library.get(qid).render(params or {}), f"sql/library/{qid}.sql")


def show_dialog_sql() -> None:
    for title, q in SQL_SHOWN:
        show_query(q, title)
    SQL_SHOWN.clear()


def channel_names(df: pd.DataFrame, col: str = "channel") -> pd.DataFrame:
    df = df.copy()
    df[col] = df[col].map(lambda c: CHANNEL_NAMES.get(c, "All channels" if pd.isna(c) else c))
    return df


def details_gross_sales():
    kpi_header("gross_sales")
    st.markdown(f"**By channel, {fyq} ({fyq_dates})**")
    t = channel_names(sales)[["channel", "gross_sales_crore", "share_of_gross_pct", "baskets", "sale_lines"]]
    st.dataframe(t.rename(columns={"channel": "Channel", "gross_sales_crore": "Gross sales (₹ cr)",
                                   "share_of_gross_pct": "Share (%)", "baskets": "Baskets",
                                   "sale_lines": "Sale lines"}), hide_index=True, width="stretch")
    qt = dsql("""SELECT fiscal_year_quarter, channel, round(sum(gross_sales) / 1e7, 2) AS gross_sales_crore
FROM gold.agg_sales_daily GROUP BY 1, 2 ORDER BY 1, 2""", "Gross sales by quarter and channel")
    qt = channel_names(qt)
    st.markdown("**Every quarter in the data** (the first and last may be partial)")
    st.altair_chart(alt.Chart(qt).mark_bar().encode(
        x=alt.X("fiscal_year_quarter:N", title=None), y=alt.Y("gross_sales_crore:Q", title="₹ crore"),
        color=alt.Color("channel:N", scale=alt.Scale(domain=list(CHANNEL_COLORS), range=list(CHANNEL_COLORS.values())),
                        legend=alt.Legend(orient="top", title=None)),
        tooltip=[alt.Tooltip("fiscal_year_quarter:N", title="Quarter"), alt.Tooltip("channel:N", title="Channel"),
                 alt.Tooltip("gross_sales_crore:Q", format=",.2f", title="Gross sales (₹ cr)")],
    ).properties(height=240), width="stretch")
    SQL_SHOWN.insert(0, ("sql/library/sales/gross_sales_by_channel_quarter.sql", q_sales))


def details_net_sales():
    kpi_header("net_sales")
    t = channel_names(sales).assign(
        gross=lambda d: d.gross_sales_inr / 1e7, net=lambda d: d.net_sales_inr / 1e7,
        discount=lambda d: (d.gross_sales_inr - d.net_sales_inr) / 1e7,
        discount_pct=lambda d: (100 * (d.gross_sales_inr - d.net_sales_inr) / d.gross_sales_inr).round(1))
    st.markdown(f"**By channel, {fyq} ({fyq_dates})**")
    st.dataframe(t[["channel", "gross", "discount", "net", "discount_pct"]].rename(columns={
        "channel": "Channel", "gross": "Gross (₹ cr)", "discount": "Discounts (₹ cr)", "net": "Net (₹ cr)",
        "discount_pct": "Discount (% of gross)"}), hide_index=True, width="stretch",
        column_config={c: st.column_config.NumberColumn(format="%.2f") for c in ["Gross (₹ cr)", "Discounts (₹ cr)", "Net (₹ cr)"]})
    SQL_SHOWN.insert(0, ("sql/library/sales/gross_sales_by_channel_quarter.sql", q_sales))


def details_baskets():
    kpi_header("basket_count")
    t = channel_names(sales).assign(avg=lambda d: (d.gross_sales_inr / d.baskets).round(0),
                                    lines=lambda d: (d.sale_lines / d.baskets).round(2))
    st.markdown(f"**By channel, {fyq} ({fyq_dates})**")
    st.dataframe(t[["channel", "baskets", "avg", "lines"]].rename(columns={
        "channel": "Channel", "baskets": "Baskets (till receipts)", "avg": "Average basket (₹)",
        "lines": "Lines per basket"}), hide_index=True, width="stretch")
    SQL_SHOWN.insert(0, ("sql/library/sales/gross_sales_by_channel_quarter.sql", q_sales))


def details_units():
    kpi_header("units_sold_eaches")
    m = dsql("""SELECT calendar_month, sum(units_eaches - units_eaches_assumed) AS converted_from_recorded_unit,
       sum(units_eaches_assumed) AS assumed_eaches_no_unit_in_feed
FROM gold.agg_sales_daily GROUP BY 1 ORDER BY 1""", "Units sold (eaches) by month")
    long = m.melt("calendar_month", var_name="basis", value_name="eaches")
    long["basis"] = long["basis"].map({"converted_from_recorded_unit": "Unit recorded in the feed",
                                       "assumed_eaches_no_unit_in_feed": "No unit in feed: assumed eaches"})
    st.markdown("**By month.** Before October 2025 the POS feed had no unit of measure, so every line is "
                "assumed to be in eaches.")
    st.altair_chart(alt.Chart(long).mark_bar().encode(
        x=alt.X("calendar_month:N", title=None), y=alt.Y("eaches:Q", title="Units (eaches)"),
        color=alt.Color("basis:N", scale=alt.Scale(range=SERIES), legend=alt.Legend(orient="top", title=None)),
        tooltip=[alt.Tooltip("calendar_month:N", title="Month"), alt.Tooltip("basis:N", title="Basis"),
                 alt.Tooltip("eaches:Q", format=",", title="Eaches")]).properties(height=240), width="stretch")


def details_breach():
    kpi_header("chilled_trip_breach_rate")
    m = lib("cold_chain/chilled_trip_breach_rate_by_month")
    long = m[["service_month", "breach_rate_pct", "any_reading_above_8c_pct"]].melt(
        "service_month", var_name="definition", value_name="pct")
    long["definition"] = long["definition"].map({"breach_rate_pct": "Sustained excursion (governed)",
                                                 "any_reading_above_8c_pct": "Any single reading above 8 °C"})
    st.markdown("**By month: governed definition vs the contract's literal one**")
    st.altair_chart(alt.Chart(long).mark_line(point=True).encode(
        x=alt.X("service_month:N", title=None), y=alt.Y("pct:Q", title="% of chilled trips"),
        color=alt.Color("definition:N", scale=alt.Scale(range=SERIES), legend=alt.Legend(orient="top", title=None)),
        tooltip=[alt.Tooltip("service_month:N", title="Month"), alt.Tooltip("definition:N", title="Definition"),
                 alt.Tooltip("pct:Q", format=".1f", title="%")]).properties(height=220), width="stretch")
    st.dataframe(m, hide_index=True, width="stretch")
    st.markdown("**All four definitions**")
    st.dataframe(cold, hide_index=True, width="stretch")
    SQL_SHOWN.append(("sql/library/cold_chain/excursion_definition_comparison.sql", q_cold))


def details_variance():
    kpi_header("legacy_report_variance")
    st.markdown(f"**{weeks} reporting weeks, {weeks_from} – {weeks_to}, in ₹ crore.** Read left to right: start "
                "from the board's figure, replay the old script's logic on the feeds, then correct one thing at a "
                "time until you reach the governed figure. *Not reproducible* is what the feeds cannot explain.")
    t = channel_names(rec)[["channel", "published_crore", "legacy_logic_replayed_crore", "less_duplicates_crore",
                            "less_ingest_vs_sale_date_crore", "less_channel_reclassification_crore",
                            "governed_crore", "published_not_reproducible_crore", "published_vs_governed_pct"]]
    st.dataframe(t.rename(columns={
        "channel": "Channel", "published_crore": "Board report", "legacy_logic_replayed_crore": "Old script replayed",
        "less_duplicates_crore": "− duplicates", "less_ingest_vs_sale_date_crore": "− dated by file arrival",
        "less_channel_reclassification_crore": "− channel from till", "governed_crore": "Governed",
        "published_not_reproducible_crore": "Not reproducible", "published_vs_governed_pct": "Report vs governed (%)"}),
        hide_index=True, width="stretch")
    st.caption("Week-by-week detail and charts per channel: Finance reconciliation tab.")
    SQL_SHOWN.append(("sql/library/sales/finance_report_reconciliation_summary.sql", q_rec))


def details_orders():
    kpi_header("order_count", "order_value_comparable")
    st.markdown(f"**By source system, {fyq} ({fyq_dates})**. PARTNER_API reports gross value about 8.8% above "
                "the other sources, so a comparable value is published alongside the reported one.")
    st.dataframe(orders_q, hide_index=True, width="stretch")
    SQL_SHOWN.append(("sql/library/orders/order_value_by_source.sql", q_orders))


def details_dispatch():
    kpi_header("dispatch_recorded_rate", "on_time_dispatch_rate")
    m = lib("service/on_time_dispatch_by_month")
    st.markdown("**By order month.** The ERP never records delivery, so service level is measured at dispatch.")
    st.altair_chart(alt.Chart(m).mark_line(point=True, color=SERIES[0]).encode(
        x=alt.X("order_month:N", title=None), y=alt.Y("dispatch_recorded_pct:Q", title="% of orders with a dispatch"),
        tooltip=[alt.Tooltip("order_month:N", title="Month"), alt.Tooltip("orders:Q", format=",", title="Orders"),
                 alt.Tooltip("dispatch_recorded_pct:Q", title="Dispatch recorded (%)"),
                 alt.Tooltip("on_time_dispatch_pct_of_dispatched:Q", title="On time, of dispatched (%)")],
    ).properties(height=220), width="stretch")
    st.dataframe(m, hide_index=True, width="stretch")


def details_stitch():
    kpi_header("cycle_stitch_coverage", "dock_to_dispatch_hours")
    st.markdown("**Why the cycle time cannot be trusted:** an order's scans rarely form a receive-to-dispatch "
                "sequence at one warehouse.")
    st.dataframe(lib("warehouse/cycle_stitch_diagnostics"), hide_index=True, width="stretch")
    st.markdown("**By warehouse** (median shown for transparency, not for decisions)")
    st.dataframe(lib("warehouse/dock_to_dispatch_by_warehouse"), hide_index=True, width="stretch")


def details_outlets():
    kpi_header("outlet_channel_changes")
    t = lib("master_data/outlet_channel_change_summary")
    t = channel_names(channel_names(t, "channel_from"), "channel_to")
    st.markdown("**Channel moves, Jan 2025 – Jun 2026.** Sales are attributed to the channel the outlet had on the "
                "day of the sale.")
    st.dataframe(t.rename(columns={"channel_from": "From", "channel_to": "To", "changes": "Changes",
                                   "outlets": "Outlets"}), hide_index=True, width="stretch")


def details_gaps():
    kpi_header("data_gap_days")
    st.dataframe(gaps_over, hide_index=True, width="stretch")
    st.caption("More in the Pipeline report tab: missing files, unreadable files, schema mismatches.")
    SQL_SHOWN.append(("sql/library/data_quality/missing_data_days.sql", q_gaps))


DETAILS = {"gross": details_gross_sales, "net": details_net_sales, "baskets": details_baskets,
           "units": details_units, "breach": details_breach, "variance": details_variance,
           "orders": details_orders, "dispatch": details_dispatch, "stitch": details_stitch,
           "outlets": details_outlets, "gaps": details_gaps}


@st.dialog("KPI details", width="large")
def kpi_dialog(key: str):
    SQL_SHOWN.clear()
    DETAILS[key]()
    show_dialog_sql()


def tile(col, key: str, kpi_id: str | None, label: str, value, delta: str, help_text: str) -> None:
    icon = STATUS_BADGE[KPI[kpi_id]["status"]].split()[0] + " " if kpi_id else ""
    with col:
        st.metric(icon + label, value, delta=delta, delta_color="off", help=help_text)
        if st.button("Details", key=f"btn_{key}"):
            kpi_dialog(key)


# ----------------------------------------------------------------------------- overview
with tab_over:
    q_sales = library.get("sales/gross_sales_by_channel_quarter").render()
    sales = sql(q_sales)
    sales["channel_name"] = sales["channel"].map(CHANNEL_NAMES).fillna(sales["channel"])
    sales["channel_desc"] = sales["channel"].map(CHANNEL_HELP).fillna("")
    q_cold = library.get("cold_chain/excursion_definition_comparison").render()
    cold = sql(q_cold)
    q_rec = library.get("sales/finance_report_reconciliation_summary").render()
    rec = sql(q_rec)

    fyq, fyq_dates = quarter_label(sales["fiscal_year_quarter"].iloc[0])
    total = rec[rec["channel"].isna()].iloc[0]
    weeks = int(rec[rec["channel"].notna()]["weeks"].max())
    p = {x.name: x.default for x in library.get("sales/finance_report_reconciliation_summary").params}
    wr = sql(f"SELECT min(week_ending) AS a, max(week_ending) AS b FROM gold.finance_weekly_reconciliation "
             f"WHERE published_gross IS NOT NULL AND week_ending BETWEEN '{p['from_week']}' AND '{p['to_week']}'").iloc[0]
    weeks_from, weeks_to = day(pd.Timestamp(wr["a"]) - pd.Timedelta(days=6)), day(wr["b"])
    gap_cr = total["published_crore"] - total["governed_crore"]
    pct = total["published_vs_governed_pct"]

    # Data for the second and third rows: the same quarter wherever the KPI has one.
    months = sql(f"SELECT min(calendar_month) AS a, max(calendar_month) AS b FROM silver.dim_date "
                 f"WHERE fiscal_year_quarter = '{sales['fiscal_year_quarter'].iloc[0]}'").iloc[0]
    units = sql(f"SELECT sum(units_eaches) AS u, sum(units_eaches_assumed) AS a FROM gold.agg_sales_daily "
                f"WHERE fiscal_year_quarter = '{sales['fiscal_year_quarter'].iloc[0]}'").iloc[0]
    q_orders = library.get("orders/order_value_by_source").render({"fiscal_quarter": sales["fiscal_year_quarter"].iloc[0]})
    orders_q = sql(q_orders)
    disp = sql(library.get("service/on_time_dispatch_by_month").render(
        {"from_month": months["a"], "to_month": months["b"]}))
    disp_rate = (disp.orders * disp.dispatch_recorded_pct).sum() / disp.orders.sum()
    ontime = (disp.orders * disp.dispatch_recorded_pct * disp.on_time_dispatch_pct_of_dispatched).sum() \
        / (disp.orders * disp.dispatch_recorded_pct).sum()
    stitch = sql(library.get("warehouse/cycle_stitch_diagnostics").render())
    stitched = int(stitch.loc[(stitch.dock_to_dispatch_status == "VALID")
                              & stitch.cycle_length_band.str.contains("plausible"), "order_warehouse_groups"].sum())
    groups = int(stitch["order_warehouse_groups"].sum())
    outl = sql("SELECT (SELECT count(DISTINCT outlet_code) FROM gold.outlet_channel_change) AS changed, "
               "(SELECT count(DISTINCT outlet_code) FROM gold.dim_outlet_history) AS outlets, "
               "(SELECT count(*) FROM gold.outlet_channel_change) AS changes").iloc[0]
    q_gaps = library.get("data_quality/missing_data_days").render()
    gaps_over = sql(q_gaps)
    gross = sales["gross_sales_inr"].sum()

    st.caption("🟢 governed · 🟡 provisional · 🟠 indicative · 🔴 not fit for decisions: how far each number can "
               "be trusted (see KPI catalogue). Click **Details** under a tile for the breakdown and its SQL.")
    r1 = st.columns(4)
    tile(r1[0], "gross", "gross_sales", f"Gross sales, {fyq}", f"₹{gross / 1e7:,.1f} cr", fyq_dates,
         f"POS sales before discounts, {fyq_dates}; duplicates and quarantined lines excluded.")
    tile(r1[1], "breach", "chilled_trip_breach_rate", "Chilled trips that breached temperature",
         f"{cold['pct'].iloc[3]:.1f}%", f"not {cold['pct'].iloc[0]:.0f}% as the raw readings suggest",
         "Chilled trips above 8 °C for two consecutive readings within 120 min.")
    tile(r1[2], "variance", "legacy_report_variance", "Board report vs actual sales", f"{pct:+.1f}%",
         f"₹{abs(gap_cr):,.1f} cr {'lower' if gap_cr < 0 else 'higher'} over {weeks} weeks",
         f"Board's weekly report vs POS feeds; {weeks} Thu–Wed weeks, {weeks_from} – {weeks_to}.")
    tile(r1[3], "dispatch", "dispatch_recorded_rate", f"Orders with a dispatch recorded, {fyq}", f"{disp_rate:.1f}%",
         f"on time: {ontime:.0f}% of those dispatched", "Share of orders the ERP shows as dispatched.")

    st.markdown(f"##### Sales and orders, {fyq}")
    r2 = st.columns(4)
    tile(r2[0], "net", "net_sales", "Net sales", f"₹{sales['net_sales_inr'].sum() / 1e7:,.1f} cr",
         f"discounts {100 * (1 - sales['net_sales_inr'].sum() / gross):.1f}% of gross",
         "Gross sales minus line discounts, same quarter and rules.")
    tile(r2[1], "units", "units_sold_eaches", "Units sold (eaches)", f"{units['u'] / 1e6:,.2f} M",
         f"{100 * units['a'] / units['u']:.0f}% assumed (no unit in feed)",
         "Quantities converted to single units using the product's case pack.")
    tile(r2[2], "baskets", "basket_count", "Baskets (till receipts)", f"{sales['baskets'].sum():,}",
         f"average ₹{gross / sales['baskets'].sum():,.0f} per basket", "Distinct till receipts in the quarter.")
    tile(r2[3], "orders", "order_count", "ERP orders", f"{int(orders_q.orders.sum()):,}",
         f"₹{orders_q.order_value_comparable_crore.sum():,.0f} cr comparable value",
         "Orders placed in the ERP; value adjusted for PARTNER_API's uplift.")

    st.markdown("##### Operations and data")
    r3 = st.columns(4)
    tile(r3[0], "stitch", "dock_to_dispatch_hours", "Dock-to-dispatch time", "Not measurable",
         f"only {stitched:,} of {groups / 1e6:,.2f} M cycles plausible",
         "Warehouse scans don't link receive to dispatch, so cycle time isn't reliable.")
    tile(r3[1], "outlets", "outlet_channel_changes", "Outlets that changed channel",
         f"{100 * outl['changed'] / outl['outlets']:.0f}%",
         f"{int(outl['changed']):,} of {int(outl['outlets']):,} outlets · {int(outl['changes']):,} changes",
         "Outlets reclassified in the ERP during Jan 2025 – Jun 2026.")
    tile(r3[2], "gaps", "data_gap_days", "Days with missing data", f"{len(gaps_over)}",
         f"{gaps_over['feed'].nunique() if len(gaps_over) else 0} feed(s) affected",
         "Days a feed, device or store sent nothing or far less than usual.")
    st.divider()

    left, right = st.columns(2)
    with left:
        st.subheader(f"Gross sales by channel, {fyq} ({fyq_dates})")
        chart = alt.Chart(sales).mark_bar(cornerRadiusEnd=4).encode(
            y=alt.Y("channel_name:N", sort="-x", title=None),
            x=alt.X("gross_sales_crore:Q", title="Gross sales, ₹ crore"),
            color=alt.Color("channel_name:N", scale=alt.Scale(domain=list(CHANNEL_COLORS),
                                                              range=list(CHANNEL_COLORS.values())), legend=None),
            tooltip=[alt.Tooltip("channel_name:N", title="Channel"),
                     alt.Tooltip("channel_desc:N", title="Who buys"),
                     alt.Tooltip("gross_sales_crore:Q", format=",.2f", title="Gross sales (₹ crore)"),
                     alt.Tooltip("share_of_gross_pct:Q", format=".1f", title="Share of the quarter's sales (%)"),
                     alt.Tooltip("baskets:Q", format=",", title="Baskets (till receipts)"),
                     alt.Tooltip("sale_lines:Q", format=",", title="Sale lines")],
        ).properties(height=220)
        st.altair_chart(chart, width="stretch")
        st.caption(" · ".join(f"**{v}** ({k}): {CHANNEL_HELP[k]}" for k, v in CHANNEL_NAMES.items()))
        show_query(q_sales)
    with right:
        st.subheader("How many chilled trips breached? It depends on the definition")
        st.dataframe(cold, hide_index=True, width="stretch")
        st.caption("Row 4 is the agreed (governed) definition. Rows 1-3 show why the number people quote is "
                   "much higher: Fahrenheit readings taken as Celsius, and single spikes counted as breaches.")
        show_query(q_cold)

    st.subheader("Weekly gross sales: board report vs computed from the feeds")
    st.markdown(f"- **{SERIES_NAMES['published']}**: the number leadership has been seeing.\n"
                f"- **{SERIES_NAMES['governed']}**: the same measure rebuilt from the raw POS feeds with the "
                f"agreed rules.\n\nIf the report were right, the two lines would sit on top of each other. Over "
                f"{weeks} weeks ({weeks_from} – {weeks_to}) the report is {abs(pct):.1f}% {'below' if gap_cr < 0 else 'above'} the feeds, and "
                f"individual weeks are off by {total['mean_abs_weekly_variance_pct']:.0f}% on average.")
    q_week = """SELECT week_ending, sum(governed_gross)/1e7 AS governed, sum(published_gross)/1e7 AS published
FROM gold.finance_weekly_reconciliation WHERE published_gross IS NOT NULL AND NOT is_partial_week
GROUP BY week_ending ORDER BY week_ending"""
    wk = sql(q_week).melt("week_ending", var_name="series", value_name="crore")
    wk["series"] = wk["series"].map(SERIES_NAMES)
    wk["week"] = wk["week_ending"].map(week_span)
    line = alt.Chart(wk).mark_line(strokeWidth=2).encode(
        x=alt.X("week_ending:T", title="Week ending (Wednesday)"), y=alt.Y("crore:Q", title="₹ crore per week"),
        color=alt.Color("series:N", scale=alt.Scale(domain=list(SERIES_NAMES.values()), range=SERIES),
                        legend=alt.Legend(orient="top", title=None, labelLimit=400)),
        tooltip=[alt.Tooltip("week:N", title="Week"), alt.Tooltip("series:N", title="Series"),
                 alt.Tooltip("crore:Q", format=",.2f", title="Gross sales (₹ crore)")])
    st.altair_chart(line.properties(height=260), width="stretch")
    st.caption("Each point is one reporting week, Thursday to Wednesday, plotted at the Wednesday it ends "
               "(the weeks the Finance report uses).")
    st.caption("Why they differ (duplicates, sales dated by file arrival, channel taken from the till) is broken "
               "down in the Finance reconciliation tab.")
    show_query(q_week)

# ----------------------------------------------------------------------------- pipeline report
ISSUE_CATEGORY = {
    "FEED_FOLDER_MISSING": "Missing files", "FEED_NO_FILES": "Missing files",
    "FILES_REMOVED_FROM_LANDING": "Missing files", "MANIFEST_MISSING": "Missing files",
    "MANIFEST_UNREADABLE": "Missing files", "REFERENCE_FILE_MISSING": "Missing files",
    "REFERENCE_FOLDER_MISSING": "Missing files", "FEED_EMPTY_TABLE_CREATED": "Missing files",
    "FILE_UNREADABLE": "Unreadable files", "FILE_STILL_QUARANTINED": "Unreadable files",
    "FILE_CHANGED": "Changed files",
    "TYPE_CONFLICT": "Schema mismatch", "TYPE_CAST_LOSSLESS": "Schema mismatch",
    "COLUMN_MISSING_IN_SOME_FILES": "Schema mismatch", "COLUMN_MISSING": "Schema mismatch",
    "COLUMN_NAME_CASE": "Column names", "COLUMN_RENAMED_MAPPED": "Column names",
    "COLUMN_UNEXPECTED_REJECTED": "Column names",
    "ROWS_QUARANTINED": "Bad data",
    "STEP_FAILED": "Pipeline failure", "STAGE_FAILED": "Pipeline failure",
    "FEED_LOAD_FAILED": "Pipeline failure", "SQL_FILE_NOT_SCHEDULED": "Pipeline failure",
    "INFERENCE_CONTEXT_CHANGED": "Other",
}
SEV_ICON = {"ERROR": "🔴 Error", "WARN": "🟠 Warning", "INFO": "🔵 Info"}


def schema_differences() -> pd.DataFrame:
    """Per feed, columns whose type differs between files or that some files lack (from file footers)."""
    inv = sql("SELECT feed, schema_sig, count(*) AS files FROM ops.file_inventory "
              "WHERE readable AND schema_sig IS NOT NULL GROUP BY 1, 2")
    mapping = sql("SELECT feed, variant_column, contract_column, decision FROM ops.column_mapping") \
        if table_exists("ops", "column_mapping") else pd.DataFrame(columns=["feed", "variant_column"])
    mapped = {(r.feed, r.variant_column): (r.contract_column, r.decision) for r in mapping.itertuples()}
    by_contract = defaultdict(list)
    for (f, v), (c, d) in mapped.items():
        if d == "ACCEPTED":
            by_contract[(f, c)].append(v)
    rows = []
    for feed, g in inv.groupby("feed"):
        total = int(g["files"].sum())
        cols: dict[str, Counter] = defaultdict(Counter)
        for sig, n in zip(g["schema_sig"], g["files"]):
            for part in sig.split("|"):
                name, typ = part.split(":", 1)
                cols[name][typ] += int(n)
        for name, types in sorted(cols.items()):
            present = sum(types.values())
            if len(types) == 1 and present == total:
                continue
            problems, handling = [], []
            if len(types) > 1:
                problems.append("different data types")
                handling.append("cast to one type where the value is unchanged; any other value kept as text "
                                "in _rescued_data")
            if present < total:
                problems.append(f"missing in {total - present:,} of {total:,} files")
                if (feed, name) in mapped:
                    c, d = mapped[(feed, name)]
                    handling.append(f"another name for '{c}': used in silver" if d == "ACCEPTED"
                                    else "not in the contract: not used in silver")
                elif by_contract.get((feed, name)):
                    handling.append(f"those files carry it as {', '.join(repr(v) for v in by_contract[(feed, name)])}"
                                    f", which is used instead")
                else:
                    handling.append("NULL in silver for rows from those files")
            rows.append({"Feed": feed, "Column": name, "Problem": "; ".join(problems),
                         "Types seen (files)": ", ".join(f"{t} ({n:,})" for t, n in types.most_common()),
                         "How it was handled": "; ".join(handling)})
    return pd.DataFrame(rows, columns=["Feed", "Column", "Problem", "Types seen (files)", "How it was handled"])


def rescued_counts() -> pd.DataFrame:
    rows = []
    for feed in ["pos_transactions", "reefer_telemetry", "wms_scan_events", "erp_outlet_master",
                 "erp_product_master", "erp_sales_order_header"]:
        if not table_exists("bronze", feed):
            continue
        try:
            n = int(sql(f"SELECT count(*) AS n FROM bronze.{feed} WHERE _rescued_data IS NOT NULL").iloc[0]["n"])
        except Exception:  # noqa: BLE001 - table from an older pipeline without the column
            n = 0
        rows.append({"Feed": feed, "Values that could not be cast (kept in _rescued_data)": n})
    return pd.DataFrame(rows)


with tab_pipe:
    if not table_exists("ops", "run_log"):
        st.info("No pipeline run has been logged yet. Run `uv run kestrel run`.")
    else:
        st.markdown("Everything the pipeline found wrong with the incoming data, and what it did about it. "
                    "**The pipeline does not stop on bad data:** it skips unreadable files, rescues values it "
                    "cannot cast, maps renamed columns, keeps bad rows aside (quarantined), and carries on with "
                    "the good data. Only the problems listed under *Pipeline failures* mean something did not run.")
        runs = sql("""SELECT run_id, min(logged_at) AS started, max(logged_at) AS finished,
                             sum(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed_steps,
                             sum(CASE WHEN mode = 'full' AND status = 'OK' THEN 1 ELSE 0 END) AS rebuilt_in_full,
                             sum(CASE WHEN mode = 'incremental' AND status = 'OK' THEN 1 ELSE 0 END) AS loaded_incrementally,
                             sum(CASE WHEN status IN ('NO_CHANGE', 'SKIPPED') THEN 1 ELSE 0 END) AS unchanged_or_skipped
                      FROM ops.run_log GROUP BY run_id ORDER BY run_id DESC""")
        issues = sql("SELECT * FROM ops.pipeline_issues") if table_exists("ops", "pipeline_issues") \
            else pd.DataFrame(columns=["run_id", "stage", "feed", "object", "column_name", "issue", "severity",
                                       "rows_affected", "action", "detail"])
        issues["category"] = issues["issue"].map(ISSUE_CATEGORY).fillna("Other")
        last = runs.iloc[0]
        last_issues = issues[issues["run_id"] == last["run_id"]]

        # Current state, from the tables the pipeline keeps (not only what the last run saw).
        bad_files = sql("SELECT feed, file_path, error, first_seen_run FROM ops.file_inventory WHERE NOT readable "
                        "ORDER BY feed, file_path")
        schema = schema_differences()
        cmap = sql("SELECT * FROM ops.column_mapping") if table_exists("ops", "column_mapping") else pd.DataFrame()
        qsum = sql("SELECT * FROM ops.quarantine_summary") if table_exists("ops", "quarantine_summary") \
            else pd.DataFrame(columns=["table_name", "row_status", "issue", "rows"])
        manifest = sql("SELECT * FROM ops.manifest_reconciliation")
        gaps = sql(library.get("data_quality/missing_data_days").render())
        missing_issues = issues[(issues["category"] == "Missing files") & (issues["run_id"] == last["run_id"])]
        missing_parts = manifest[manifest["status"].isin(["MISSING_PARTITION"])] \
            if "status" in manifest else manifest.iloc[0:0]
        failures = issues[issues["category"] == "Pipeline failure"]
        last_failures = failures[failures["run_id"] == last["run_id"]]
        quarantined = int(qsum.loc[qsum["row_status"].isin(["QUARANTINED", "REJECTED"]), "rows"].sum())
        flagged = int(qsum.loc[qsum["row_status"] == "WARN", "rows"].sum())

        st.subheader(f"Last run: {pd.Timestamp(last['started']):%d %b %Y, %H:%M} UTC")
        ok = int(last["failed_steps"]) == 0 and last_failures.empty
        st.markdown(("✅ **Completed: every step ran.** " if ok else
                     f"🔴 **Completed with {int(last['failed_steps'])} failed step(s)**: later steps ran on the "
                     f"data that was available. ")
                    + f"{int(last['loaded_incrementally'])} steps loaded only new data, "
                      f"{int(last['rebuilt_in_full'])} were rebuilt in full, "
                      f"{int(last['unchanged_or_skipped'])} had nothing new and were skipped. "
                      f"Run id `{last['run_id']}`.")

        t = st.columns(6)
        t[0].metric("Missing files or feeds", len(missing_issues) + len(missing_parts),
                    delta=f"{len(gaps)} days with missing data", delta_color="off",
                    help="Missing or empty feeds, manifest or reference files, and days with no data.")
        t[1].metric("Unreadable files", len(bad_files), delta="skipped, retried if replaced", delta_color="off",
                    help="Corrupt files: not loaded, retried when the file changes.")
        t[2].metric("Schema mismatches", len(schema),
                    delta=f"{int(rescued_counts().iloc[:, 1].sum()) if table_exists('bronze', 'pos_transactions') else 0:,} values rescued",
                    delta_color="off",
                    help="Columns whose type differs between files, or missing from some files.")
        t[3].metric("Column name differences", len(cmap),
                    delta=f"{int((cmap.get('decision') == 'ACCEPTED').sum()) if len(cmap) else 0} used · "
                          f"{int((cmap.get('decision') == 'REJECTED').sum()) if len(cmap) else 0} rejected",
                    delta_color="off",
                    help="Columns under a non-contract name: used if the data matches, else rejected.")
        t[4].metric("Bad rows quarantined", f"{quarantined:,}", delta=f"{flagged:,} more flagged, still used",
                    delta_color="off",
                    help="Unusable rows kept in silver with the reason, left out of gold.")
        t[5].metric("Pipeline failures", len(last_failures), delta=f"{len(failures)} in all logged runs",
                    delta_color="off",
                    help="Steps that errored; the run continued on the previous tables.")

        s1, s2, s3, s4, s5, s6, s7 = st.tabs(["Missing files", "Unreadable files", "Schema mismatch",
                                              "Column names", "Bad data", "Pipeline failures", "Run history"])
        with s1:
            st.markdown("**Feed folders, manifest and reference files (last run)**")
            if missing_issues.empty:
                st.success("Every feed folder has files; the manifest and all reference files are present.")
            else:
                st.dataframe(missing_issues[["severity", "issue", "feed", "object", "action", "detail"]],
                             hide_index=True, width="stretch")
            st.markdown("**Manifest vs files received**: one row per partition that does not match the manifest")
            bad_manifest = manifest[~manifest["status"].isin(["OK", "NO_MANIFEST_COVERAGE"])] \
                if "status" in manifest else manifest
            st.dataframe(bad_manifest.drop(columns=["checked_at"], errors="ignore"), hide_index=True, width="stretch")
            st.markdown("**Days with missing or partial data**: by feed, device, gateway or store")
            st.dataframe(gaps, hide_index=True, width="stretch")
        with s2:
            st.caption("Not loaded. Rows in these files are counted as missing in the manifest reconciliation.")
            if bad_files.empty:
                st.success("Every file could be read.")
            else:
                st.dataframe(bad_files, hide_index=True, width="stretch")
        with s3:
            st.caption("From the file footers of every file received. A type is only changed when the value "
                       "means the same thing in both (e.g. 12 and \"12\"); anything else is kept as text in "
                       "_rescued_data and the column is left NULL for that row.")
            if schema.empty:
                st.success("Every file of every feed has the same columns and types.")
            else:
                st.dataframe(schema, hide_index=True, width="stretch")
            st.dataframe(rescued_counts(), hide_index=True, width="stretch")
            hist = issues[issues["category"] == "Schema mismatch"]
            if not hist.empty:
                with st.expander("Schema issues reported, all logged runs"):
                    st.dataframe(hist[["run_id", "severity", "issue", "feed", "column_name", "rows_affected",
                                       "action", "detail"]].sort_values("run_id", ascending=False),
                                 hide_index=True, width="stretch")
        with s4:
            st.caption("Judged on four things: the names are related, the types match, the values look alike, "
                       "and the two columns are never both filled on the same row.")
            if cmap.empty:
                st.success("Every column arrives under its contract name.")
            else:
                st.dataframe(cmap.drop(columns=["decided_at"], errors="ignore"), hide_index=True, width="stretch",
                             column_config={"evidence": st.column_config.TextColumn(width="large")})
        with s5:
            st.caption("QUARANTINED: unusable, kept in silver with the reason in _dq_issues, left out of gold. "
                       "REJECTED: change records that could not be applied (silver.*_rejected). "
                       "WARN: used, with the issue recorded.")
            st.dataframe(qsum.drop(columns=["summarised_at"], errors="ignore")
                         .sort_values(["row_status", "rows"], ascending=[True, False]),
                         hide_index=True, width="stretch")
        with s6:
            if failures.empty:
                st.success("No step has failed in any logged run.")
            else:
                st.dataframe(failures[["run_id", "stage", "issue", "object", "action", "detail"]]
                             .sort_values("run_id", ascending=False), hide_index=True, width="stretch")
            fl = sql("SELECT run_id, stage, object, mode, detail FROM ops.run_log WHERE status = 'FAILED' "
                     "ORDER BY run_id DESC")
            if not fl.empty:
                st.markdown("**Failed steps**")
                st.dataframe(fl, hide_index=True, width="stretch")
        with s7:
            counts = issues.pivot_table(index="run_id", columns="severity", values="issue", aggfunc="count",
                                        fill_value=0).reset_index() if len(issues) else pd.DataFrame(columns=["run_id"])
            hist = runs.merge(counts, on="run_id", how="left").fillna(0)
            hist["duration_s"] = (pd.to_datetime(hist["finished"]) - pd.to_datetime(hist["started"])).dt.total_seconds().round()
            st.dataframe(hist.drop(columns=["finished"]), hide_index=True, width="stretch")
            pick = st.selectbox("Issues reported by run", runs["run_id"].tolist())
            sel = issues[issues["run_id"] == pick].copy()
            sel["severity"] = sel["severity"].map(SEV_ICON).fillna(sel["severity"])
            st.dataframe(sel[["severity", "category", "issue", "stage", "feed", "object", "column_name",
                              "rows_affected", "action", "detail"]], hide_index=True, width="stretch")
        with st.expander("Where this comes from"):
            st.markdown("`ops.pipeline_issues` (every issue, every run) · `ops.run_log` (every step) · "
                        "`ops.file_inventory` (every file received) · `ops.column_mapping` · "
                        "`ops.quarantine_summary` · `ops.manifest_reconciliation` · `ops.data_gaps`. "
                        "All are queryable in the Query library under *data_quality*.")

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
                    st.dataframe(pd.DataFrame(s.rows, columns=s.columns), hide_index=True, width="stretch")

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
            st.dataframe(res, hide_index=True, width="stretch")
            st.download_button("Download CSV", res.to_csv(index=False), file_name=f"{chosen.path.stem}.csv")
    except ValueError as e:
        st.error(str(e))

# ----------------------------------------------------------------------------- catalogue
with tab_cat:
    cat = yaml.safe_load(CATALOGUE.read_text())
    st.markdown(
        "**What this is.** The agreed definition of every number in this app: what it measures, the exact "
        "formula, which feeds and tables it comes from, what is excluded, who owns it, and what it cannot "
        "tell you.\n\n"
        "**Why it is needed.** Kestrel's problem is that the same question gets different answers: the board "
        "report, the till data and the ERP disagree on sales, and 'a third of trips breach' depends on how a "
        "breach is counted. The catalogue fixes one definition per KPI, so anyone quoting a number, a query in "
        "the library, or the *Ask* assistant uses the same rule. The pipeline checks the catalogue against the "
        "SQL on every run, so a definition cannot drift away from the code that computes it.\n\n"
        "**Status tells you how far to trust it:** 🟢 *governed*: agreed and complete, fit for decisions · "
        "🟡 *provisional*: usable, with a known gap stated under limitations · 🟠 *indicative*: direction only · "
        "🔴 *not fit for decisions*: the source data cannot support it yet, shown so the gap is visible.")
    with st.expander("Conventions used by every KPI"):
        for k, v in (cat.get("conventions") or {}).items():
            st.markdown(f"- **{k.replace('_', ' ')}**: {v.strip() if isinstance(v, str) else v}")
    status_badge = STATUS_BADGE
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
            if k["queries"] and st.toggle("Show SQL", key=f"sql_{k['id'] if 'id' in k else k['name']}"):
                qtabs = st.tabs([q.split("/")[-1].replace("_", " ") for q in k["queries"]])
                for qt, qid in zip(qtabs, k["queries"]):
                    with qt:
                        lq = library.get(qid)
                        st.caption(f"`sql/library/{qid}.sql` · {lq.title}"
                                   + (" · parameters shown at their defaults" if lq.params else ""))
                        try:
                            st.code(lq.render().strip(), language="sql")
                        except ValueError:
                            st.code(lq.path.read_text().strip(), language="sql")

# ----------------------------------------------------------------------------- reconciliation
with tab_recon:
    st.subheader("Finance weekly report (sent to the board) vs gross sales computed from the feeds")
    st.markdown(
        f"**Period:** {weeks} reporting weeks, {weeks_from} – {weeks_to}. A reporting week runs Thursday to "
        f"Wednesday and is labelled by the Wednesday it ends (`week_ending`).\n\n"
        "Each step changes one thing. **Legacy replay** is our reconstruction of the nightly script "
        "(file-arrival date, no dedup, till channel). **Not reproducible** is the part of the published "
        "number the raw feeds cannot explain under any of the documented behaviours.")
    st.dataframe(rec, hide_index=True, width="stretch")
    show_query(q_rec)
    ch = st.selectbox("Channel", list(CHANNEL_NAMES), format_func=lambda c: f"{CHANNEL_NAMES[c]} ({c})")
    q_w = library.get("sales/finance_report_reconciliation_weekly").render({"channel": ch, "limit": "100"})
    w = sql(q_w)
    w.insert(0, "week_start", (pd.to_datetime(w["week_ending"]) - pd.Timedelta(days=6)).dt.date)
    long = w[["week_ending", "published_gross", "governed_gross"]].melt(
        "week_ending", var_name="series", value_name="inr")
    long["week"] = long["week_ending"].map(week_span)
    long["series"] = long["series"].str.replace("_gross", "").map(SERIES_NAMES)
    long["crore"] = long["inr"] / 1e7
    st.altair_chart(alt.Chart(long).mark_line(strokeWidth=2).encode(
        x=alt.X("week_ending:T", title="Week ending (Wednesday)"),
        y=alt.Y("crore:Q", title=f"{CHANNEL_NAMES[ch]}: ₹ crore per week"),
        color=alt.Color("series:N", scale=alt.Scale(domain=list(SERIES_NAMES.values()), range=SERIES),
                        legend=alt.Legend(orient="top", title=None, labelLimit=400)),
        tooltip=[alt.Tooltip("week:N", title="Week"), alt.Tooltip("series:N", title="Series"),
                 alt.Tooltip("crore:Q", format=",.2f", title="Gross sales (₹ crore)")],
    ).properties(height=260), width="stretch")
    with st.expander("Week-by-week table (week_start Thursday to week_ending Wednesday)"):
        st.dataframe(w, hide_index=True, width="stretch")
    show_query(q_w)

# ----------------------------------------------------------------------------- data-quality checks
with tab_health:
    n_err = int(((dq.status == "FAIL") & (dq.severity == "ERROR")).sum())
    n_warn = int(((dq.status == "FAIL") & (dq.severity == "WARN")).sum())
    a, b, c, d = st.columns(4)
    a.metric("Checks run", len(dq), help="Checks run on silver before gold is built, and on gold after.")
    b.metric("Passed", f"{int((dq.status == 'PASS').sum())} of {len(dq)}")
    c.metric("Errors", n_err, help="Checks that must pass for the numbers to be trusted.")
    d.metric("Source defects found", n_warn, help="Known problems in the incoming data, measured and handled.")
    st.caption("**Error** checks guard the governed numbers (e.g. no duplicate sale lines). **Warning** checks "
               "measure known problems in the source feeds: a failed warning means the defect is present, sized, "
               "and handled. **Information** checks only report a count.")
    show = st.segmented_control("Show", ["All", "Failed", "Passed", "Information"], default="All", key="dq_filter")
    df = {"Failed": dq[dq.status.isin(["FAIL", "ERROR_RUNNING"])], "Passed": dq[dq.status == "PASS"],
          "Information": dq[dq.status == "INFO"]}.get(show, dq)
    st.dataframe(dq_table(df), hide_index=True, width="stretch",
                 column_config={"What it checks": st.column_config.TextColumn(width="large")})
    show_query(q_dq)
    st.caption("Missing files, schema mismatches, renamed columns, quarantined rows and pipeline failures are "
               "in the Pipeline report tab.")
