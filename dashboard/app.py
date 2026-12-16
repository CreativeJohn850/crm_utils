"""
Creative Floors - growth dashboard.

Reads directly from the PostgreSQL database (read-only connection).
Privacy: no client names are ever queried - clients appear only as CLIENT_xxxxx codes
(client_alias table). Geography is shown at city level only.
"""
import os
from datetime import date, timedelta

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine

st.set_page_config(page_title="Creative Floors Growth", page_icon="📈", layout="wide")

# ------------------------------------------------------------------ palette (dataviz reference)
LIGHT = dict(surface="#ffffff", ink="#191919", ink2="#666666", grid="#e7e7e7", axis="#c2c2c2",
             s=["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"],
             pos="#257de0", neg="#ec4647", ramp=["#84b9f3", "#519ced", "#257de0", "#1b64be", "#0f4a96"])
DARK = dict(surface="#191919", ink="#efefef", ink2="#9c9c9c", grid="#303030", axis="#474747",
            s=["#338ced", "#e76624", "#00a888", "#d28e05", "#e24d8b", "#0aac23", "#9887ef", "#eb6263"],
            pos="#338ced", neg="#eb6263", ramp=["#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac"])


def palette():
    try:
        return DARK if st.context.theme.type == "dark" else LIGHT
    except Exception:
        return LIGHT


P = palette()
FONT = 'system-ui, -apple-system, "Segoe UI", sans-serif'
SIZE_BANDS = [0, 1000, 2500, 5000, 10000, float("inf")]
SIZE_LABELS = ["< $1k", "$1k–2.5k", "$2.5k–5k", "$5k–10k", "$10k+"]
FREQ = {"Week": "W", "Month": "M", "Quarter": "Q", "Year": "Y"}   # "W" = weeks Monday-Sunday


MONEY_AXIS = "$~s"  # compact axis ticks: $250k, $1.2M (hover shows the exact value)


def style(fig, height=400, hovermode="x unified", vfmt=None, vsuffix=None,
          vtitle=None, ctitle=None, horizontal=False):
    """
    Common chart look. 'value' axis = the measured quantity (y, or x when horizontal);
    'category' axis = periods / labels. automargin reserves room for tick labels and titles,
    so axis values are never clipped.
    """
    fig.update_layout(
        height=height, margin=dict(l=12, r=24, t=56, b=12, autoexpand=True),
        paper_bgcolor=P["surface"], plot_bgcolor=P["surface"],
        font=dict(family=FONT, color=P["ink2"], size=13),
        hovermode=hovermode, bargap=0.25, barcornerradius=4,
        legend=dict(orientation="h", yanchor="bottom", y=1.04, x=0, title=None),
        hoverlabel=dict(font_family=FONT),
    )
    value_axis = dict(showgrid=True, gridcolor=P["grid"], zeroline=True, zerolinecolor=P["axis"],
                      tickformat=vfmt, ticksuffix=vsuffix, rangemode="tozero", automargin=True,
                      tickfont=dict(size=12, color=P["ink2"]),
                      title=dict(text=vtitle, standoff=12, font=dict(size=13, color=P["ink2"])))
    cat_axis = dict(showgrid=False, linecolor=P["axis"], ticks="outside", ticklen=4, tickcolor=P["axis"],
                    automargin=True, tickfont=dict(size=12, color=P["ink2"]),
                    title=dict(text=ctitle, standoff=12, font=dict(size=13, color=P["ink2"])))
    if horizontal:
        fig.update_xaxes(**value_axis)
        fig.update_yaxes(**cat_axis)
    else:
        # periods: 45° labels, at most ~14 shown (every period is still in the hover)
        fig.update_xaxes(**cat_axis, tickangle=-45, nticks=14)
        fig.update_yaxes(**value_axis)
    return fig


def show(fig, data=None):
    st.plotly_chart(fig, use_container_width=True, theme=None, config={"displaylogo": False})
    if data is not None:
        with st.expander("Show data"):
            st.dataframe(data, hide_index=True, use_container_width=True)


def money(v):
    return f"${v:,.0f}"


def plabel(ts, gran):
    if gran == "Week":
        return ts.strftime("%d %b %Y")   # Monday the week starts on
    if gran == "Month":
        return ts.strftime("%b %Y")
    if gran == "Quarter":
        return f"{ts.year} Q{(ts.month - 1) // 3 + 1}"
    return str(ts.year)


# ------------------------------------------------------------------ data
@st.cache_resource
def engine():
    url = (f"postgresql://{os.environ['DB_USER']}:{os.environ['DB_PASSWORD']}"
           f"@{os.environ.get('DB_HOST', 'db')}:{os.environ.get('DB_PORT', '5432')}/{os.environ['DB_NAME']}")
    # read-only session: the dashboard can never modify data
    return create_engine(url, connect_args={"options": "-c default_transaction_read_only=on"})


DOC_SQL = """
SELECT d.{num} AS number, d.date_issued, d.total::float AS total, {paid}
       a.client_code, c.city, c.state_province AS state
FROM {table} d
LEFT JOIN client_alias a ON a.full_name = d.full_name
LEFT JOIN clients c      ON c.full_name = d.full_name
WHERE d.date_issued IS NOT NULL {where}
"""


@st.cache_data(ttl=300, show_spinner="Loading data…")
def load():
    eng = engine()
    inv = pd.read_sql(DOC_SQL.format(num="invoice_number", table="invoices",
                                     paid="COALESCE(d.payment_received_less_refunds, 0)::float AS paid,", where=""),
                      eng, parse_dates=["date_issued"])
    est = pd.read_sql(DOC_SQL.format(num="estimate_number", table="estimates", paid="",
                                     where="AND d.superseded_by IS NULL"),  # current versions only
                      eng, parse_dates=["date_issued"])
    for df in (inv, est):
        df["city"] = df["city"].fillna("").str.strip().str.title().replace("", "Unknown")
        df["total"] = df["total"].fillna(0)
        df["size"] = pd.cut(df["total"], SIZE_BANDS, labels=SIZE_LABELS, right=False)
        df["client_code"] = df["client_code"].fillna("UNMATCHED")
    return inv, est


try:
    inv_all, est_all = load()
except Exception as e:  # noqa: BLE001
    st.error(f"Cannot read the database: {type(e).__name__}. Is the db container running?")
    st.stop()

if inv_all.empty:
    st.warning("No invoices in the database yet. Run scripts/load_history.py first.")
    st.stop()

# ------------------------------------------------------------------ header + filters (one row)
st.title("Creative Floors — growth")
data_end = max(inv_all["date_issued"].max(), est_all["date_issued"].max()).normalize()
first = min(inv_all["date_issued"].min(), est_all["date_issued"].min())
months = list(pd.date_range(first.to_period("M").start_time, data_end.to_period("M").start_time, freq="MS"))
default_start = pd.Timestamp(year=data_end.year - 3, month=1, day=1)
default_start = max(default_start, months[0])

f1, f2, f3, f4 = st.columns([3, 1.8, 2, 2])
with f1:
    m0, m1 = st.select_slider("Period", options=months, value=(default_start, months[-1]),
                              format_func=lambda d: d.strftime("%b %Y"))
with f2:
    gran = st.radio("Group by", list(FREQ), index=2, horizontal=True)
with f3:
    city_rank = inv_all.groupby("city")["total"].sum().sort_values(ascending=False).index.tolist()
    cities = st.multiselect("City", city_rank, placeholder="All cities")
with f4:
    sizes = st.multiselect("Job size", SIZE_LABELS, placeholder="All job sizes")

w_start = m0
w_end = (m1 + pd.offsets.MonthEnd(0)).normalize()


def dims(df):
    if cities:
        df = df[df["city"].isin(cities)]
    if sizes:
        df = df[df["size"].isin(sizes)]
    return df


inv, est = dims(inv_all), dims(est_all)


def window(df, start=w_start, end=w_end):
    return df[(df["date_issued"] >= start) & (df["date_issued"] <= end)]


inv_w, est_w = window(inv), window(est)
ly_start, ly_end = w_start - pd.DateOffset(years=1), w_end - pd.DateOffset(years=1)
inv_ly, est_ly = window(inv, ly_start, ly_end), window(est, ly_start, ly_end)

st.caption(f"{w_start:%b %Y} – {w_end:%b %Y} · data up to {data_end:%d %b %Y} · "
           f"deltas compare with the same months one year earlier · clients shown only as anonymous codes")

# ------------------------------------------------------------------ derived facts
first_invoice = inv.groupby("client_code")["date_issued"].min()
first_estimate = est.groupby("client_code")["date_issued"].min()


def new_customers(start, end):
    return int(((first_invoice >= start) & (first_invoice <= end)).sum())


def win_rate(start, end):
    """Of clients whose FIRST estimate falls in [start, end], share that ever got an invoice."""
    cohort = first_estimate[(first_estimate >= start) & (first_estimate <= end)].index
    if len(cohort) == 0:
        return None
    won = inv[inv["client_code"].isin(cohort)]["client_code"].nunique()
    return won / len(cohort)


def delta(cur, prev, pct=True):
    if prev in (None, 0) or cur is None:
        return None
    return f"{(cur - prev) / prev:+.0%}" if pct else f"{(cur - prev) * 100:+.1f} pts"


rev, rev_ly = inv_w["total"].sum(), inv_ly["total"].sum()
n_inv, n_inv_ly = len(inv_w), len(inv_ly)
avg, avg_ly = (rev / n_inv if n_inv else 0), (rev_ly / n_inv_ly if n_inv_ly else 0)
new_c, new_c_ly = new_customers(w_start, w_end), new_customers(ly_start, ly_end)
wr, wr_ly = win_rate(w_start, w_end), win_rate(ly_start, ly_end)

if w_start.year < 2022:
    st.info("Before 2022 many jobs were apparently invoiced outside Joist (e.g. only 46 invoices in 2021 vs "
            "~1,700 estimates). Revenue, win rate and payment figures before 2022 are incomplete.", icon="ℹ️")


freq = FREQ[gran]
month_index = pd.date_range(inv["date_issued"].min().to_period("M").start_time,
                            data_end.to_period("M").start_time, freq="MS")
monthly = (inv.groupby(inv["date_issued"].dt.to_period("M").dt.start_time)["total"].sum()
           .reindex(month_index, fill_value=0).rename("rev").to_frame())
# last year's value for the SAME month -> partial periods are compared like-for-like
monthly["rev_ly"] = monthly["rev"].shift(12)
if gran == "Week":
    # weekly revenue; last year = the same week number 52 weeks earlier
    week_index = pd.period_range(inv["date_issued"].min(), data_end, freq="W").start_time
    per = (inv.groupby(inv["date_issued"].dt.to_period("W").dt.start_time)["total"].sum()
           .reindex(week_index, fill_value=0).rename("rev").to_frame())
    per["rev_ly"] = per["rev"].shift(52)
else:
    monthly["period"] = monthly.index.to_period(freq).start_time
    per = monthly.groupby("period")[["rev", "rev_ly"]].sum(min_count=1)
per["yoy"] = (per["rev"] - per["rev_ly"]) / per["rev_ly"].where(per["rev_ly"] > 0)
per = per[(per.index >= w_start.to_period(freq).start_time) & (per.index <= w_end)]
per["label"] = [plabel(t, gran) for t in per.index]



def by_period(df, col="number", how="count"):
    s = df.groupby(df["date_issued"].dt.to_period(freq).dt.start_time)[col].agg(how)
    return s

# ------------------------------------------------------------------ tabs
tab_kpi, tab_fin = st.tabs(["KPIs", "Financials"])

with tab_kpi:
    k = st.columns(6)
    k[0].metric("Revenue (invoiced)", money(rev), delta(rev, rev_ly))
    k[1].metric("Invoices", f"{n_inv:,}", delta(n_inv, n_inv_ly))
    k[2].metric("Average invoice", money(avg), delta(avg, avg_ly))
    k[3].metric("New customers", f"{new_c:,}", delta(new_c, new_c_ly), help="Clients whose first-ever invoice is in the period")
    k[4].metric("Estimates sent", f"{len(est_w):,}", delta(len(est_w), len(est_ly)))
    k[5].metric("Win rate", "–" if wr is None else f"{wr:.0%}", delta(wr, wr_ly, pct=False),
                help="Of clients whose first estimate is in the period, the share that was ever invoiced. "
                     "Recent months look low because those jobs may not be invoiced yet.")

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Estimates vs invoices")
        e_cnt, i_cnt = by_period(est_w), by_period(inv_w)
        idx = e_cnt.index.union(i_cnt.index)
        funnel = pd.DataFrame({"Estimates": e_cnt.reindex(idx, fill_value=0),
                               "Invoices": i_cnt.reindex(idx, fill_value=0)}, index=idx)
        funnel["label"] = [plabel(t, gran) for t in funnel.index]
        fig = go.Figure()
        for i, col in enumerate(["Estimates", "Invoices"]):
            fig.add_trace(go.Scatter(x=funnel["label"], y=funnel[col], name=col, mode="lines+markers",
                                     line=dict(color=P["s"][i], width=2), marker=dict(size=8)))
        show(style(fig, vtitle="Number of documents", ctitle=gran), funnel[["label", "Estimates", "Invoices"]].rename(columns={"label": gran}))
    with c2:
        st.subheader("Win rate by first-estimate cohort")
        st.caption("Share of new leads (first estimate in that period) that became paying customers.")
        periods = pd.period_range(w_start, w_end, freq=freq)
        wr_rows = [(plabel(p.start_time, gran), win_rate(p.start_time, p.end_time.normalize())) for p in periods]
        wr_df = pd.DataFrame(wr_rows, columns=[gran, "Win rate"]).dropna()
        fig = go.Figure(go.Scatter(x=wr_df[gran], y=wr_df["Win rate"] * 100, mode="lines+markers",
                                   line=dict(color=P["s"][0], width=2), marker=dict(size=8),
                                   hovertemplate="%{x}<br>%{y:.0f}%<extra>Win rate</extra>"))
        show(style(fig, vsuffix="%", vtitle="Leads that became customers", ctitle=f"{gran} of first estimate"), wr_df.assign(**{"Win rate": (wr_df["Win rate"] * 100).round(1)}))

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Top customers (anonymous)")
        top = (inv_w.groupby("client_code").agg(Revenue=("total", "sum"), Invoices=("number", "count"),
                                                City=("city", "first"))
               .sort_values("Revenue", ascending=False))
        share10 = top["Revenue"].head(10).sum() / rev if rev else 0
        a, b = st.columns(2)
        a.metric("Active customers", f"{len(top):,}")
        b.metric("Top 10 share of revenue", f"{share10:.0%}",
                 help="High concentration means growth depends on a few large clients.")
        t10 = top.head(10).reset_index().rename(columns={"client_code": "Client"})
        t10["First invoice"] = t10["Client"].map(first_invoice).dt.date
        st.dataframe(t10, hide_index=True, use_container_width=True,
                     column_config={"Revenue": st.column_config.NumberColumn(format="$%.0f")})
    with c2:
        st.subheader("Open pipeline (hot leads)")
        st.caption(f"Estimates issued in the 90 days before {w_end:%d %b %Y} whose client has no invoice since.")
        recent = est[(est["date_issued"] > w_end - timedelta(days=90)) & (est["date_issued"] <= w_end)]
        inv_to_end = inv[inv["date_issued"] <= w_end]
        last_inv = inv_to_end.groupby("client_code")["date_issued"].max()
        open_est = recent[recent["date_issued"] > recent["client_code"].map(last_inv).fillna(pd.Timestamp.min)]
        open_est = open_est[open_est["client_code"] != "UNMATCHED"]
        per_lead = open_est.groupby("client_code")["total"].max()  # revisions: count each lead once
        a, b = st.columns(2)
        a.metric("Open leads", f"{len(per_lead):,}")
        b.metric("Pipeline value", money(per_lead.sum()), help="Largest estimate per lead, so revisions are not double counted")

with tab_fin:
    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Revenue per " + gran.lower())
        fig = go.Figure(go.Bar(x=per["label"], y=per["rev"], marker_color=P["s"][0],
                               hovertemplate="%{x}<br>%{y:$,.0f}<extra></extra>", name="Revenue"))
        show(style(fig, vfmt=MONEY_AXIS, hovermode="closest", vtitle="Revenue", ctitle=gran),
             per[["label", "rev"]].rename(columns={"label": gran, "rev": "Revenue"}))
    with c2:
        st.subheader("Growth vs same period last year")
        yoy = per.dropna(subset=["yoy"])
        fig = go.Figure(go.Bar(x=yoy["label"], y=yoy["yoy"] * 100,
                               marker_color=[P["pos"] if v >= 0 else P["neg"] for v in yoy["yoy"]],
                               hovertemplate="%{x}<br>%{y:+.0f}%<extra></extra>", name="YoY"))
        show(style(fig, vsuffix="%", hovermode="closest", vtitle="Growth vs last year", ctitle=gran),
             yoy.assign(**{"YoY %": (yoy["yoy"] * 100).round(1)})[["label", "rev", "rev_ly", "YoY %"]]
             .rename(columns={"label": gran, "rev": "Revenue", "rev_ly": "Same period last year"}))

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Trend: rolling 12-month revenue")
        st.caption("Smooths out seasonality — a rising line means the business is growing.")
        roll = monthly["rev"].rolling(12, min_periods=12).sum().dropna()
        roll = roll[(roll.index >= w_start) & (roll.index <= w_end)]
        fig = go.Figure(go.Scatter(x=roll.index, y=roll.values, mode="lines", line=dict(color=P["s"][0], width=2),
                                   hovertemplate="%{x|%b %Y}<br>%{y:$,.0f}<extra>Last 12 months</extra>"))
        show(style(fig, vfmt=MONEY_AXIS, vtitle="Revenue, last 12 months", ctitle="Month"),
             pd.DataFrame({"Month": roll.index.strftime("%Y-%m"), "Rolling 12m revenue": roll.values}))
    with c2:
        st.subheader("Seasonality: monthly revenue by year")
        all_years = sorted(monthly.index.year.unique())[-8:]          # fixed color per year (max 8 slots)
        year_color = {y: P["s"][i] for i, y in enumerate(reversed(all_years))}  # newest year = slot 1
        shown = [y for y in all_years if w_start.year <= y <= w_end.year]
        fig = go.Figure()
        for y in shown:
            d = monthly[monthly.index.year == y]
            fig.add_trace(go.Scatter(x=d.index.strftime("%b"), y=d["rev"], name=str(y), mode="lines+markers",
                                     line=dict(color=year_color[y], width=2), marker=dict(size=8),
                                     hovertemplate=f"{y}: " + "%{y:$,.0f}<extra></extra>"))
        seas = monthly[monthly.index.year.isin(shown)].assign(Year=lambda d: d.index.year, Month=lambda d: d.index.month)
        show(style(fig, vfmt=MONEY_AXIS, vtitle="Revenue", ctitle="Month"),
             seas.pivot_table(index="Month", columns="Year", values="rev", aggfunc="sum").reset_index())

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Revenue: new vs returning customers")
        st.caption("New = the client's first-ever invoice is in that period.")
        iw = inv_w.assign(period=inv_w["date_issued"].dt.to_period(freq).dt.start_time)
        iw["kind"] = ["New" if iw_d.to_period(freq) == first_invoice.get(c, iw_d).to_period(freq) else "Returning"
                      for c, iw_d in zip(iw["client_code"], iw["date_issued"])]
        nr = iw.pivot_table(index="period", columns="kind", values="total", aggfunc="sum", fill_value=0)
        nr = nr.reindex(columns=["New", "Returning"], fill_value=0)
        nr["label"] = [plabel(t, gran) for t in nr.index]
        fig = go.Figure()
        for i, col in enumerate(["New", "Returning"]):
            fig.add_trace(go.Bar(x=nr["label"], y=nr[col], name=col, marker=dict(color=P["s"][i],
                                 line=dict(color=P["surface"], width=1)),
                                 hovertemplate=col + ": %{y:$,.0f}<extra></extra>"))
        fig.update_layout(barmode="stack")
        show(style(fig, vfmt=MONEY_AXIS, vtitle="Revenue", ctitle=gran), nr[["label", "New", "Returning"]].rename(columns={"label": gran}))
    with c2:
        st.subheader("Revenue by city")
        cr = inv_w.groupby("city")["total"].sum().sort_values(ascending=False)
        top_c = cr.head(10)
        if len(cr) > 10:
            top_c = pd.concat([top_c, pd.Series({"Other": cr.iloc[10:].sum()})])
        top_c = top_c[::-1]
        fig = go.Figure(go.Bar(x=top_c.values, y=top_c.index, orientation="h", marker_color=P["s"][0],
                               hovertemplate="%{y}<br>%{x:$,.0f}<extra></extra>"))
        show(style(fig, height=460, hovermode="closest", horizontal=True, vfmt=MONEY_AXIS, vtitle="Revenue"),
             cr.reset_index().rename(columns={"city": "City", "total": "Revenue"}))

    c1, c2 = st.columns(2)
    with c1:
        st.subheader("Job size mix")
        st.caption("Number of invoices by invoice value — is the company moving to bigger jobs?")
        mix = inv_w.groupby("size", observed=False).agg(Invoices=("number", "count"), Revenue=("total", "sum"))
        fig = go.Figure(go.Bar(x=mix.index.astype(str), y=mix["Invoices"], marker_color=P["ramp"],
                               customdata=mix["Revenue"],
                               hovertemplate="%{x}<br>%{y} invoices<br>%{customdata:$,.0f}<extra></extra>"))
        show(style(fig, height=460, hovermode="closest", vtitle="Number of invoices", ctitle="Invoice value"),
             mix.reset_index().rename(columns={"size": "Job size"}))
    with c2:
        st.subheader("Invoiced vs payments recorded")
        st.caption("Payments are recorded reliably in Joist from 2022.")
        pay = inv_w.groupby(inv_w["date_issued"].dt.to_period(freq).dt.start_time)[["total", "paid"]].sum()
        pay["label"] = [plabel(t, gran) for t in pay.index]
        fig = go.Figure()
        for i, (col, name) in enumerate([("total", "Invoiced"), ("paid", "Paid")]):
            fig.add_trace(go.Bar(x=pay["label"], y=pay[col], name=name, marker_color=P["s"][i],
                                 hovertemplate=name + ": %{y:$,.0f}<extra></extra>"))
        fig.update_layout(barmode="group", bargroupgap=0.08)
        show(style(fig, vfmt=MONEY_AXIS, vtitle="Amount", ctitle=gran), pay[["label", "total", "paid"]]
             .rename(columns={"label": gran, "total": "Invoiced", "paid": "Paid"}))
