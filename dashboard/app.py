"""
Fraud Detection Live Dashboard
Reads Parquet files from output/fraud_alerts/ and displays live KPIs + charts.
Auto-refreshes every 5 seconds.
"""

import glob
import os
import time
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

# ── Configuration ────────────────────────────────────────────────────────────
BASE_DIR = Path(__file__).parent.parent  # fraud-detection/
ALERT_DIR = BASE_DIR / "output" / "fraud_alerts"
REFRESH_INTERVAL_S = 5

RULE_FOLDERS = {
    "r1_high_value": "HIGH_AMOUNT",
    "r2_high_frequency": "HIGH_FREQUENCY",
    "r3_multi_location": "MULTIPLE_LOCATIONS",
}

RULE_LABELS = {
    "r1_high_value": "High Value",
    "r2_high_frequency": "High Frequency",
    "r3_multi_location": "Multi-Location",
}

FRAUD_TYPE_COLORS = {
    "HIGH_AMOUNT": "#ef4444",
    "HIGH_FREQUENCY": "#f97316",
    "MULTIPLE_LOCATIONS": "#8b5cf6",
}

# ── Data Loading ─────────────────────────────────────────────────────────────

def load_alerts() -> pd.DataFrame:
    """Read all parquet files across the three rule folders and normalize."""
    frames = []

    for folder, fraud_type in RULE_FOLDERS.items():
        pattern = str(ALERT_DIR / folder / "*.parquet")
        files = glob.glob(pattern)
        if not files:
            continue

        dfs = []
        for f in files:
            try:
                dfs.append(pd.read_parquet(f))
            except Exception:
                pass

        if not dfs:
            continue

        df = pd.concat(dfs, ignore_index=True)
        df["rule_folder"] = folder
        df["rule_label"] = RULE_LABELS[folder]

        # Normalise: keep only the columns we need
        df["amount"] = df["amount"] if "amount" in df.columns else float("nan")
        if "amount" not in df.columns:
            df["amount"] = float("nan")

        keep = ["user_id", "fraud_type", "detected_at", "amount", "rule_folder", "rule_label"]
        # add transaction_id if present
        if "transaction_id" in df.columns:
            keep.append("transaction_id")

        frames.append(df[keep])

    if not frames:
        return pd.DataFrame(
            columns=["user_id", "fraud_type", "detected_at", "amount", "rule_folder", "rule_label"]
        )

    all_df = pd.concat(frames, ignore_index=True)
    all_df["detected_at"] = pd.to_datetime(all_df["detected_at"], errors="coerce")
    all_df = all_df.dropna(subset=["detected_at"])
    all_df = all_df.sort_values("detected_at", ascending=False).reset_index(drop=True)
    return all_df


# ── Page Setup ───────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Fraud Detection Dashboard",
    page_icon="🚨",
    layout="wide",
)

st.title("🚨 Fraud Detection — Live Dashboard")
st.caption(f"Auto-refreshes every {REFRESH_INTERVAL_S}s · Data from `{ALERT_DIR}`")

# ── Load Data ────────────────────────────────────────────────────────────────
df = load_alerts()

if df.empty:
    st.warning("No fraud alerts found yet. Make sure the Spark streaming job is running.")
    time.sleep(REFRESH_INTERVAL_S)
    st.rerun()

# ── KPI Cards ────────────────────────────────────────────────────────────────
total_alerts = len(df)
most_targeted = df["user_id"].value_counts().idxmax()
most_targeted_count = df["user_id"].value_counts().max()
most_common_type = df["fraud_type"].value_counts().idxmax()
most_common_type_count = df["fraud_type"].value_counts().max()

kpi1, kpi2, kpi3 = st.columns(3)

with kpi1:
    st.metric(
        label="Total Fraud Alerts",
        value=f"{total_alerts:,}",
    )

with kpi2:
    st.metric(
        label="Most Targeted User",
        value=most_targeted,
        delta=f"{most_targeted_count:,} alerts",
        delta_color="inverse",
    )

with kpi3:
    type_display = most_common_type.replace("_", " ").title()
    st.metric(
        label="Most Common Fraud Type",
        value=type_display,
        delta=f"{most_common_type_count:,} occurrences",
        delta_color="inverse",
    )

st.divider()

# ── Charts ───────────────────────────────────────────────────────────────────
col_bar, col_line = st.columns(2)

# Bar chart — alerts by rule type
with col_bar:
    st.subheader("Alerts by Rule Type")
    rule_counts = (
        df.groupby(["rule_label", "fraud_type"])
        .size()
        .reset_index(name="count")
    )
    fig_bar = px.bar(
        rule_counts,
        x="rule_label",
        y="count",
        color="fraud_type",
        color_discrete_map=FRAUD_TYPE_COLORS,
        labels={"rule_label": "Rule", "count": "Alert Count", "fraud_type": "Fraud Type"},
        text_auto=True,
    )
    fig_bar.update_layout(
        margin=dict(t=20, b=20),
        showlegend=True,
        legend_title_text="",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    st.plotly_chart(fig_bar, use_container_width=True)

# Line chart — alerts over time (by minute)
with col_line:
    st.subheader("Alerts Over Time (per minute)")
    df["minute"] = df["detected_at"].dt.floor("min")
    time_series = (
        df.groupby(["minute", "fraud_type"])
        .size()
        .reset_index(name="count")
        .sort_values("minute")
    )
    fig_line = px.line(
        time_series,
        x="minute",
        y="count",
        color="fraud_type",
        color_discrete_map=FRAUD_TYPE_COLORS,
        labels={"minute": "Time", "count": "Alert Count", "fraud_type": "Fraud Type"},
        markers=True,
    )
    fig_line.update_layout(
        margin=dict(t=20, b=20),
        showlegend=True,
        legend_title_text="",
        plot_bgcolor="rgba(0,0,0,0)",
    )
    st.plotly_chart(fig_line, use_container_width=True)

# Table — last 20 alerts
st.subheader("Last 20 Fraud Alerts")
last20 = df.sort_values("detected_at", ascending=False).head(20)[["user_id", "amount", "fraud_type", "detected_at"]].copy()
last20.columns = ["User ID", "Amount (€)", "Fraud Type", "Detected At"]
last20["Detected At"] = last20["Detected At"].dt.strftime("%Y-%m-%d %H:%M:%S")
last20["Amount (€)"] = last20["Amount (€)"].apply(
    lambda x: f"{x:,.2f}" if pd.notna(x) else "—"
)
st.dataframe(last20, use_container_width=True, hide_index=True)

# ── Footer + Auto-refresh ─────────────────────────────────────────────────────
st.caption(f"Last loaded: {pd.Timestamp.now().strftime('%H:%M:%S')} · Next refresh in {REFRESH_INTERVAL_S}s")
time.sleep(REFRESH_INTERVAL_S)
st.rerun()
