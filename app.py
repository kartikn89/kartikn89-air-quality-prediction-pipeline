"""Read-only dashboard for the latest 24-hour PM2.5 forecast vintage."""
from __future__ import annotations

import json
import os
from zoneinfo import ZoneInfo

import pandas as pd
import streamlit as st
from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import LogFilter, LogFilterFlowRunId
from prefect.client.schemas.sorting import FlowRunSort
from prefect.settings import PREFECT_API_KEY, PREFECT_API_URL, temporary_settings

from supabase import Client, create_client

LOCAL_TZ = ZoneInfo("Asia/Kolkata")
LOCATIONS = {"mumbai": "Mumbai", "thane": "Thane", "panvel": "Panvel"}


def get_secret(name: str) -> str:
    try:
        value = st.secrets.get(name)
    except (FileNotFoundError, KeyError):
        value = None
    return value or os.getenv(name, "")


@st.cache_resource
def get_supabase() -> Client:
    url = get_secret("SUPABASE_URL")
    key = get_secret("SUPABASE_ANON_KEY")
    if not url or not key:
        raise RuntimeError("Set SUPABASE_URL and SUPABASE_ANON_KEY in Streamlit secrets.")
    return create_client(url, key)


@st.cache_data(ttl=300)
def load_latest_vintage() -> pd.DataFrame:
    client = get_supabase()
    newest = (
        client.schema("pm25")
        .table("pm25_predictions")
        .select("prediction_run_id,issued_at")
        .order("issued_at", desc=True)
        .limit(1)
        .execute()
    )
    if not newest.data:
        return pd.DataFrame()
    run_id = newest.data[0]["prediction_run_id"]
    result = (
        client.schema("pm25")
        .table("pm25_predictions")
        .select(
            "location_id,issued_at,target_timestamp,forecast_horizon_hours,"
            "predicted_pm2_5,model_name,model_version,prediction_status"
        )
        .eq("prediction_run_id", run_id)
        .order("target_timestamp")
        .execute()
    )
    return pd.DataFrame(result.data or [])


@st.cache_data(ttl=60)
def load_prefect_snapshot() -> dict:
    api_url = get_secret("PREFECT_API_URL")
    api_key = get_secret("PREFECT_API_KEY")
    if not api_url or not api_key:
        raise RuntimeError("Set PREFECT_API_URL and PREFECT_API_KEY in Streamlit secrets.")
    with temporary_settings({PREFECT_API_URL: api_url, PREFECT_API_KEY: api_key}):  # noqa: SIM117
        with get_client(sync_client=True) as client:
            flows = client.read_flows(limit=100)
            deployments = client.read_deployments(limit=100)
            runs = client.read_flow_runs(sort=FlowRunSort.START_TIME_DESC, limit=100)
            flow_names = {str(flow.id): flow.name for flow in flows}
            dataops_flow_ids = {
                str(flow.id) for flow in flows if flow.name == "pm25-dataops-preprocessing-eda"
            }
            dataops_runs = [run for run in runs if str(run.flow_id) in dataops_flow_ids]
            started_dataops_runs = [run for run in dataops_runs if run.start_time is not None]
            latest_dataops_run = (
                started_dataops_runs[0]
                if started_dataops_runs
                else (dataops_runs[0] if dataops_runs else None)
            )
            logs = []
            report = None
            if latest_dataops_run:
                log_rows = client.read_logs(
                    log_filter=LogFilter(
                        flow_run_id=LogFilterFlowRunId(any_=[latest_dataops_run.id])
                    ),
                    limit=100,
                )
                logs = [
                    {"timestamp": log.timestamp.isoformat(), "level": log.level, "message": log.message}
                    for log in log_rows
                ]
                for log in log_rows:
                    if log.message.startswith("EDA_REPORT="):
                        report = json.loads(log.message.split("=", 1)[1])
                        break

            deployment_rows = []
            for deployment in deployments:
                deployment_rows.append({
                    "name": deployment.name,
                    "flow_name": flow_names.get(str(deployment.flow_id), "Unknown flow"),
                    "work_pool": deployment.work_pool_name or "—",
                    "schedules": [
                        schedule.schedule.model_dump(mode="json")
                        for schedule in (deployment.schedules or [])
                        if schedule.schedule is not None
                    ],
                })
            return {
                "flows": [{"name": flow.name, "id": str(flow.id)} for flow in flows],
                "deployments": deployment_rows,
                "runs": [{
                    "name": run.name,
                    "flow_name": flow_names.get(str(run.flow_id), "Unknown flow"),
                    "state": run.state_name or "Unknown",
                    "started": run.start_time.isoformat() if run.start_time else "Not started",
                    "id": str(run.id),
                } for run in runs[:20]],
                "dataops_run": {
                    "id": str(latest_dataops_run.id),
                    "state": latest_dataops_run.state_name or "Unknown",
                    "started": latest_dataops_run.start_time.isoformat() if latest_dataops_run.start_time else "Not started",
                } if latest_dataops_run else None,
                "dataops_report": report,
                "logs": logs[-20:],
            }


st.set_page_config(page_title="PM2.5 Next-Day Forecast", page_icon="🌫️", layout="wide")
st.title("PM2.5 forecast · next 24 hours")
st.caption(
    "Hourly forecasts for Mumbai, Thane, and Panvel. Values are model estimates from an "
    "experimental calendar-only model, not regulatory measurements or a validated public forecast."
)

try:
    forecasts = load_latest_vintage()
except Exception as exc:  # noqa: BLE001 - Show remote database failures in the app.
    forecasts = pd.DataFrame()
    st.warning(f"Forecast data is not available from Supabase yet: {exc}")

if forecasts.empty:
    st.info("No forecast runs are available yet.")
else:
    forecasts["issued_local"] = pd.to_datetime(forecasts["issued_at"], utc=True).dt.tz_convert(LOCAL_TZ)
    forecasts["target_local"] = pd.to_datetime(forecasts["target_timestamp"], utc=True).dt.tz_convert(LOCAL_TZ)
    issued_at = forecasts["issued_local"].iloc[0]
    model_version = forecasts["model_version"].iloc[0]
    st.caption(f"Issued {issued_at:%d %b %Y, %H:%M %Z} · model `{model_version}` · latest stored run")

    available = [key for key in LOCATIONS if key in set(forecasts["location_id"])]
    tabs = st.tabs([LOCATIONS[key] for key in available])
    for tab, location_id in zip(tabs, available):
        with tab:
            city = forecasts.loc[forecasts["location_id"] == location_id].sort_values("target_local")
            latest = city.iloc[0]
            first, second, third = st.columns(3)
            first.metric("Next hourly estimate", f"{latest['predicted_pm2_5']:.1f} µg/m³")
            second.metric("Forecast hours", f"{city['target_timestamp'].nunique()} / 24")
            third.metric("Status", "Review required" if (city["prediction_status"] != "valid").any() else "Model output")
            chart = city.set_index("target_local")[["predicted_pm2_5"]].rename(
                columns={"predicted_pm2_5": "PM2.5 (µg/m³)"}
            )
            st.line_chart(chart, y="PM2.5 (µg/m³)", x_label="Target time (India Standard Time)", y_label="µg/m³")
            st.dataframe(
                city[["target_local", "forecast_horizon_hours", "predicted_pm2_5", "prediction_status"]]
                .rename(columns={
                    "target_local": "Target time (IST)",
                    "forecast_horizon_hours": "Horizon (hours)",
                    "predicted_pm2_5": "PM2.5 (µg/m³)",
                    "prediction_status": "Status",
                }),
                use_container_width=True,
                hide_index=True,
            )

st.divider()
st.header("Pipeline activity and EDA")
try:
    prefect_data = load_prefect_snapshot()
except Exception as exc:  # noqa: BLE001 - Show API configuration/availability failures.
    st.warning(f"Prefect Cloud details are unavailable: {exc}")
else:
    latest_dataops = prefect_data["dataops_run"]
    api_metrics = st.columns(4)
    api_metrics[0].metric("Flows from API", len(prefect_data["flows"]))
    api_metrics[1].metric("Deployments from API", len(prefect_data["deployments"]))
    api_metrics[2].metric("Latest DataOps state", latest_dataops["state"] if latest_dataops else "No runs")
    api_metrics[3].metric("DataOps flow-run ID", latest_dataops["id"][:8] if latest_dataops else "—")

    with st.expander("Deployment details from Prefect API", expanded=True):
        st.dataframe(prefect_data["deployments"], use_container_width=True, hide_index=True)
    with st.expander("Recent flow runs from Prefect API"):
        st.dataframe(prefect_data["runs"], use_container_width=True, hide_index=True)

    report = prefect_data["dataops_report"]
    if report:
        st.subheader("Automated preprocessing and EDA")
        eda_metrics = st.columns(4)
        eda_metrics[0].metric("Rows profiled", f"{report['row_count']:,}")
        eda_metrics[1].metric("Locations", report["location_count"])
        eda_metrics[2].metric("Missing values", sum(report["missing_by_column"].values()))
        eda_metrics[3].metric("Model version", report["model_version"])
        left, right = st.columns(2)
        with left:
            st.caption("PM2.5 distribution bins (µg/m³)")
            st.bar_chart(pd.Series(report["pm25_bins"], name="Rows"))
        with right:
            st.caption("Standardized linear-model coefficient magnitudes")
            importance = pd.DataFrame(report["feature_importance"][:10]).set_index("feature")
            st.bar_chart(importance)
        st.caption("Hourly mean PM2.5 by location")
        hourly = pd.DataFrame(report["hourly_profile"])
        if not hourly.empty:
            st.line_chart(hourly.pivot(index="hour", columns="location_id", values="pm2_5"))
        st.caption("PM2.5 summary statistics by location")
        st.dataframe(pd.DataFrame(report["summary_by_location"]).T, use_container_width=True)
        st.caption("Numeric feature correlations")
        st.dataframe(pd.DataFrame(report["numeric_correlations"]), use_container_width=True)
        st.caption("PM2.5 association with encoded location categories")
        st.dataframe(pd.Series(report["pm25_location_correlations"], name="Correlation"), use_container_width=True)
        with st.expander("Preprocessing checks and data types"):
            st.json({"missing_by_column": report["missing_by_column"], "dtypes": report["dtypes"], "imputation_note": report["imputation_note"]})

    with st.expander("Latest DataOps activity logs from Prefect API"):
        if prefect_data["logs"]:
            st.dataframe(prefect_data["logs"], use_container_width=True, hide_index=True)
        else:
            st.info("No logs found for the latest DataOps run yet.")

with st.expander("About this model"):
    st.write(
        "This is an educational demonstration using Open-Meteo CAMS estimates. Its current "
        "held-out evaluation underperformed the persistence baseline. Do not use these values "
        "for health, regulatory, or operational decisions."
    )
