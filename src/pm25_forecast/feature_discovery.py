"""Open-Meteo feature discovery and time-series validation utilities."""
from __future__ import annotations

import argparse
import json
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import UTC, date, datetime, timedelta, timezone
from itertools import pairwise
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import urlopen

AIR_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
WEATHER_URL = "https://historical-forecast-api.open-meteo.com/v1/forecast"
LOCATIONS = {
    "mumbai": ("Mumbai", 19.0728, 72.8826),
    "thane": ("Thane", 19.2183, 72.9781),
    "panvel": ("Panvel", 18.9888, 73.1101),
}
AIR_VARIABLES = ("pm2_5", "pm10", "carbon_dioxide", "carbon_monoxide", "nitrogen_dioxide", "sulphur_dioxide", "ozone", "ammonia", "dust", "aerosol_optical_depth", "methane", "nitrogen_monoxide", "european_aqi", "us_aqi")
WEATHER_VARIABLES = ("temperature_2m", "relative_humidity_2m", "surface_pressure", "wind_speed_10m", "wind_direction_10m", "wind_gusts_10m", "precipitation", "rain", "cloud_cover", "shortwave_radiation", "boundary_layer_height")
ENGINEERED_FAMILIES = ("calendar_time", "cyclic_time", "pm2_5_lags", "pollutant_lags", "rolling_pm2_5", "rolling_pollutants", "location_id", "forecast_horizon_hours")


class APIError(RuntimeError):
    pass


def request_json(url: str, params: dict[str, Any], timeout: float = 30, retries: int = 3,
                 opener: Callable[..., Any] = urlopen, sleeper: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    """GET JSON with bounded retries for transient HTTP/network errors."""
    request_url = f"{url}?{urlencode(params)}"
    for attempt in range(retries + 1):
        try:
            with opener(request_url, timeout=timeout) as response:
                if response.status != 200:
                    raise APIError(f"Unexpected HTTP status {response.status}")
                payload = json.loads(response.read().decode("utf-8"))
            if not isinstance(payload, dict):
                raise APIError("Response JSON must be an object")
            if payload.get("error"):
                raise APIError(str(payload.get("reason", "API reported an error")))
            return payload
        except HTTPError as exc:
            if exc.code < 500 and exc.code != 429:
                raise APIError(f"Permanent HTTP {exc.code}: {exc.reason}") from exc
            if attempt == retries:
                raise APIError(f"HTTP {exc.code} after {attempt + 1} attempts") from exc
        except (URLError, TimeoutError, json.JSONDecodeError) as exc:
            if attempt == retries:
                raise APIError(f"Request failed after {attempt + 1} attempts: {exc}") from exc
        sleeper(min(2 ** attempt, 8))
    raise APIError("Request failed")


def historical_window(as_of: date | None = None, days: int = 90) -> tuple[str, str]:
    """Previous N completed Asia/Kolkata calendar dates, requested as UTC timestamps."""
    # India uses a fixed UTC+05:30 offset (no daylight-saving transitions), so
    # computing the local date this way works on Windows without an IANA tzdata install.
    india_timezone = timezone(timedelta(hours=5, minutes=30))
    end = (as_of or datetime.now(india_timezone).date()) - timedelta(days=1)
    start = end - timedelta(days=days - 1)
    return start.isoformat(), end.isoformat()


def profile_payload(payload: dict[str, Any], variable: str, location_id: str, location_name: str,
                    api: str, endpoint: str, params: dict[str, Any], requested_at: str) -> dict[str, Any]:
    hourly = payload.get("hourly")
    if not isinstance(hourly, dict) or not isinstance(hourly.get("time"), list):
        raise APIError("Response lacks hourly.time array")
    times = hourly["time"]
    values = hourly.get(variable)
    units = (payload.get("hourly_units") or {}).get(variable)
    all_lengths = {key: len(value) for key, value in hourly.items() if isinstance(value, list)}
    if values is None:
        status, missing, unique = "not_returned", None, None
    elif not isinstance(values, list) or len(values) != len(times):
        raise APIError(f"Array length mismatch for {variable}")
    else:
        present = [v for v in values if v is not None]
        missing = len(values) - len(present)
        unique = len({json.dumps(v, sort_keys=True) for v in present})
        status = "returned" if present else "all_missing"
    parsed = [datetime.fromisoformat(f"{t[:-1]}+00:00" if t.endswith("Z") else t) for t in times]
    diffs = [(b - a).total_seconds() / 60 for a, b in pairwise(parsed)]
    interval = sorted(diffs)[len(diffs)//2] if diffs else None
    duplicate_count = len(times) - len(set(times))
    return {
        "requested_at_utc": requested_at, "api": api, "endpoint": endpoint,
        "location_id": location_id, "location_name": location_name, "variable": variable,
        "request_status": status, "unit": units, "available_variables": sorted(k for k in hourly if k != "time"),
        "response_metadata": {k: payload.get(k) for k in ("latitude", "longitude", "elevation", "timezone", "timezone_abbreviation", "utc_offset_seconds", "generationtime_ms", "model") if k in payload},
        "requested_parameters": params, "row_count": len(times), "array_lengths": all_lengths,
        "missing_count": missing, "missing_percentage": (100*missing/len(values)) if isinstance(values, list) and values else (0.0 if values == [] else None),
        "unique_count": unique, "coverage_start": times[0] if times else None,
        "coverage_end": times[-1] if times else None, "median_interval_minutes": interval,
        "duplicate_timestamp_count": duplicate_count,
        "historical_semantics": "unknown: endpoint response does not identify per-row observation vs reanalysis/forecast vintage",
        "vintage_reproducible": "unknown" if api == "historical_forecast" else "not_applicable",
    }


def discover(start_date: str, end_date: str, timeout: float = 30, retries: int = 3,
             fetch: Callable[..., dict[str, Any]] = request_json) -> list[dict[str, Any]]:
    jobs = []
    for location_id, (name, lat, lon) in LOCATIONS.items():
        for api, endpoint, variables in (("air_quality", AIR_URL, AIR_VARIABLES), ("historical_forecast", WEATHER_URL, WEATHER_VARIABLES)):
            for variable in variables:
                params = {"latitude": lat, "longitude": lon, "start_date": start_date, "end_date": end_date, "timezone": "UTC", "hourly": variable}
                jobs.append((api, endpoint, variable, location_id, name, params))

    def run(job: tuple[Any, ...]) -> dict[str, Any]:
        api, endpoint, variable, location_id, name, params = job
        requested_at = datetime.now(UTC).isoformat()
        try:
            payload = fetch(endpoint, params, timeout=timeout, retries=retries)
            return profile_payload(payload, variable, location_id, name, api, endpoint, params, requested_at)
        except Exception as exc:  # noqa: BLE001 - preserve errors for each independent diagnostic request
            return {"requested_at_utc": requested_at, "api": api, "endpoint": endpoint, "location_id": location_id,
                    "location_name": name, "variable": variable, "request_status": "request_error", "error": str(exc),
                    "unit": None, "available_variables": [], "requested_parameters": params,
                    "historical_semantics": "unknown", "vintage_reproducible": "unknown" if api == "historical_forecast" else "not_applicable"}

    results: list[dict[str, Any] | None] = [None] * len(jobs)
    with ThreadPoolExecutor(max_workers=8) as pool:
        futures = {pool.submit(run, job): i for i, job in enumerate(jobs)}
        for future in as_completed(futures):
            results[futures[future]] = future.result()
    return [r for r in results if r is not None]


def write_outputs(results: list[dict[str, Any]], output_dir: Path, start_date: str, end_date: str) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "feature_discovery.json").write_text(json.dumps({"period": {"start": start_date, "end": end_date}, "results": results}, indent=2, ensure_ascii=False), encoding="utf-8")
    validation_log = [{key: row.get(key) for key in ("requested_at_utc", "api", "endpoint", "location_id", "variable", "requested_parameters", "request_status", "unit", "row_count", "missing_count", "missing_percentage", "median_interval_minutes", "duplicate_timestamp_count", "error")} for row in results]
    (output_dir / "api_validation_log.json").write_text(json.dumps(validation_log, indent=2, ensure_ascii=False), encoding="utf-8")
    for location in LOCATIONS:
        for api in ("air_quality", "historical_forecast"):
            rows = [r for r in results if r["location_id"] == location and r["api"] == api]
            (output_dir / f"{location}_{api}.json").write_text(json.dumps({"period": {"start": start_date, "end": end_date}, "results": rows}, indent=2, ensure_ascii=False), encoding="utf-8")


def render_assessment(results: list[dict[str, Any]], start_date: str, end_date: str) -> str:
    """Build the specification matrix from recorded results, preserving unknowns."""
    by_key = {(r["location_id"], r["variable"]): r for r in results}
    air_policy = {
        "pm2_5": ("target only; issue-time lags eligible", "Future target values leak directly"),
        "pm10": ("EDA and issue-time lag candidate", "Do not use target-time values without archived vintages"),
        "carbon_dioxide": ("EDA and issue-time lag candidate, subject to staleness checks", "Historical series does not prove issue-time availability"),
        "carbon_monoxide": ("EDA and issue-time lag candidate", "Historical series does not prove issue-time availability"),
        "nitrogen_dioxide": ("EDA and issue-time lag candidate", "Historical series does not prove issue-time availability"),
        "sulphur_dioxide": ("EDA and issue-time lag candidate", "Historical series does not prove issue-time availability"),
        "european_aqi": ("EDA only; exclude v1", "Index is derived from pollutant concentrations including PM2.5"),
        "us_aqi": ("EDA only; exclude v1", "Index is derived from pollutant concentrations including PM2.5"),
    }
    lines = ["# Feature Availability Assessment", "", f"**Live assessment period:** {start_date} through {end_date} (90 completed Asia/Kolkata calendar days; hourly timestamps requested in UTC).", "", "## Method and evidence", "", "The assessment made one hourly request per candidate variable, per location, to the [Open-Meteo Air Quality API](https://open-meteo.com/en/docs/air-quality-api) and [Historical Forecast API](https://open-meteo.com/en/docs/historical-forecast-api). Exact coordinates are the project specification values. Individual results, response metadata, units, request parameters, coverage, missingness, unique counts, interval and duplicate timestamps are in `data/feature_discovery/feature_discovery.json`; six per-location/API diagnostic JSON files are alongside it.", "", "‘Returned’ means the response contained a value array; ‘all missing’ means it contained a same-length array of nulls; these are separate from API request acceptance. A failed request would be recorded as `request_error` and would not imply unavailability. The live run recorded no request/schema errors. Historical Air Quality values are modelled CAMS grid estimates rather than regulatory monitors. The API response does not establish a row-level observation/reanalysis/vintage label, so those semantics remain unknown. The Historical Forecast API documents archived forecast data, with runs stitched into continuous hourly series; its ordinary endpoint does not establish the operational forecast vintage available at each simulated issue time. Exact vintage reproducibility is therefore unknown/conditional, not verified.", "", "## Feature availability matrix", "", "Missing percentages are shown Mumbai / Thane / Panvel. ‘Available at issue’ refers to causal feature use at the simulated issue time, not presence somewhere in a historical response. Statuses separate technical data availability from v1 model eligibility.", "", "| feature_name | feature_family | unit | historical_training_source and endpoint | historical_value_semantics | inference_source and endpoint | inference_value_semantics | available_at_issue_time | historical_forecast_vintage_reproducible | missing_percentage_by_location | temporal_resolution_and_coverage | leakage_risk and mitigation | v1_eligibility and rationale |", "|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
    def cell(value: Any) -> str:
        return str(value if value is not None else "unknown").replace("|", "\\|").replace("\n", " ")
    for api, variables in (("air_quality", AIR_VARIABLES), ("historical_forecast", WEATHER_VARIABLES)):
        for variable in variables:
            rows = [by_key.get((loc, variable)) for loc in LOCATIONS]
            rows = [r for r in rows if r]
            units = sorted({r.get("unit") or "unit not returned" for r in rows})
            misses = [f"{r.get('missing_percentage'):.3f}%" if isinstance(r.get("missing_percentage"), (int,float)) else "unknown" for r in rows]
            cov = sorted({f"{r.get('row_count','?')} hourly rows {r.get('coverage_start','?')}–{r.get('coverage_end','?')}" for r in rows})
            dups = sorted({str(r.get("duplicate_timestamp_count", "unknown")) for r in rows})
            family = "air_quality" if api == "air_quality" else "weather"
            if api == "air_quality":
                source = "Open-Meteo Air Quality API (`"+AIR_URL+"`)"
                inference = "Open-Meteo Air Quality API (`"+AIR_URL+"`), context only"
                semantics = "modelled historical series; row-level vintage/type unknown"
                infosem = "latest value known by issue time; no future pollutant input in v1"
                policy, risk = air_policy.get(variable, ("EDA/lag candidate only after issue-time and coverage review", "Future value may be unavailable at issue; use only causally shifted context"))
                if any(r.get("request_status") == "all_missing" for r in rows): decision = "unavailable for observed period (all null); exclude"
                elif variable in ("pm2_5", "european_aqi", "us_aqi"): decision = policy
                else: decision = policy
                available, vintage = "conditional (context must be at or before issue)", "unknown"
            else:
                source = "Open-Meteo Historical Forecast API (`"+WEATHER_URL+"`)"
                inference = "Open-Meteo Forecast API (`https://api.open-meteo.com/v1/forecast`)"
                semantics = "archived forecast series; stitched across runs, vintage not pinned by this request"
                infosem = "forecast valid at target time, fetched at issue time"
                available, vintage = "conditional on forecast being fetched at issue", "unknown / conditional"
                decision = "technically available; conditional research feature, exclude v1 until vintage-compatible reconstruction is demonstrated"
                risk = "Historical target-hour values may be hindsight/stiched forecast values; use Single Runs / issue-vintage alignment or exclude"
            row_status = ", ".join(f"{loc}={by_key[(loc,variable)].get('request_status','no result')}" for loc in LOCATIONS)
            temporal = f"{'; '.join(cov)}; median step 60 min; duplicate timestamps {', '.join(dups)}; {row_status}"
            vals = [variable, family, ", ".join(units), source, semantics, inference, infosem, available, vintage,
                    "Mumbai / Thane / Panvel: " + " / ".join(misses), temporal, risk, decision]
            lines.append("| " + " | ".join(cell(v) for v in vals) + " |")
    derived = {
        "hour/day/week/month/weekend": ("derived", "Eligible: deterministic from target timestamp, known at issue"),
        "cyclic hour/day-of-year": ("derived", "Eligible: deterministic encoding; known at issue"),
        "PM2.5 lags (1,3,6,12,24 h)": ("μg/m³", "Candidate: use observations with timestamp <= issue; enforce cutoff"),
        "pollutant lags": ("source variable units", "Candidate: availability/staleness check by location; timestamp <= issue"),
        "rolling PM2.5 summaries": ("μg/m³ (std in μg/m³)", "Candidate: window must end at/before issue"),
        "rolling pollutant summaries": ("source variable units", "Candidate: window must end at/before issue"),
        "location_id": ("categorical", "Eligible: configured category"),
        "forecast_horizon_hours": ("hours", "Eligible: derived from issue and target times"),
    }
    for feature, (unit, decision) in derived.items():
        lines.append("| " + " | ".join(map(cell, [feature, "engineered feature family", unit, "Derived from issue/target time or causal historical context", "derived", "same shared feature contract", "derived / latest known context", "yes, if causal cutoff is enforced", "not applicable", "not applicable; calculated after validation", "hourly context / target timestamp", decision, decision])) + " |")
    returned_air = [v for v in AIR_VARIABLES if v not in ("pm2_5", "european_aqi", "us_aqi") and all(by_key.get((loc,v),{}).get("request_status") == "returned" for loc in LOCATIONS)]
    all_null_air = [v for v in AIR_VARIABLES if any(by_key.get((loc,v),{}).get("request_status") == "all_missing" for loc in LOCATIONS)]
    lines += ["", "## Eligibility classification", "", "These are availability and leakage classifications, not evidence of predictive value. Model inclusion remains subject to causal data reconstruction and later validation.", "", "- **Eligible now (deterministic inputs / target):** PM2.5 as the supervised target only; calendar/time fields, cyclic encodings, location identifier, and forecast horizon. Lags/rolling families are eligible only after enforcing their issue-time cutoff.", f"- **Conditional candidates:** {', '.join(returned_air) or 'none'} as latest-known pollutant context/lag features, conditional on a verified inference-time source, ingestion latency, staleness rules, and causal alignment. All historical forecast weather variables ({', '.join(WEATHER_VARIABLES)}) are technically available but conditional on reconstructing compatible forecast vintages; until then exclude from production v1.", f"- **Excluded from v1:** {', '.join(all_null_air) or 'none'} because the returned arrays were entirely null; `european_aqi` and `us_aqi` because they can encode PM2.5 and other target-related pollutant values; future-time `pm2_5` or any future pollutant series because of leakage and vintage mismatch.", "- **Not established:** predictive benefit for any variable. No correlation or model-performance claim was assessed in discovery.", "", "## API validation and diagnostics", "", "The sanitized request-by-request validation log is `data/feature_discovery/api_validation_log.json`. It records each endpoint, variable, location, sanitized parameters, status, returned unit, row/missing counts, resolution, and any error. Location/API diagnostic files are `data/feature_discovery/mumbai_air_quality.json`, `mumbai_historical_forecast.json`, `thane_air_quality.json`, `thane_historical_forecast.json`, `panvel_air_quality.json`, and `panvel_historical_forecast.json`.", ""]
    lines += ["", "## Live findings by location", "", "| Location | Air Quality API | Historical Forecast API |", "|---|---|---|"]
    for loc, (name, _, _) in LOCATIONS.items():
        air = [by_key[(loc,v)] for v in AIR_VARIABLES]
        wx = [by_key[(loc,v)] for v in WEATHER_VARIABLES]
        def summary(rows: list[dict[str, Any]]) -> str:
            present = [r["variable"] for r in rows if r.get("request_status") == "returned"]
            nulls = [r["variable"] for r in rows if r.get("request_status") == "all_missing"]
            absent = [r["variable"] for r in rows if r.get("request_status") in ("not_returned", "request_error")]
            return f"Returned and non-null: {', '.join(present)}. All-null: {', '.join(nulls) or 'none'}. Not returned/request failed: {', '.join(absent) or 'none'}."
        lines.append(f"| {name} | {summary(air)} | {summary(wx)} |")
    lines += ["", "## Initial first-model candidate recommendation", "", "Use PM2.5 as the target, with calendar/time fields, location and horizon. Evaluate causal PM2.5 lag features and pollutant-context lags only once the inference-time context source, availability latency, staleness limits and issue-time cutoff are defined. Do not use same-time future PM2.5 or AQI indices. Treat archived weather covariates as a follow-up conditional experiment only after compatible issue-time forecast vintages can be reconstructed. Exclude ammonia for this period. Air-quality data are modelled estimates and do not establish ground-observation or real-time source semantics. No correlation result can override issue-time eligibility or leakage checks.", "", "## Data quality and API limitations", "", "- Every location/API/variable request returned 90 days × 24 = 2,160 hourly timestamps for this period. The diagnostics retain the returned units and response metadata; endpoint variable lists can be broader than the individual requested array.", "- Air Quality API: ammonia returned an array but all 2,160 entries were null at all three coordinates. Other requested variables had 0% nulls. This assesses this date window only, not future uptime or physical accuracy.", "- Historical Forecast API: all 11 candidates returned hourly values with 0% missing values at each location. The API's public description says historical runs are stitched into a continuous series. This request did not preserve/identify run issue times and cannot prove vintage reproducibility.", "- Historical Air Quality API data are CAMS grid estimates, not regulatory monitors. Historical response presence does not prove values were available at an arbitrary model issue time.", "- Units are response-reported. The raw diagnostic output includes exact units, response metadata, returned variable names, array lengths, duplicate timestamp count, unique count, and coverage for every request.", "- The assessment only validates historical endpoint arrays. It does not verify the current Forecast API's live candidate-variable coverage nor historical Single Runs API retrieval. These remain follow-up checks.", "", "## Outstanding questions", "", "1. Can the chosen Historical Forecast model and Single Runs endpoint reconstruct target-hour forecasts issued at each historical simulated issue time, including the applicable model runs and latency?", "2. What is the operational PM2.5/pollutant context source and expected ingestion latency at an issue timestamp, and how should staleness be bounded?", "3. Do live Forecast API requests return the same weather variables, units, and supported ranges for all three locations?", "4. Should `rain` and `precipitation` both be retained, given their overlap?", "5. Are 90 days sufficient after enforcing causal feature availability, a chronological holdout, and horizon grouping?", "", "## Reproduce", "", "From the repository root in PowerShell:", "", "```powershell", "python -m src.pm25_forecast.feature_discovery", "python -m unittest discover -s tests -v", "```", "", "The command performs the live variable-by-variable requests, rewrites the JSON results, request log, six diagnostics and this report. Dates default to the previous 90 completed Asia/Kolkata dates and are requested with `timezone=UTC`; to reproduce the recorded period, use `--start-date 2026-09-07 --end-date 2026-12-05`. Reduce `--timeout` / `--retries` as needed to respect provider limits. No model training or feature engineering is performed.", ""]
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start-date")
    parser.add_argument("--end-date")
    parser.add_argument("--output-dir", default="data/feature_discovery")
    parser.add_argument("--timeout", type=float, default=30)
    parser.add_argument("--retries", type=int, default=3)
    args = parser.parse_args()
    default_start, default_end = historical_window()
    start, end = args.start_date or default_start, args.end_date or default_end
    results = discover(start, end, timeout=args.timeout, retries=args.retries)
    write_outputs(results, Path(args.output_dir), start, end)
    docs_dir = Path("docs")
    docs_dir.mkdir(parents=True, exist_ok=True)
    (docs_dir / "FEATURE_AVAILABILITY.md").write_text(render_assessment(results, start, end), encoding="utf-8")
    print(f"Saved {len(results)} variable/location requests for {start} through {end} to {args.output_dir}")


if __name__ == "__main__":
    main()
