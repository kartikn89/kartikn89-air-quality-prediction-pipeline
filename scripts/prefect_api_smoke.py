"""Read Prefect Cloud flows, deployments, runs, and logs; report HTTP statuses."""
from __future__ import annotations

import json
import os
import sys

from prefect.client.orchestration import get_client
from prefect.client.schemas.filters import LogFilter, LogFilterFlowRunId
from prefect.client.schemas.sorting import FlowRunSort


def main() -> int:
    if not os.getenv("PREFECT_API_URL") or not os.getenv("PREFECT_API_KEY"):
        print("Set PREFECT_API_URL and PREFECT_API_KEY before running this check.", file=sys.stderr)
        return 2

    responses = []

    def record_response(response) -> None:
        responses.append({
            "method": response.request.method,
            "path": response.request.url.path,
            "status_code": response.status_code,
        })

    httpx_settings = {"event_hooks": {"response": [record_response]}}
    with get_client(sync_client=True, httpx_settings=httpx_settings) as client:
        flows = client.read_flows(limit=20)
        deployments = client.read_deployments(limit=20)
        runs = client.read_flow_runs(sort=FlowRunSort.START_TIME_DESC, limit=20)
        logs = []
        if runs:
            logs = client.read_logs(
                log_filter=LogFilter(flow_run_id=LogFilterFlowRunId(any_=[runs[0].id])),
                limit=20,
            )

    report = {
        "requests": responses,
        "flow_count": len(flows),
        "flows": [{"id": str(flow.id), "name": flow.name} for flow in flows],
        "deployment_count": len(deployments),
        "deployments": [
            {
                "id": str(deployment.id),
                "name": deployment.name,
                "flow_id": str(deployment.flow_id),
                "schedule_count": len(deployment.schedules or []),
            }
            for deployment in deployments
        ],
        "recent_runs": [
            {
                "id": str(run.id),
                "flow_id": str(run.flow_id),
                "state": run.state_name,
                "start_time": run.start_time.isoformat() if run.start_time else None,
            }
            for run in runs[:10]
        ],
        "latest_run_log_count": len(logs),
        "latest_run_logs": [log.message for log in logs[-10:]],
    }
    print(json.dumps(report, indent=2, default=str))
    return 1 if not responses or any(row["status_code"] >= 400 for row in responses) else 0


if __name__ == "__main__":
    raise SystemExit(main())
