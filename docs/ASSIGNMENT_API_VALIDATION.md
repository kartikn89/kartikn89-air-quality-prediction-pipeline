# Assignment 1: Cloud API Validation

The assignment asks for built-in API access to flow/deployment details, at least four displayed application details, API request/response checks with HTTP statuses, and screenshots. The Streamlit dashboard reads Prefect Cloud flows, deployments, flow runs, and activity logs through Prefect's Python API client. It shows flow and deployment counts, deployment schedules, recent flow-run states, EDA metrics, and run logs.

## Run the API smoke check

Set `PREFECT_API_URL` and `PREFECT_API_KEY` in the shell or a trusted local secret manager, then run:

```bash
uv run python scripts/prefect_api_smoke.py
```

The script reports each Prefect API request path and HTTP status, followed by sample flow, deployment, run, and log data. It exits nonzero if a request fails. Do not paste the API key into the command line or include it in screenshots.

## Evidence to collect after cloud deployment

Save screenshots showing:

1. The Streamlit dashboard with at least four Prefect API-derived details and the latest DataOps run.
2. The API smoke-check output showing successful 2xx responses for flow, deployment, run, and log reads.
3. The Prefect deployment schedule showing the DataOps workflow running every two minutes.

Add the screenshots and a short explanation to the group's final assignment document. Successful cloud responses and screenshots are still pending because the Prefect workspace credentials and worker are not configured.

## Assignment alignment still to close

- The checked-in training snapshot comes from Open-Meteo's public Air Quality API. The assignment wording asks for a dataset from a public repository (for example, Kaggle); document the dataset source clearly and confirm with the instructor that the API source is acceptable, or add a repository-hosted dataset reference.
- The final group Word/PDF submission must include project explanation, application screenshots, and each group member's contribution. The group also needs to produce the demonstration video and share it as directed by the course.
- The API smoke check and screenshots must be collected after the Prefect Cloud deployment is live; this repository currently contains the procedure, not successful cloud evidence.
