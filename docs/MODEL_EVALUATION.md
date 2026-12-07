# Experimental PM2.5 Linear Regression Evaluation

This is an educational end-to-end demonstration model, not a validated air-quality forecasting service. It uses Open-Meteo CAMS modelled grid estimates, not regulatory monitor readings.

- Model: `pm25_linear_v002`
- Source snapshot: `data/training/pm25_hourly.csv`
- Train rows: 122,616; test rows: 30,276
- Train issue period: 2026-09-07T00:00:00+00:00 to 2026-11-16T22:00:00+00:00
- Test issue period: 2026-11-17T23:00:00+00:00 to 2026-12-05T22:00:00+00:00
- Purge: 24 hours to prevent forecast target windows crossing into the test period

## Features

`hour, day_of_week, day_of_year, month, is_weekend, hour_sin, hour_cos, day_of_year_sin, day_of_year_cos, forecast_horizon_hours, location_id`. Calendar features describe target time and are deterministic at issue time. Location is one-hot encoded. Forecast horizon (1–24 hours) is included. No future actual pollutant, AQI, or weather value is used as a predictor.

## Overall test metrics

| Metric | Linear regression | Persistence baseline |
|---|---:|---:|
| MAE (μg/m³) | 26.5670 | 19.6079 |
| RMSE (μg/m³) | 33.7714 | 26.2691 |
| R² | -0.9557 | -0.1833 |

## By location

| Location | MAE | RMSE | R² |
|---|---:|---:|---:|
| mumbai | 25.7325 | 31.6888 | -1.2594 |
| panvel | 28.2359 | 37.5922 | -0.6433 |
| thane | 25.7325 | 31.6888 | -1.2594 |

## By forecast horizon

| Horizon (hours) | MAE | RMSE | R² |
|---:|---:|---:|---:|
| 1 | 26.3852 | 33.5170 | -0.9620 |
| 2 | 26.3976 | 33.5402 | -0.9602 |
| 3 | 26.4189 | 33.5681 | -0.9590 |
| 4 | 26.4407 | 33.5961 | -0.9579 |
| 5 | 26.4624 | 33.6232 | -0.9568 |
| 6 | 26.4866 | 33.6497 | -0.9560 |
| 7 | 26.5112 | 33.6768 | -0.9557 |
| 8 | 26.5363 | 33.7054 | -0.9557 |
| 9 | 26.5572 | 33.7322 | -0.9558 |
| 10 | 26.5703 | 33.7545 | -0.9560 |
| 11 | 26.5621 | 33.7575 | -0.9564 |
| 12 | 26.5505 | 33.7571 | -0.9571 |
| 13 | 26.5479 | 33.7663 | -0.9576 |
| 14 | 26.5434 | 33.7688 | -0.9573 |
| 15 | 26.5430 | 33.7801 | -0.9565 |
| 16 | 26.5559 | 33.8038 | -0.9553 |
| 17 | 26.5832 | 33.8352 | -0.9544 |
| 18 | 26.6203 | 33.8688 | -0.9541 |
| 19 | 26.6587 | 33.9020 | -0.9540 |
| 20 | 26.6937 | 33.9340 | -0.9537 |
| 21 | 26.7247 | 33.9651 | -0.9532 |
| 22 | 26.7479 | 33.9937 | -0.9521 |
| 23 | 26.7669 | 34.0210 | -0.9507 |
| 24 | 26.7841 | 34.0478 | -0.9491 |

## Interpretation and limitations

The linear model underperformed the persistence baseline on held-out MAE. The model is intentionally simple and uses only calendar/time, location, and horizon features. Metrics measure fit to held-out historical API estimates; they do not establish real-world monitor accuracy or real-time forecast skill. The persistence baseline assumes the PM2.5 value at each historical issue timestamp is available then; historical source semantics and issue-time freshness remain unverified. The chronological test set is not used for model selection. No tuning or feature search was performed.
