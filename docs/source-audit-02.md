# Source audit 02

Reviewed official documentation on 2026-11-29. This supplements government-data-registry.md; all entries disabled pending connectivity, privacy and approval. No binary files or API responses tested.

## Registry additions

All rows below have documented CC BY 4.0 except KTMB ridership, whose license requires a separate full-page check. CSV alternatives exist for the listed Parquet files.

| Dataset ID | Publisher | Publication | Evidence | Parquet URL |
|---|---|---|---|---|
| blood_donations | MOH/PDN | daily | https://data.gov.my/data-catalogue/blood_donations | https://storage.data.gov.my/healthcare/blood_donations.parquet |
| blood_donations_state | MOH/PDN | daily candidate | https://data.gov.my/data-catalogue/blood_donations_state | https://storage.data.gov.my/healthcare/blood_donations_state.parquet |
| cpi_headline | DOSM | monthly | https://data.gov.my/data-catalogue/cpi_headline | https://storage.dosm.gov.my/cpi/cpi_2d.parquet |
| cpi_headline_inflation | DOSM | monthly | https://data.gov.my/data-catalogue/cpi_headline_inflation | https://storage.dosm.gov.my/cpi/cpi_2d_inflation.parquet |
| cpi_core | DOSM | monthly | https://data.gov.my/data-catalogue/cpi_core | https://storage.dosm.gov.my/cpi/cpi_2d_core.parquet |
| cpi_state_inflation | DOSM | monthly | https://data.gov.my/data-catalogue/cpi_state_inflation | https://storage.dosm.gov.my/cpi/cpi_2d_state_inflation.parquet |
| exchangerates_daily_0900 | BNM | trading days inferred | https://data.gov.my/data-catalogue/exchangerates_daily_0900 | https://storage.data.gov.my/finsector/exr/daily_0900.parquet |
| exchangerates_daily_1130 | BNM | trading days inferred | https://data.gov.my/data-catalogue/exchangerates_daily_1130 | https://storage.data.gov.my/finsector/exr/daily_1130.parquet |
| exchangerates_daily_1200 | BNM | trading days inferred | https://data.gov.my/data-catalogue/exchangerates_daily_1200 | https://storage.data.gov.my/finsector/exr/daily_1200.parquet |
| ridership_headline | Prasarana/MOT | monthly | https://data.gov.my/data-catalogue/ridership_headline | https://storage.data.gov.my/transportation/ridership_headline.parquet |
| ridership_ktmb_daily | KTMB | daily candidate | https://data.gov.my/data-catalogue/ridership_ktmb_daily | https://storage.data.gov.my/transportation/ktmb/ridership_ktmb_daily.parquet |
| datasets | JDN/Ministry of Digital | daily | https://data.gov.my/data-catalogue/datasets | https://storage.data.gov.my/metrics/dataset_list.parquet |
| usage_metrics | JDN/Ministry of Digital | daily | https://data.gov.my/data-catalogue/usage_metrics | https://storage.data.gov.my/metrics/metrics_agg.parquet |
| usage_metrics_openapi | JDN/Ministry of Digital | daily | https://data.gov.my/data-catalogue/usage_metrics_openapi | https://storage.data.gov.my/metrics/metrics_openapi.parquet |

Catalogue query pattern: https://api.data.gov.my/data-catalogue?id=blood_donations&limit=3 ; other dataset IDs documented on individual pages.

## Logical schemas and semantic tests

Blood donations: date, blood_type (A/B/AB/O/all), donations integer. Source covers approximately 80% of donations, via 22 sites. Never aggregate all with component categories. Verify state dimensions and actual keys separately.

CPI headline and core: date, division string, index float (2010=100). Inflation: date, division, inflation_yoy, inflation_mom floats. Date day 01 encodes month; preserve null rates and leading zero codes. State inflation exact physical schema pending. Version MCOICOP lookup before joins. Do not conflate levels and growth rates.

Exchange rates: 1130 documentation specifies date, rate_type and currency columns, MYR numerator; no middle rate for this session. Preserve session, direction, rate type and currency unit; verify other sessions independently. Unpivot only after schema validation. Do not fabricate non-trading-day observations.

Headline ridership: date and nullable per-service integer trip counts; trips are not unique people. Monthly audited publication despite daily rows. Do not reconstruct Prasarana headline counts from OD data. Null is not zero. Keep service identifiers and original wide snapshot.

GTFS static: https://api.data.gov.my/gtfs-static/<agency> ; documentation https://developer.data.gov.my/realtime-api/gtfs-static ; KTMB daily at 00:01, others as needed; publisher recommends daily refresh around 04:00. GTFS realtime: https://api.data.gov.my/gtfs-realtime/vehicle-position/<agency> ; documentation https://developer.data.gov.my/realtime-api/gtfs-realtime.en ; protobuf, refresh 30 seconds, CC BY 4.0 for both. Validate agency identifiers against docs before requests. Preserve feed timestamps, distinguish missing positions and errors, flag GPS outliers, cap archive extraction. No promise of full nationwide 30-second polling within shared API quotas. Retention and privacy review required.

## Gate

Keep existing MVP unchanged. CPI, FX and transport are expansion candidates, not implementation authorization. Next evidence: physical schemas, source smoke tests, publication calendars, KTMB license, other government sectors, and independent review. Never mark documentation review as live verification.
