# Government data registry

The [October source profile](source-profile-2026-10.md) records the original
physical evidence. The national blood donations section below records the
2026-12-18 verification. Weather completeness and source activation remain
pending. All connectors are disabled.

## Documented sources and bounded physical evidence

| Dataset | Evidence | Publication cadence | License |
|---|---|---|---|
| pricecatcher | https://data.gov.my/data-catalogue/pricecatcher | daily; monthly files | CC BY 4.0 |
| lookup_item | https://data.gov.my/data-catalogue/lookup_item | infrequent | CC BY 4.0 |
| lookup_premise | https://data.gov.my/data-catalogue/lookup_premise | infrequent | CC BY 4.0 |
| blood_donations | https://data.moh.gov.my/data-catalogue/blood_donations | daily | CC BY 4.0 |
| weather forecast | https://developer.data.gov.my/realtime-api/weather.en | daily | CC BY 4.0 |
| weather warning | same weather documentation | event driven | CC BY 4.0 |
| earthquake warning | same weather documentation | event driven | CC BY 4.0 |

PriceCatcher publisher: KPDN and DOSM. Weather publisher: MET Malaysia. Attribute publishers, link source and https://creativecommons.org/licenses/by/4.0/ and indicate transformations. Legal/privacy signoff remains pending.

## PriceCatcher source contract

Documented current month URL: https://storage.data.gov.my/pricecatcher/pricecatcher_2026-11.parquet (CSV alternative changes suffix to csv). Monthly partition naming inferred from documented example; historical availability must be probed. No transactional query API. Source page reports data through 2026-11-28 and next release 2026-11-30 12:00 as displayed; timezone not independently confirmed. More than two million observations collected monthly.

Fields (documented types; October physical types confirmed in owner report: date32, int64 codes, double price):
- date: date YYYY-MM-DD.
- premise_code: categorical integer.
- item_code: categorical integer.
- price: float in MYR.

Lookup URLs: https://storage.data.gov.my/pricecatcher/lookup_item.parquet and https://storage.data.gov.my/pricecatcher/lookup_premise.parquet (CSV alternatives available). Item fields: item_code integer, item, unit, item_group, item_category categorical. Premise fields: premise_code integer, premise, address, premise_type, state, district; textual/categorical fields as documented. Both lookups show sentinel -1. Preserve sentinel and missing values; never silently drop unmatched transactions. Keep facts code-only and lookups independently versioned; official guidance recommends left joins by respective code. Pin lookup versions for quality evidence, not fact identity. Enriched queries must pin both lookup versions; frozen API exposes code-only facts and independent lookup reads, no joined endpoint yet. Profile key uniqueness before joining; reject ambiguous lookup publication rather than multiplying rows. Do not assume transaction uniqueness. Retain original source bytes. October matched CSV/Parquet cent multiset supports proposed nearest-cent recovery for this exact release only; new partitions require independent precision evidence and runtime conversion gates. Do not use PriceCatcher as a substitute for CPI. Review premise addresses for privacy before serving.

## Weather source contract

GET https://api.data.gov.my/weather/forecast
GET https://api.data.gov.my/weather/warning
GET https://api.data.gov.my/weather/warning/earthquake

Forecast covers seven days; marine forecasts unavailable according to source documentation. Warning payloads have separate formats. See [profiling evidence](source-profiling-evidence.md) for documented field mappings and cached July 2026 warning response shape. Owner-run November 29 default response evidence confirms warning timestamps offset-free (13 strings), nullable validity/instructions and repeated issued timestamps; pagination/limits remain unverified. Earthquake owner supplementary output reports local-minus-UTC hours {8.0}; official field definitions explicitly specify UTC and UTC+08:00. Proposed mapping validates every pair; parsed pair count not separately emitted. Ordinary warning timezone remains unknown. The official general query guide https://developer.data.gov.my/request-query.en documents limit but not offset/cursor pagination; test bounded limits and completeness before activation. Preserve empty successful warning responses distinctly from failed requests. Never present archived warnings as active; expose retrieval and validity timestamps where supported.

## Rate limits and schedule

https://developer.data.gov.my/rate-limit.en documents 4 requests/minute for each listed API category: catalogue, OpenDOSM, weather, GTFS static and GTFS realtime. Share one limiter per category across workers and weather endpoints; conservative initial budget 3/minute, no bursts, respect 429 and Retry-After. Bulk file limits independently unknown; conservative single concurrent download. Poll current month after expected publication, revisit previous month for corrections subject to measured policy. Lookups use conditional requests when supported. Forecast daily; warning endpoints coalesced every 15 minutes for the proposed managed pilot, subject to measured budget; not a public safety alert SLA. Preserve append-only check history.

## Catalogue discovery and expansion

https://data.gov.my/data-catalogue/datasets documents registry fields id, date_created, title_en, category_en/subcategory_en, title_bm/category_bm/subcategory_bm, source, frequency, geography, demography and dataset_begin/dataset_end. Owner profile confirms date_created date32 and other fields strings, including dataset_begin/dataset_end (four-character values); do not coerce without semantic validation. Registry observation frequency is not publication frequency: for example births is labelled daily yet the preview ends in 2023, and PriceCatcher last_year is 2025 although its dataset page shows November 2026. Do not trust registry coverage as current truth; check dataset-specific evidence.

Expansion candidates include OpenDOSM CPI, GDP, labour and population, BNM, MOF, MOT GTFS, JPS, DOE, SPR and MyGeoportal. Source, schema, cadence, license, privacy and connectivity approvals are required before activation.

## National blood donations

The Ministry of Health Malaysia and National Blood Centre publish daily counts by
blood group for the 22 main collection sites integrated with BBISv2. The publisher
estimates these sites cover about 80% of donations. Retain that caveat alongside
the source link and [CC BY 4.0 license](https://creativecommons.org/licenses/by/4.0/)
when presenting the published counts, and mark any transformations.

The [official Parquet file](https://storage.data.gov.my/healthcare/blood_donations.parquet)
retrieved on 2026-12-18 at 06:06:26 UTC returned HTTP 200 as `application/vnd.apache.parquet`.
The 113,820-byte snapshot had SHA-256
`27fea8d2352a0d52bce82893070b28ad36670e9b33c18c1a84b3e3f409a24e64`.
A full PyArrow 22.0.0 scan verified 38,280 rows from 2006-01-01 through 2026-12-17,
one Zstandard row group, and no nulls or duplicate date and blood group pairs.
The schema is `date` (Date32), `blood_type` (text), and `donations` (signed 64-bit integer).
Keep the published `all` rows alongside the four group series without deriving
or summing totals across them. Live polling and publication require separate
approval. Bulk download limits and conditional request behavior are unverified.

## Required smoke evidence before enablement

Record exact URL, UTC attempt timestamp, status, content type, bytes, SHA-256 for downloaded complete artifact, physical schema, sample count and errors; record conditional request support separately. HEAD or range response does not prove complete artifact integrity. Cap request count and bytes; no repeated retries on access denial. Validate fixtures separately from live sources. Earlier sandbox fetch attempts failed before HTTP; owner subsequently supplied nine successful transfer reports, reviewed in source-profile-2026-10.md. Source hashes are reported by owner; raw bytes not independently inspected. All connectors remain disabled.

Registry fields required for implementation: stable ID, publisher, landing and access URLs, license evidence, attribution, observation grain and cadence, publication cadence, schema fingerprint, partitioning, privacy review, limiter category, evidence date, reviewer and enablement state.
