# API contracts

## Forward a live query

Use `GET /data-catalogue` on a deployment running the public profile. It
forwards the request to Malaysia's official Data Catalogue API and returns
the publisher's JSON response. These requests use the live publisher data.

```sh
BASE_URL='https://your-rakyatdata-host.example'
curl -fsS "$BASE_URL/data-catalogue?id=datasets&limit=400"
curl -fsS -G "$BASE_URL/data-catalogue" \
  --data-urlencode 'id=lfs_month' \
  --data-urlencode 'sort=-date' \
  --data-urlencode 'include=date,u_rate' \
  --data-urlencode 'limit=5'
```

The index returned 368 unique dataset IDs when checked on 21 December 2026.
For a listed ID, open its publisher page at
`https://data.gov.my/data-catalogue/{id}` for available fields and downloads.
Some entries, such as PriceCatcher, provide records as files only.
[Official dataset index](https://data.gov.my/data-catalogue/datasets) ·
[PriceCatcher publisher page](https://data.gov.my/data-catalogue/pricecatcher)

Supply one `id`. The relay accepts `filter`, `ifilter`, `contains`,
`icontains`, `range`, `sort`, `date_start`, `date_end`,
`timestamp_start`, `timestamp_end`, `include`, `exclude`, and `limit`.
The relay defaults to 100 records when `limit` is omitted and accepts up
to 1,000 per request.
[Official query syntax](https://developer.data.gov.my/request-query)

The upstream service applies its published limit of four requests per
minute to forwarded traffic. The relay returns the upstream `429` when
quota is exhausted and can return `503` when its local request slots are
busy. Responses are limited to 4 MiB, with a 10-second upstream deadline.
[Official rate limits](https://developer.data.gov.my/rate-limit)

## Read a snapshot

Use the base URL of a RakyatData deployment running the public profile. The
public routes accept anonymous `GET` requests. Run the examples in Bash or
Git Bash. In PowerShell, use `$NAME = 'value'` for variables, call `curl.exe`,
and put each command on one line.

```sh
BASE_URL='https://your-rakyatdata-host.example'
curl -fsS "$BASE_URL/health"
curl -fsS "$BASE_URL/v1/datasets?enabled=true"
```

Add `agency_id=dosm` to the catalogue request to find datasets published
by DOSM. For example, try `/v1/datasets/lfs_month/records?limit=5` on a
deployment with the bulk DOSM catalogue. Copy the dataset `id` from the catalogue. The detail response
includes its `current_version`, publisher, source URL, and license.

```sh
DATASET_ID='cpi_headline'
curl -fsS "$BASE_URL/v1/datasets/$DATASET_ID"
curl -fsS "$BASE_URL/v1/datasets/$DATASET_ID/records?limit=100"
```

Omit `version` to read the current snapshot. Copy `metadata.version_id` into
`version` to require that snapshot. This profile returns `404` for a pin that
no longer matches the current snapshot. Keep the version and the source,
publisher, and license fields with any results you reuse.

```sh
VERSION='paste_metadata.version_id_here'
curl -fsS -G "$BASE_URL/v1/datasets/$DATASET_ID/records" \
  --data-urlencode "version=$VERSION" \
  --data-urlencode 'limit=100'
```

Copy the returned `next_cursor` unchanged into the next request. Stop when
`next_cursor` is `null`. A `409` means the cursor and snapshot no longer
agree. Fetch the dataset detail and restart the scan if you want the new
snapshot.

```sh
CURSOR='paste_next_cursor_here'
curl -fsS -G "$BASE_URL/v1/datasets/$DATASET_ID/records" \
  --data-urlencode "version=$VERSION" \
  --data-urlencode "cursor=$CURSOR" \
  --data-urlencode 'limit=100'
```

## Public routes

| Route | Query parameters | Response |
| --- | --- | --- |
| `GET /health` | None | Process status |
| `GET /v1/datasets` | `agency_id`, `enabled`, `limit`, `cursor` | Catalogue entries and `next_cursor` |
| `GET /v1/datasets/{id}` | None | One catalogue entry and its current version |
| `GET /v1/datasets/{id}/records` | `version`, `limit`, `cursor` | `data`, `metadata`, and `next_cursor` |

`limit` defaults to 100 and accepts 1–1000. Catalogue filters use an exact
agency ID and `enabled=true` or `enabled=false`. Keep the same filters when
following a catalogue cursor. Error bodies include a
machine-readable `code`. The `X-Request-ID` header identifies each request.

| Status | Meaning |
| --- | --- |
| `400` | Invalid identifier, parameter, or cursor |
| `403` | The dataset is disabled |
| `404` | Dataset or version unavailable at that path |
| `409` | Cursor and snapshot disagree |
| `503` | The service could not read or verify the snapshot |

## Dataset coverage

The national blood donations snapshot contains **38,280
rows** from 1 January 2006 through 17 December 2026. Each row is a daily
national count for a blood group or the publisher's all-groups total. The
publisher estimates that its 22 reporting sites capture about 80% of
donations. Use the all-groups series for totals. Adding it to the individual
groups double-counts donations.
[Publisher's catalogue and license](https://data.moh.gov.my/data-catalogue/blood_donations) ·
[Snapshot verification](government-data-registry.md#national-blood-donations)

The DOSM national CPI snapshot (`cpi_headline`) contains **7,882 rows**
from January 1980 through November 2026. Each row has a month-start `date`,
a `division` code (`01` through `13` or `overall`), and an `index` on the
2010 = 100 scale. The `index` is `null` for 1,464 observations that DOSM
publishes without a value.
[OpenDOSM CPI catalogue and license](https://open.dosm.gov.my/data-catalogue/cpi_headline)

The quarterly nominal GDP snapshot (`gdp_qtr_nominal`) contains **136 rows**
from Q1 2015 through Q3 2026. The `date` is the first day of the quarter.
The `value` is in RM millions for `series=abs` and in percent for
`growth_yoy` and `growth_qoq`. Growth values can be negative.
[OpenDOSM GDP catalogue and license](https://open.dosm.gov.my/data-catalogue/gdp_qtr_nominal)

The national population snapshot (`population_malaysia`) contains **17,814
rows** from 1970 through 2026. The `date` identifies the year, and
`population` is in thousands of people. The `sex`, `age`, and `ethnicity`
fields include total categories and historically changing breakdowns. For
the national total, use rows with `sex=both`, `age=overall`, and
`ethnicity=overall` from the returned records.
[OpenDOSM population catalogue and license](https://open.dosm.gov.my/data-catalogue/population_malaysia)

The reviewed public release bundle covers **100 datasets and 391,039
records** across the four individually provisioned datasets and 96
additional DOSM snapshots. The additional datasets cover labour markets,
prices, trade, industry, household statistics, and other topics. Their
catalogue entries include a dataset
`title` and the complete snapshot's `row_count`. Record fields vary by
dataset and retain the publisher's column names. Use the dataset's `source` link for variable
definitions, units, and data caveats. Reload the catalogue after a release
to discover available snapshots. For upstream sources, see the
[source directory](source-registry.md).

## Extended contracts

The [OpenAPI contract](../contracts/openapi.yaml) describes the wider REST
design. The [GraphQL schema](../contracts/schema.graphql) and
[WebSocket contract](../contracts/asyncapi.yaml) are separate proposals.
For the local export flow, see [export revisions](storage-export-revisions.md).
