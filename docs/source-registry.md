# Dataset sources

Use the publisher links to access data upstream. See the [API guide](api-contracts.md)
for dataset coverage and request examples. The [project registry](../contracts/dataset-registry.json)
tracks reviewed source entries. The bundled DOSM catalogue selects full snapshots
from the official [data.gov.my dataset index](https://data.gov.my/data-catalogue/datasets).
Each published entry links to its dataset page.

| Provider | Official source | Data | RakyatData status |
| --- | --- | --- | --- |
| DOSM | [OpenDOSM catalogue](https://open.dosm.gov.my/data-catalogue) | [Consumer prices](https://open.dosm.gov.my/data-catalogue/cpi_headline) | Verified snapshot for the public profile |
| DOSM | [OpenDOSM catalogue](https://open.dosm.gov.my/data-catalogue) | [Quarterly nominal GDP](https://open.dosm.gov.my/data-catalogue/gdp_qtr_nominal), [national population](https://open.dosm.gov.my/data-catalogue/population_malaysia) | Verified snapshots for the public profile |
| DOSM | [OpenDOSM catalogue](https://open.dosm.gov.my/data-catalogue) | [Monthly labour force](https://open.dosm.gov.my/data-catalogue/lfs_month) | Research candidate |
| KPDN and DOSM | [PriceCatcher](https://data.gov.my/data-catalogue/pricecatcher) | Retail price observations with [item](https://data.gov.my/data-catalogue/lookup_item) and [premise](https://data.gov.my/data-catalogue/lookup_premise) lookups | Sample files profiled |
| MOH and National Blood Centre | [KKMNOW catalogue](https://data.moh.gov.my/data-catalogue/blood_donations) | National blood donations | Verified snapshot in the first public profile |
| MET Malaysia | [Weather API](https://developer.data.gov.my/realtime-api/weather) | Forecasts, weather warnings, and earthquake warnings | Sample responses profiled |
| Transport operators | [Public transport ridership](https://data.gov.my/data-catalogue/ridership_headline) | Daily ridership totals | Registry candidate |
| Ministry of Transport | [Transit feeds](https://developer.data.gov.my/realtime-api/gtfs-static) | GTFS schedules | Research candidate |
| Bank Negara Malaysia | [Daily exchange rates](https://data.gov.my/data-catalogue/exchangerates_daily_0900) | Exchange rates | Registry candidate |
| Government of Malaysia | [Government data catalogue](https://data.gov.my/data-catalogue) | Dataset discovery | Registry candidate |
| JPS | [Public InfoBanjir](https://publicinfobanjir.water.gov.my/) | Hydrology | Research candidate |

The profiled October 2026 PriceCatcher file contains 1,359,706 observations.
Each source has its own row count and coverage. Before adding a dataset,
verify its files, schema, license, publication cadence, and request limits.
Then test ingestion, publication, and API readback.
[PriceCatcher and weather profile](source-profile-2026-10.md)
