# MVP source profiling: evidence and unresolved gates

Historical handoff dated 2026-11-29. Follow-up: [owner-run October profile and independent report audit](source-profile-2026-10.md) supersedes the historical connectivity blocker; remaining gates are listed there. This document preserves the original research record.

Date: 2026-11-29. Scope: read-only research, no source activation or production implementation. Approved identity/polling policy at abdc166, owner review https://github.com/zhixe/rakyatdata/pull/13#issuecomment-7252035370. Reviewer reproduced canonical vectors; accepted independent lookup datasets and 15-minute coalesced warning checks. The frozen API contract and registry remain unchanged.

## Evidence grading

D = official documentation (logical schema); C = cached endpoint response inspected through web retrieval, not live connectivity; P = complete physical artifact inspected and hashed. Only P plus successful current connectivity, coverage checks, license/privacy review and explicit approval may support activation. None of the eight P0 entries reached P in this session.

| Source | Evidence | Outstanding physical checks |
|---|---|---|
| datasets | D | Parquet schema, id uniqueness/non-null, field widths, missing coverage years |
| pricecatcher | D | float precision/scale, date representation, code widths, nulls, duplicate multiplicity and month coverage |
| lookup_item | D | full key uniqueness, sentinel, conflicting labels, nulls |
| lookup_premise | D | full key uniqueness, sentinel, conflicting attributes, privacy |
| blood_donations | D | date/type physical representation, count range, duplicates and coverage |
| weather_forecast | D | response array/pagination, nested fields, nulls, date coverage |
| weather_warning | D+C | live complete response, pagination, timestamp timezone and applicability |
| earthquake_warning | D | numeric representation, timestamp consistency, nulls, visibility and pagination |

Direct requests from research container (Python requests, one attempted GET per URL, no redirects, 3 s connect / 5 s read timeout):
| UTC attempt | URL | Outcome |
|---|---|---|
| 06:47:17 | https://api.data.gov.my/weather/warning | DNS resolution failure before HTTP |
| 06:47:22 | https://storage.data.gov.my/pricecatcher/lookup_item.csv | DNS resolution failure before HTTP |
| 06:47:22 | https://storage.data.gov.my/healthcare/blood_donations.parquet | DNS resolution failure before HTTP |

No HTTP status, byte count, checksum or schema was obtained for these attempts. Failure is local environment evidence, not an upstream outage claim. PyArrow and DuckDB unavailable in container. Web retrieval of lookup_item.csv reported unsupported text/csv; forecast, earthquake and sample blood API URLs inaccessible through web retrieval. Do not substitute web crawler errors for upstream HTTP status. No repeated downloads attempted.

## Documented mappings (candidates only)

- Catalogue: official https://data.gov.my/data-catalogue/datasets lists id, date_created, title_en, category_en, subcategory_en, title_bm, category_bm, subcategory_bm, source, frequency, geography, demography, dataset_begin, dataset_end. Years documented integers; actual nullability and types pending. Earlier shorthand first_year/last_year is not the documented field name. Do not split publisher strings into invented agency identifiers; map approved registry explicitly.
- PriceCatcher: https://data.gov.my/data-catalogue/pricecatcher documents date, premise_code, item_code, price (RM float). Search snapshot displayed coverage through Nov 28 and next release Nov 30, 2026; not independently verified as current. No row key guarantee. Retain duplicate multiplicity and codes. Item/premise lookup docs https://data.gov.my/data-catalogue/lookup_item and https://data.gov.my/data-catalogue/lookup_premise document join keys, not full-file uniqueness. No fact rewrite for independent lookup changes.
- Blood donations: https://data.gov.my/data-catalogue/blood_donations documents date, blood_type, donations. Candidate key (date,blood_type) needs full verification. All is an aggregate category, not an additional blood group. Source covers approximately 80% through 22 main collection sites; not a census.
- Forecast: https://developer.data.gov.my/realtime-api/weather documents location.location_id and location.location_name, date, morning_forecast, afternoon_forecast, night_forecast, summary_forecast, summary_when, min_temp, max_temp. Proposed flatten nested location to scalar fields under reviewed schema. Location identifier prefixes St/Rc/Ds/Tn/Dv; preserve native IDs and original Malay strings. Candidate (location_id,date) key unverified; min/max integer Celsius documented.
- Warning: same docs describe warning_issue.issued/title_bm/title_en, valid_from, valid_to, heading/text/instruction in en and bm. Flatten only named fields under explicit schema. No issue timestamp-only uniqueness assumption.
- Earthquake: same docs describe utcdatetime, localdatetime, lat, lon, depth, location, location_original, n_distancemas, n_distancerest, nbm_distancemas, nbm_distancerest, magdefault, magtypedefault, status, visible, lat_vector, lon_vector. Documented UTC/local offset +08:00 for earthquake times; verify consistency and physical types. Coordinate, depth and magnitude floats require reviewed conversion; do not reuse money scale. Preserve visibility/status; semantics for publication need approval.

### Cached warning response: concrete findings

Web retrieval of https://api.data.gov.my/weather/warning/ on Nov 29 returned a cached JSON array with July 19–20, 2026 issue timestamps (crawler reported four months old). Five records visible in retrieved text; not a live sample or proof of complete response. Observed nested warning_issue fields, multiple records sharing issued timestamp, nullable instruction_en and instruction_bm, and a No Advisory entry with null valid_from and valid_to. Timestamp strings lacked explicit offset. Therefore:
- Do not infer uniqueness from issue timestamp or title. Keep row multiplicity.
- Null validity dates must remain null, never default to epoch or infinity. No Advisory is not the same as an empty array or transport failure.
- Do not assign UTC to offset-free warning timestamps without publisher timezone evidence; preserve raw strings and block normalized timestamp activation until resolved.
- Never represent cached historical warnings as current. No warning service SLA.

Source: official weather documentation above and historical endpoint retrieval. No raw response file/checksum, exact HTTP retrieval time or complete row count certified. This is shape evidence only.

## Decimal decision: defend exactness without premature rounding

Synthetic Python struct/decimal experiment in current container:
| Decimal input | IEEE binary32 exact value | IEEE binary64 exact value |
|---|---|---|
| 0.1 | 0.100000001490116119384765625 | 0.1000000000000000055511151231257827021181583404541015625 |
| 3.5 | 3.5 | 3.5 |
| 12.34 | 12.340000152587890625 | 12.339999999999999857891452847979962825775146484375 |
| 1.005 | 1.00499999523162841796875 | 1.004999999999999893418589635984962825775146484375 |
| 9999.99 | 9999.990234375 | 9999.989999999999781721271574497222900390625 |

Reproduce: Decimal.from_float(struct.unpack('>f', struct.pack('>f', float(s)))[0]) and Decimal.from_float(float(s)). These are synthetic numbers, not measured PriceCatcher rows. Binary float does not prove currency scale. Reject universal two-decimal rounding, exact binary expansion as a public currency representation, or an arbitrary epsilon. Compare actual Parquet width with official CSV lexical values for stable matching releases; measure precision/scale distribution, float round-trip mismatches and ties. If CSV is authoritative and compatible, parse decimals losslessly from text; if only float is reliable, agree on width-aware conversion, explicit scale and rounding, overflow and nonfinite handling, with source-backed evidence. Freeze transform revision only after approval. Preserve raw evidence; no live normalization enabled.

### Review and conditional width-aware recovery

Owner review of 3545067 (https://github.com/zhixe/rakyatdata/pull/14#issuecomment-7252136934) approves the blocked profiling report and reports independent sandbox connectivity failure. Reviewer tested shortest round-trip float32 formatting on random two-decimal prices: 0/20,000 mismatches below RM10k and below RM100k, 13,927/20,000 below RM1M. Accept shortest round-trip at the original storage width as a candidate, not unconditional recovery of original decimal intent. A round-trip guarantees the same binary value, not the source lexical decimal; decimal places inferred from formatted Parquet floats cannot prove the original scale. For example, 0.10, 0.100000001 and 0.100000002 all map to the same binary32 bit pattern 0x3dcccccd. Even binary64 maps 0.10 and 0.100000000000000001 to the same value. Do not widen f32 to f64 before shortest formatting; doing so can expose spurious decimal digits.

Independent local synthetic experiment (Python, NumPy 2.3.5; no source data): exhaustively generate every nonnegative integer cent from 0 through 9,999,999, divide by 100, cast to binary32, widen exactly to binary64, multiply by 100 and recover nearest integer cent. Result: 10,000,000 values, 0 mismatches, maximum measured absolute representation error approximately RM0.00375. This tests fixed-scale nearest-cent recovery, not Rust Display or general shortest formatting. Reproduction:

```python
import numpy as np

mismatches = 0
worst = 0.0
for start in range(0, 10_000_000, 500_000):
    cents = np.arange(start, min(start + 500_000, 10_000_000),
                      dtype=np.int64)
    original = cents.astype(np.float64) / 100
    stored = original.astype(np.float32).astype(np.float64)
    mismatches += np.count_nonzero(
        np.rint(stored * 100).astype(np.int64) != cents)
    worst = max(worst, float(np.max(np.abs(stored - original))))
print(mismatches, worst)
```

Mathematical justification: for finite nonnegative binary32 values below 2^17 (RM131,072), maximum spacing immediately below that boundary is 2^-7 RM = RM0.0078125; maximum correctly rounded source error there is RM0.00390625, strictly less than half a cent. If source values are known to be integral cents, and conversion to binary32 was correctly rounded, nearest-cent recovery in the proposed conservative RM0–99,999.99 interval is unambiguous. No such inference is valid for arbitrary fractional values. Boundary counterexample reproduced locally: RM131072.01 and RM131072.02 both map to binary32 131072.015625 (0x48000001). The original amount cannot be determined from those bits. Binary64 has much finer spacing but also requires a known source precision; it is not mathematically exact for every possible decimal.

Decision proposed for approval:
- Inspect Parquet logical/physical type, finite/nonfinite counts, nulls, sign/range, and apparent scale distribution using shortest round-trip conversion at actual stored width. Apparent scale is diagnostic only.
- If publisher documentation or independently reliable source evidence establishes prices are integral cents, correct conversion and range are verified, adopt fixed-scale cent recovery (checked integer arithmetic and exact decimal output) or shortest-round-trip output verified equivalent to that recovery. The full monthly CSV comparison may then be skipped with recorded justification. If source precision is not independently established, retain bounded matched-release CSV lexical comparison; do not infer it from the same floats being tested.
- If source is binary64, use the analogous spacing/error bound for the independently established scale and range. If native decimal type or authoritative decimal text is available, preserve exact decimal directly. Do not silently round, clamp or widen a source value; quarantine unsupported/ambiguous inputs until mapping is approved.
- Verify the Rust conversion on the approved toolchains, exact stored-width round-trip bits, decimal boundaries, nonfinite/overflow cases and approved scale/range. Use synthetic 131072.01/131072.02 collision and fractional-scale examples as negative fixtures. No Rust conversion or physical PriceCatcher profile has been verified in this milestone.

Reviewer plans to supply a local evidence report. No additional live requests or source activation are authorized by this amendment. This policy does not reduce the separate completeness, lookup-key, privacy, schema and connectivity gates.

## Bounded source profiling handoff

Run from authorized network-enabled research environment, not DEV/STG production-like data store. Use isolated scratch storage; never commit raw upstream files, private addresses or credentials. Verify tool versions and dependencies before use. Proposed one complete artifact per listed P0 source; no parallel bulk fetch, no automatic retries, explicit per-file maximum 128 MiB initially and total budget 512 MiB; if exceeded stop and seek revised budget, do not treat a truncated file as complete. Set total request deadline (e.g. 120 s), connect timeout, bounded decode/memory. Request identity encoding, record headers and status, verify expected content/format, handle redirects only after HTTPS hostname allowlist and public-IP validation. Source quota 3/minute per API category conservative, one concurrent bulk transfer; record any Retry-After. Do not fetch full month twice unless CSV comparison needs separate approval within remaining budget. Use official URLs in registry. For weather first inspect documented limit=3 sample, then validate default response limits/pagination before deciding complete snapshot fetch; a sample cannot certify completeness.

Once bytes are complete, use pinned PyArrow or DuckDB research tools (not runtime dependencies) to inspect Parquet physical/logical schema, metadata rows and row groups, null counts, min/max and nonfinite counts; stream batches for full profiles or use bounded spill. Compute SHA-256 over exact bytes. Compare metadata counts against full scan; explicitly distinguish samples from full-file results. For lookup keys count total, nulls, distinct non-null, duplicate groups, conflicting attribute groups and -1 rows without dumping addresses. For facts measure duplicates by complete normalized row and candidate grain separately, dates within month, code ranges and unmatched rates using independently pinned full lookup files. Blood: verify per-date categories and coverage; compare all vs component sums only as diagnostic. Weather: inspect complete shape, nullability, unexpected fields, offset/time validity and response coverage. Never infer missing records or warning expiry from samples.

Return a compact evidence report per source: requested/final URL, UTC start/end, HTTP status, media/encoding/ETag/Last-Modified, complete flag, bytes/SHA-256, tool versions, physical schema, scanned and metadata row count, aggregate checks, privacy notes, conditional-request result, failure stage and explicit unverified items. Do not report hash for incomplete artifacts as complete hash. No access credentials or raw premise addresses in shared evidence. Recheck license and publisher evidence; review timezone, decimal mapping and quality thresholds; keep all connectors disabled until owner approves.

### First-pass CSV precision evidence (review-approved refinement)

Owner review of bbd10b9: https://github.com/zhixe/rakyatdata/pull/15#issuecomment-7252199127. Reviewer independently reproduced the exhaustive cent-recovery experiment and both binary32 collision examples. Review approves the conditional policy and proposes a cheaper lexical scan before full CSV/Parquet reconciliation. No local source profiling report has been received in this review.

For the first PriceCatcher month selected for physical profiling, perform a streaming lexical scan of the complete official CSV alternative before attempting a full cross-format comparison. Count its transfer against the existing total research budget and obtain approval before exceeding any limit or adding the extra full-month download. Confirm the CSV and Parquet refer to the same month and sufficiently evidenced source release; record timestamps, validators, checksums and coverage. Matching file names or row counts alone do not establish release equivalence.

1. Parse the CSV with a proper CSV parser, explicit encoding and header validation; preserve price tokens as strings, never infer float types. Reject malformed records or partial files. Parse each nonempty token as a finite exact decimal using an explicitly documented accepted grammar. Record null/blank, invalid, negative, nonfinite, exponent-notation, lexical fractional-digit and effective-scale distributions, min/max, and row count. Distinguish trailing zeros (e.g. 1.2300 is integral cents) from genuinely finer precision (e.g. 1.234). Bound token lengths and exponents before conversion. Report aggregate evidence only.
2. If complete CSV evidence supports integral cents and corresponding Parquet is finite binary32, nonnegative and within the tested RM0–99,999.99 range, nearest-cent recovery is a candidate for that profiled release. Establish that both formats represent the same source values and that CSV generation has not independently rounded away precision; otherwise the lexical scan is evidence about CSV only. Require publisher evidence or a matching-release cross-format check to resolve uncertainty. Correctly rounded float conversion remains a stated prerequisite.
3. Escalate to full matched-release CSV/Parquet comparison if finer precision, differing coverage, questionable lineage, range/format anomalies or ambiguous conversion appear. Compare multisets with duplicate multiplicity preserved, not arbitrary row order or guessed unique keys. If equivalence cannot be established, do not approve the conversion on inference alone.
4. One month is bounded empirical evidence, not a permanent guarantee for historical or future releases. Apply the approved scale/range and schema gates on every ingestion; a float-only gate cannot detect all hidden finer-scale values, so require durable publisher precision evidence for unrestricted float-only ingestion or continued lexical checks for releases lacking that evidence. Any policy change requires review. A later CSV anomaly or source format change blocks the affected partition rather than silently rounding.

A clean lexical scan can reduce work compared with full multiset reconciliation where independent same-source and precision evidence supports the shortcut. It does not waive physical profiling, schema, key, privacy, completeness or Rust runtime acceptance gates. No CSV has been fetched or scanned in this amendment. Local profiling remains the blocking dependency.

## Exit gate

At the time of this handoff, connectivity and complete physical artifact profiling were blocked in the sandbox. Owner-run evidence is now recorded in source-profile-2026-10.md; independent raw-byte reproduction, source-specific outstanding checks and activation approval remain pending. Do not proceed to source activation on docs or cached JSON. Next review needs actual full-file evidence and live API samples from authorized network-enabled environment. No database, connector implementation, CI job, deployment, or new infrastructure created. No independent agent execution available; owner review required.
