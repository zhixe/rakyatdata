# Canonical logical fingerprint v1

Proposed identity algorithm, not a Rust implementation. Source bytes are evidence, not logical snapshot identity. No frozen transport contract changes.

## Row encoding

A logical schema defines field order, names, semantic types, nullability and normalization rules; its fingerprint is SHA-256 of its RFC 8785 canonical schema JSON. Validate input against the approved schema before encoding; reject ambiguous conversions, invalid Unicode, nonfinite floats and unsupported types. V1 handles scalar fields only; nested source structures require explicit flattening or separate schema review.

Encode each row as RFC 8785 canonical JSON array in schema field order. Null is JSON null; every non-null scalar is a JSON string. Text preserves exact Unicode scalar sequence (no trimming, case folding or normalization unless the transform explicitly specifies it). Boolean is "true"/"false"; integer uses base-10 with no leading zeros or plus, zero is "0"; decimal uses base-10 exact value, no exponent, leading plus, insignificant trailing fractional zeros or negative zero. Validate precision/scale against schema before rendering. Calendar date YYYY-MM-DD; UTC timestamps require schema-declared precision, fixed fractional digits at that precision, Z suffix, no silent rounding; invalid or ambiguous local times rejected. No arbitrary native float encoding. PriceCatcher float-to-decimal conversion remains disabled until source profiling and approved exact rounding semantics; the synthetic decimal vector below does not establish source policy. Schema differentiates types even though scalar encoding uses strings.

Partition rows form a multiset: sort canonical row UTF-8 bytes lexicographically as unsigned bytes, preserving every duplicate. No guessed natural key. Partition digest is SHA-256 over ASCII "rakyatdata.rows.v1", one zero byte, followed by each sorted row framed with unsigned 64-bit big-endian byte length and the row bytes. Empty partition contains prefix only. No separators or terminal newline. Frame length is byte count, not Unicode character count. Bound row size and partition count; use bounded external merge sort with spill budget when needed. No commutative XOR hash or unbounded memory sort. Validate merge preserves multiplicity and deterministic ordering across batches, threads and platforms. Partition digest alone is schema-contextual; snapshot includes schema fingerprint.

Snapshot identity preimage uses RFC 8785 canonical JSON (UTF-8) with algorithm identifier rakyatdata.snapshot.v1; include dataset ID, schema fingerprint, transform revision, stable source ID, attribution and license, unique partition keys with logical digests, and lookup dataset/version/role pins. Sort partition keys and lookup tuple entries lexicographically by UTF-8 byte order; reject duplicate identities. No raw file hashes, retrieval or publication timestamps, export bytes, HTTP validators or storage paths. First-publication input manifest separately preserves raw hashes and pinned inputs; subsequent observations remain append-only. Compare identity preimages on digest conflict. Schema, attribution, license, lookup or semantic transform changes can legitimately change identity even when row values match; event signifies logical snapshot identity change, not merely row additions. Do not use version ID as proof of freshness.

## Synthetic golden partition vectors

Field order: date, premise_code, item_code, price (nullable decimal). Synthetic normalized rows A:
```json
[["2026-01-01","1","2","3.5"],["2026-01-01","1","2","3.5"],["2026-01-01","2","2",null]]
```

| Vector | SHA-256 |
|---|---|
| A | aa43e9725bee041475107b1fea2a7325c1bdb10a55df9b15af666b1d03644e0a |
| A reversed | aa43e9725bee041475107b1fea2a7325c1bdb10a55df9b15af666b1d03644e0a |
| A with first duplicate removed | 1dd525076289f9d3d7e30f17f7988614236b12e1b8a77490a3465274a992e191 |
| A with last null replaced by "0" | e9141d1ba42d050f15ebd57423da691b0fadd5a310bab8b537215ea18d82dd40 |
| Empty | 634bc1028f1cbfd5bbeac403c74771e8a4aa1e74750c1f55aad8d4df6363d09d |

Reproducible ASCII-only reference calculation (Python standard library; not a general RFC 8785 implementation):
```python
import hashlib
import json

def digest(rows):
    encoded = sorted(json.dumps(r, ensure_ascii=False, separators=(",", ":")).encode("utf-8") for r in rows)
    return hashlib.sha256(b"rakyatdata.rows.v1\x00" + b"".join(len(r).to_bytes(8, "big") + r for r in encoded)).hexdigest()
```

The five vectors above were computed in the current execution container with Python hashlib/json. No Rust implementation, cross-language JCS verification or full snapshot vector run performed. Next acceptance: official JCS vectors, Unicode edge cases, decimals/dates, partition and lookup ordering, raw re-encoding invariance, full snapshot golden vector, generation/event transitions A→A and B→A, malformed and over-budget input, deterministic external sort. Source: https://www.rfc-editor.org/rfc/rfc8785.html.
