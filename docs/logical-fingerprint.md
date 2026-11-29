# Canonical logical fingerprint v1

Proposed identity algorithm, not a Rust implementation. Source bytes are evidence, not logical snapshot identity. No frozen transport contract changes.

## Row encoding

A logical schema defines field order, names, semantic types, nullability and normalization rules; its fingerprint is SHA-256 of its RFC 8785 canonical schema JSON. Validate input against the approved schema before encoding; reject ambiguous conversions, invalid Unicode, nonfinite floats and unsupported types. V1 handles scalar fields only; nested source structures require explicit flattening or separate schema review.

Encode each row as RFC 8785 canonical JSON array in schema field order. Null is JSON null; every non-null scalar is a JSON string. Text preserves exact Unicode scalar sequence (no trimming, case folding or normalization unless the transform explicitly specifies it). Boolean is "true"/"false"; integer uses base-10 with no leading zeros or plus, zero is "0"; decimal uses base-10 exact value, no exponent, leading plus, insignificant trailing fractional zeros or negative zero. Validate precision/scale against schema before rendering. Calendar date YYYY-MM-DD; UTC timestamps require schema-declared precision, fixed fractional digits at that precision, Z suffix, no silent rounding; invalid or ambiguous local times rejected. No arbitrary native float encoding. PriceCatcher float-to-decimal conversion remains disabled until source profiling and approved exact rounding semantics; the synthetic decimal vector below does not establish source policy. Schema differentiates types even though scalar encoding uses strings.

Partition rows form a multiset: sort canonical row UTF-8 bytes lexicographically as unsigned bytes, preserving every duplicate. No guessed natural key. Partition digest is SHA-256 over ASCII "rakyatdata.rows.v1", one zero byte, followed by each sorted row framed with unsigned 64-bit big-endian byte length and the row bytes. Empty partition contains prefix only. No separators or terminal newline. Frame length is byte count, not Unicode character count. Bound row size and partition count; use bounded external merge sort with spill budget when needed. No commutative XOR hash or unbounded memory sort. Validate merge preserves multiplicity and deterministic ordering across batches, threads and platforms. Partition digest alone is schema-contextual; snapshot includes schema fingerprint.

Snapshot identity preimage uses RFC 8785 canonical JSON (UTF-8) with algorithm identifier rakyatdata.snapshot.v1; include dataset ID, schema fingerprint, transform revision, stable source ID, attribution and license, unique partition keys with logical digests, and semantic input dataset/version/role pins, only when inputs affect normalized output or meaning. Independent PriceCatcher lookup datasets are quality/query dependencies, not identity inputs. Sort partition keys and semantic input tuple entries lexicographically by UTF-8 byte order; reject duplicate identities. No raw file hashes, retrieval or publication timestamps, export bytes, HTTP validators or storage paths. First-publication input manifest separately preserves raw hashes and pinned inputs; subsequent observations remain append-only. Compare identity preimages on digest conflict. Schema, attribution, license, semantic input or semantic transform changes can legitimately change identity even when row values match; event signifies logical snapshot identity change, not merely row additions. Do not use version ID as proof of freshness.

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

Reference calculation (Python standard library; canonical for validated flat arrays of I-JSON strings/null, not a general RFC 8785 implementation):
```python
import hashlib
import json

def digest(rows):
    encoded = sorted(json.dumps(r, ensure_ascii=False, separators=(",", ":")).encode("utf-8") for r in rows)
    return hashlib.sha256(b"rakyatdata.rows.v1\x00" + b"".join(len(r).to_bytes(8, "big") + r for r in encoded)).hexdigest()
```

The five vectors were independently reproduced by the owner at c0225d8 and rerun with Python hashlib/json in this task. For validated flat string/null arrays, ensure_ascii=False with compact separators meets JCS string serialization rules; reject invalid Unicode/noncharacters at input validation, and strict UTF-8 encoding rejects lone surrogates. No Rust cross-language run performed. Next acceptance: official JCS vectors, additional Unicode edge cases, decimals/dates, partition and semantic input ordering, raw re-encoding invariance, full snapshot golden-vector Rust parity, generation/event transitions A→A and B→A, malformed and over-budget input, deterministic external sort. Source: https://www.rfc-editor.org/rfc/rfc8785.html.

## Synthetic Unicode and full snapshot vectors

Row input (already normalized, illustrative separate schema): ["é","e\\u0301","中","😀","\\u0000\\b\\t\\n\\f\\r\\u001f","\\\"\\\\/",null]. JSON escapes denote decoded characters; preserve composed/decomposed strings separately. Canonical row UTF-8 hex:

```text
5b22c3a9222c2265cc81222c22e4b8ad222c22f09f9880222c225c75303030305c625c745c6e5c665c725c7530303166222c225c225c5c2f222c6e756c6c5d
```

Single-row partition digest: 57190a791ccac7e30e9e0fb62be7189c4685e6e5e528e50c9ad24f629ecca8b1. Strict UTF-8 encoding of a lone surrogate raised UnicodeEncodeError in the local reference run. Full input validation and Rust parity remain pending.

Identity preimage fields for v1: fingerprint_algorithm, dataset_id, schema_fingerprint, transform_revision, source_id, attribution, license, partitions (objects with key and logical_digest), input_pins (objects with dataset_id, version_id, role). Sort partition entries by key and semantic input entries by (dataset_id, role, version_id) UTF-8 byte order, reject duplicate partition keys and duplicate (dataset_id,role) pins. Independent fact datasets have empty input_pins. Schema fingerprint below is synthetic, not the hash of a real source schema. Canonical preimage (no final newline):

```json
{"attribution":"Synthetic fixture","dataset_id":"pricecatcher","fingerprint_algorithm":"rakyatdata.snapshot.v1","input_pins":[],"license":"CC-BY-4.0","partitions":[{"key":"2026-01","logical_digest":"aa43e9725bee041475107b1fea2a7325c1bdb10a55df9b15af666b1d03644e0a"}],"schema_fingerprint":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_id":"synthetic","transform_revision":"test-v1"}
```

| Full identity fixture | SHA-256 |
|---|---|
| A (including A reversed, raw hash changes and quality-only lookup changes) | ff3d137c8e5601450bd8436142d36a8446013b59b338d15282c623c2e8fcb6ef |
| Replace partition digest with duplicate-removed digest above | 612d7993d4457119dc13892b9511f45634c7f61aeee1977e8fa288e976bb5693 |

Computed locally with Python json.dumps(sort_keys=True, ensure_ascii=False, separators=(",", ":")) and hashlib.sha256 on UTF-8 bytes. This fixed-key ASCII-property, string/null-only fixture is a restricted JCS subset; do not use Python Unicode-key sorting or numeric serialization as a general JCS implementation. The unchanged-identity cases describe preimage exclusion by construction, not executed ingestion or event tests. Acceptance: implement actual JCS validation and Rust parity, prove that quality-only changes never enter identity, test semantic input changes and query pagination separately.
