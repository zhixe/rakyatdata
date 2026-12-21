#!/usr/bin/env python3
"""Prepare complete local NDJSON snapshots from verified DOSM catalogue entries."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
import hashlib
from html.parser import HTMLParser
from http.client import HTTPException
import json
import math
import os
from pathlib import Path
import re
import tempfile
from time import monotonic
import unicodedata
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

import pyarrow as pa
import pyarrow.parquet as pq


CATALOGUE = "https://data.gov.my/data-catalogue/"
LICENSE = "https://creativecommons.org/licenses/by/4.0/"
STORAGE_HOSTS = {"storage.dosm.gov.my", "storage.data.gov.my"}
TYPED = {"blood_donations", "cpi_headline", "gdp_qtr_nominal", "population_malaysia"}
GEOGRAPHY = {"NATIONAL": 0, "STATE": 1, "DISTRICT": 2}
MAX_PAGE = 8 * 1024 * 1024
MAX_INDEX = 1024 * 1024
MAX_RAW = 8 * 1024 * 1024
MAX_FOOTER = 1024 * 1024
MAX_DECODED = 64 * 1024 * 1024
MAX_DATASET = 4 * 1024 * 1024
MAX_CATALOGUE = 64 * 1024 * 1024
MAX_ROWS = 50_000
MAX_LINE = 2048
TARGET = 96


class CandidateError(ValueError):
    pass


def allowed_url(url, hosts):
    parsed = urlsplit(url)
    return (
        parsed.scheme == "https"
        and parsed.netloc in hosts
        and not parsed.query
        and not parsed.fragment
    )


class OfficialRedirects(HTTPRedirectHandler):
    max_redirections = 4

    def __init__(self, hosts):
        self.hosts = hosts

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not allowed_url(newurl, self.hosts):
            raise CandidateError("unapproved redirect")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def atomic_write(path, data):
    temporary = None
    try:
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as file:
            temporary = Path(file.name)
            file.write(data)
        os.replace(temporary, path)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def fetch(url, hosts, limit, cache, offline=False):
    if not allowed_url(url, hosts):
        raise CandidateError("unapproved URL")
    if cache.is_file():
        with cache.open("rb") as file:
            data = file.read(limit + 1)
    else:
        if offline:
            raise CandidateError("download missing from offline cache")
        request = Request(url, headers={"User-Agent": "RakyatData catalogue verification"})
        with build_opener(OfficialRedirects(hosts)).open(request, timeout=15) as response:
            if not allowed_url(response.geturl(), hosts):
                raise CandidateError("unapproved response URL")
            size = response.headers.get("Content-Length")
            if size is not None and (not size.isdecimal() or int(size) > limit):
                raise CandidateError("download size limit")
            deadline = monotonic() + 30
            downloaded = bytearray()
            while len(downloaded) <= limit:
                if monotonic() > deadline:
                    raise CandidateError("download time limit")
                chunk = response.read1(min(64 * 1024, limit + 1 - len(downloaded)))
                if not chunk:
                    break
                downloaded.extend(chunk)
            data = bytes(downloaded)
            if size is not None and len(data) != int(size):
                raise CandidateError("incomplete download")
        if len(data) <= limit:
            atomic_write(cache, data)
    if not data or len(data) > limit:
        raise CandidateError("download size limit")
    return data


class CataloguePage(HTMLParser):
    def __init__(self):
        super().__init__()
        self.links = set()
        self.in_metadata = False
        self.metadata = []

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "a" and attrs.get("href"):
            self.links.add(attrs["href"])
        if (tag == "script" and attrs.get("id") == "__NEXT_DATA__"
                and attrs.get("type") == "application/json"):
            self.in_metadata = True

    def handle_endtag(self, tag):
        if tag == "script":
            self.in_metadata = False

    def handle_data(self, data):
        if self.in_metadata:
            self.metadata.append(data)


def reviewed_download(data, dataset_id):
    page = CataloguePage()
    page.feed(data.decode("utf-8"))
    if LICENSE not in page.links:
        raise CandidateError("CC BY 4.0 license not confirmed")
    try:
        props = json.loads("".join(page.metadata))["props"]["pageProps"]
        metadata = props["meta"]
        url = props["link_parquet"]
        if (props["id"] != dataset_id or metadata["id"] != dataset_id
                or metadata["type"] != "data-catalogue"):
            raise CandidateError("catalogue identity mismatch")
    except (KeyError, TypeError, json.JSONDecodeError) as error:
        raise CandidateError("missing catalogue metadata") from error
    if (not isinstance(url, str) or url not in page.links or not allowed_url(url, STORAGE_HOSTS)
            or not urlsplit(url).path.endswith(".parquet")):
        raise CandidateError("official Parquet link not confirmed")
    return url


def candidates(index):
    with index.open("rb") as file:
        raw = file.read(MAX_INDEX + 1)
    parquet = bounded_parquet(raw, MAX_INDEX, 4096)
    columns = ["id", "title_en", "source", "geography"]
    if any(parquet.schema_arrow.names.count(name) != 1 for name in columns):
        raise CandidateError("unexpected catalogue index schema")
    rows = parquet.read(columns=columns, use_threads=False).to_pylist()
    if len(rows) != parquet.metadata.num_rows:
        raise CandidateError("catalogue index row-count mismatch")
    chosen = {}
    for row in rows:
        dataset_id = row["id"]
        title = row["title_en"]
        if (
            row["source"] != "DOSM"
            or row["geography"] not in GEOGRAPHY
            or dataset_id in TYPED
            or not isinstance(dataset_id, str)
            or re.fullmatch(r"[a-z][a-z0-9_]{0,127}", dataset_id) is None
            or not isinstance(title, str)
            or not title.strip()
            or len(title.encode()) > 512
            or any(unicodedata.category(char) == "Cc" for char in title)
        ):
            continue
        if dataset_id in chosen:
            raise CandidateError("duplicate eligible catalogue dataset ID")
        chosen[dataset_id] = (GEOGRAPHY[row["geography"]], dataset_id, title)
    return sorted(chosen.values())


def fetch_candidate(candidate, cache, offline=False):
    _, dataset_id, title = candidate
    source = CATALOGUE + dataset_id
    page = fetch(source, {"data.gov.my"}, MAX_PAGE, cache / "pages" / f"{dataset_id}.html", offline)
    url = reviewed_download(page, dataset_id)
    raw = fetch(url, STORAGE_HOSTS, MAX_RAW, cache / "raw" / f"{sha256(url.encode())}.parquet", offline)
    return dataset_id, title, source, url, raw


def json_values(array):
    kind = array.type
    if pa.types.is_timestamp(kind):
        places = {"s": 0, "ms": 3, "us": 6, "ns": 9}[kind.unit]
        scale = 10**places
        epoch = datetime(1970, 1, 1)

        def timestamp(value):
            if value is None:
                return None
            seconds, fraction = divmod(value, scale)
            suffix = f".{fraction:0{places}d}".rstrip("0") if fraction else ""
            base = (epoch + timedelta(seconds=seconds)).isoformat(timespec="seconds")
            return base + suffix + ("Z" if kind.tz else "")

        return [timestamp(value) for value in array.cast(pa.int64()).to_pylist()]
    if pa.types.is_date(kind):
        if pa.types.is_date64(kind) and any(
            value is not None and value % 86_400_000 for value in array.cast(pa.int64()).to_pylist()
        ):
            raise CandidateError("non-midnight Parquet date")
        return [value.isoformat() if value is not None else None for value in array.to_pylist()]
    if any(check(kind) for check in (
        pa.types.is_string, pa.types.is_large_string, pa.types.is_boolean, pa.types.is_integer, pa.types.is_null
    )):
        return array.to_pylist()
    if pa.types.is_floating(kind):
        values = array.to_pylist()
        if any(value is not None and not math.isfinite(value) for value in values):
            raise CandidateError("non-finite numeric value")
        return values
    raise CandidateError("unsupported Parquet field type")


def bounded_parquet(raw, max_raw, max_rows):
    if len(raw) > max_raw:
        raise CandidateError("Parquet file size limit")
    if len(raw) < 12 or raw[:4] != b"PAR1" or raw[-4:] != b"PAR1":
        raise CandidateError("invalid Parquet framing")
    footer = int.from_bytes(raw[-8:-4], "little")
    if footer > min(MAX_FOOTER, len(raw) - 12):
        raise CandidateError("Parquet footer size limit")
    parquet = pq.ParquetFile(
        pa.BufferReader(raw), thrift_string_size_limit=MAX_FOOTER, thrift_container_size_limit=MAX_ROWS
    )
    metadata = parquet.metadata
    if not 1 <= metadata.num_rows <= max_rows or not 1 <= metadata.num_row_groups <= 128:
        raise CandidateError("Parquet row or row-group limit")
    total_rows = 0
    total_bytes = 0
    for index in range(metadata.num_row_groups):
        group = metadata.row_group(index)
        column_sizes = [
            group.column(column).total_uncompressed_size for column in range(group.num_columns)
        ]
        if group.num_rows < 0 or group.total_byte_size < 0 or any(size < 0 for size in column_sizes):
            raise CandidateError("invalid Parquet row-group metadata")
        total_rows += group.num_rows
        total_bytes += max(group.total_byte_size, sum(column_sizes))
        if total_rows > max_rows or total_bytes > MAX_DECODED:
            raise CandidateError("Parquet decoded size limit")
    if total_rows != metadata.num_rows:
        raise CandidateError("Parquet row-count mismatch")
    return parquet


def ndjson(raw):
    parquet = bounded_parquet(raw, MAX_RAW, MAX_ROWS)
    expected_rows = parquet.metadata.num_rows
    names = parquet.schema_arrow.names
    if not names or len(names) != len(set(names)) or any(not name for name in names):
        raise CandidateError("invalid Parquet field names")
    output = bytearray()
    rows = 0
    for batch in parquet.iter_batches(batch_size=512, use_threads=False):
        columns = [json_values(column) for column in batch.columns]
        for values in zip(*columns):
            encoded = json.dumps(
                dict(zip(names, values)), ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode("utf-8")
            if len(encoded) > MAX_LINE or len(output) + len(encoded) + 1 > MAX_DATASET:
                raise CandidateError("NDJSON byte limit")
            rows += 1
            if rows > expected_rows:
                raise CandidateError("Parquet row-count mismatch")
            output.extend(encoded)
            output.append(10)
    if rows != expected_rows:
        raise CandidateError("Parquet row-count mismatch")
    return bytes(output), rows


def prepare_candidate(candidate, cache, offline):
    dataset_id, title, source, url, raw = fetch_candidate(candidate, cache, offline)
    data, rows = ndjson(raw)
    digest = sha256(data)
    descriptor = {
        "id": dataset_id,
        "title": title,
        "source": source,
        "source_url": url,
        "raw_sha256": sha256(raw),
        "sha256": digest,
        "size_bytes": len(data),
        "row_count": rows,
        "version_id": sha256(f"rakyatdata.dosm.ndjson.v1\n{dataset_id}\n{digest}\n".encode()),
    }
    return descriptor, data


def prepare(index, cache, output, offline):
    if output.exists() or output.is_symlink():
        raise CandidateError("output path already exists")
    for directory in (cache / "pages", cache / "raw", output.parent):
        directory.mkdir(parents=True, exist_ok=True)
    eligible = candidates(index)
    manifests = []
    urls, raw_hashes, data_hashes = set(), set(), set()
    total = 0
    with tempfile.TemporaryDirectory(prefix=".dosm-catalogue-", dir=output.parent) as staging:
        directory = Path(staging)
        with ThreadPoolExecutor(max_workers=4) as pool:
            for start in range(0, len(eligible), 4):
                batch = eligible[start:start + 4]
                futures = [pool.submit(prepare_candidate, candidate, cache, offline) for candidate in batch]
                for (_, dataset_id, _), future in zip(batch, futures):
                    if len(manifests) == TARGET:
                        break
                    try:
                        item, data = future.result()
                    except (OSError, ValueError, OverflowError, HTTPException, pa.ArrowException) as error:
                        reason = str(error) if isinstance(error, CandidateError) else type(error).__name__
                        print(f"skip {dataset_id}: {reason}", flush=True)
                        continue
                    if (item["source_url"] in urls or item["raw_sha256"] in raw_hashes
                            or item["sha256"] in data_hashes):
                        print(f"skip {dataset_id}: duplicate download or content", flush=True)
                        continue
                    if total + len(data) > MAX_CATALOGUE:
                        print(f"skip {dataset_id}: aggregate NDJSON byte limit", flush=True)
                        continue
                    (directory / f"{dataset_id}.ndjson").write_bytes(data)
                    manifests.append(item)
                    urls.add(item["source_url"])
                    raw_hashes.add(item["raw_sha256"])
                    data_hashes.add(item["sha256"])
                    total += len(data)
                    print(f"{len(manifests):02d}/{TARGET} {dataset_id}: {item['row_count']} rows, {len(data)} bytes", flush=True)
                if len(manifests) == TARGET:
                    break
        if len(manifests) != TARGET:
            raise CandidateError(f"only {len(manifests)} of {TARGET} verified datasets fit")
        manifests.sort(key=lambda item: item["id"])
        manifest = json.dumps(
            {"format": 1, "datasets": manifests}, ensure_ascii=False, separators=(",", ":")
        ) + "\n"
        (directory / "manifest.json").write_text(manifest, encoding="utf-8", newline="\n")
        directory.rename(output)
    print(f"Prepared {len(manifests)} datasets, {total} NDJSON bytes", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--index", required=True, type=Path, help="trusted local DOSM catalogue index Parquet")
    parser.add_argument("--cache", required=True, type=Path, help="private cache for official pages and Parquet")
    parser.add_argument("--output", required=True, type=Path, help="new local catalogue output directory")
    parser.add_argument("--offline", action="store_true", help="use only previously cached official files")
    args = parser.parse_args()
    try:
        prepare(args.index, args.cache, args.output, args.offline)
    except (OSError, ValueError, OverflowError, pa.ArrowException) as error:
        reason = str(error) if isinstance(error, CandidateError) else type(error).__name__
        parser.exit(1, f"DOSM catalogue preparation failed: {reason}\n")


if __name__ == "__main__":
    main()
