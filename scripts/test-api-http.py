#!/usr/bin/env python3
"""Exercise the built synthetic RakyatData API over real loopback HTTP."""

import argparse
import csv
import hashlib
import http.client
from io import StringIO
import json
import os
from pathlib import Path
from queue import Empty, Queue
import re
import subprocess
import sys
from threading import Thread


STARTUP_TIMEOUT = 5
PROBE_TIMEOUT = 10
HTTP_TIMEOUT = 3
MAX_BODY_BYTES = 4096
CALLER_REQUEST_ID = "api-smoke-caller"
DATASET_PATH = "/v1/datasets/synthetic_catalogue"
SYNTHETIC_VERSION = "synthetic_records_v1"


class SmokeFailure(Exception):
    pass


def require(condition, message):
    if not condition:
        raise SmokeFailure(message)


def require_startup_failure(binary, args, diagnostic):
    result = subprocess.run(
        [str(binary), "--port", "0", *args],
        capture_output=True,
        env={key: value for key, value in os.environ.items() if not key.startswith("RAKYATDATA_")},
        timeout=STARTUP_TIMEOUT,
    )
    require(result.returncode != 0, f"{args}: expected startup to fail")
    require(not result.stdout, f"{args}: startup failure wrote to stdout")
    require(diagnostic in result.stderr, f"{args}: expected startup diagnostic {diagnostic!r}")


def probe_startup_usage(binary):
    usage = b"usage: rakyatdata-api [--port PORT]"
    if os.name == "posix":
        usage += b" [--synthetic-records | --persisted-records]"
        require_startup_failure(
            binary, ["--synthetic-records", "--persisted-records"], b"choose one local profile"
        )
    else:
        usage += b" [--synthetic-records]"
        require_startup_failure(binary, ["--persisted-records"], usage)
    require_startup_failure(binary, ["--unknown"], usage)


def get_response(port, path, status, extra_headers=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=HTTP_TIMEOUT)
    try:
        headers = {"X-Request-ID": CALLER_REQUEST_ID}
        if extra_headers:
            headers.update(extra_headers)
        connection.request("GET", path, headers=headers)
        with connection.getresponse() as response:
            require(response.status == status, f"{path}: expected {status}, got {response.status}")
            require(response.getheader("Cache-Control") == "no-store", f"{path}: expected no-store")
            request_ids = response.headers.get_all("X-Request-ID", [])
            require(
                len(request_ids) == 1 and request_ids[0].strip() and request_ids[0] != CALLER_REQUEST_ID,
                f"{path}: expected one generated request ID",
            )
            body = response.read(MAX_BODY_BYTES + 1)
            require(len(body) <= MAX_BODY_BYTES, f"{path}: response body exceeded the smoke bound")
            return request_ids[0], body, response.headers
    except (OSError, http.client.HTTPException) as error:
        raise SmokeFailure(f"{path}: local HTTP request failed: {error}") from error
    finally:
        connection.close()


def get_json(port, path, status, media_type, extra_headers=None):
    request_id, body, headers = get_response(port, path, status, extra_headers)
    require(headers.get("Content-Type") == media_type, f"{path}: unexpected content type")
    try:
        data = json.loads(body)
    except (UnicodeError, ValueError) as error:
        raise SmokeFailure(f"{path}: response body is not JSON") from error
    return request_id, data, headers


def probe(port):
    health_id, health, _ = get_json(port, "/health", 200, "application/json")
    require(health == {"status": "ok"}, "/health: unexpected liveness body")

    detail_id, detail, _ = get_json(port, DATASET_PATH, 200, "application/json")
    expected_detail = {
        "data": {
            "id": "synthetic_catalogue",
            "publisher": "RakyatData synthetic fixture",
            "source": "https://example.invalid/catalogue",
            "license": None,
            "enabled": False,
            "current_version": None,
            "agency_ids": ["synthetic_agency"],
        },
        "request_id": detail_id,
    }
    require(
        detail == expected_detail and detail["data"]["enabled"] is False,
        f"{DATASET_PATH}: unexpected catalogue body",
    )

    request_ids = [health_id, detail_id]
    for route, headers in (
        ("versions", {"If-None-Match": "*"}),
        ("records", {"If-None-Match": "*"}),
        ("schema", {"If-None-Match": "*"}),
        (f"manifest?version={SYNTHETIC_VERSION}", {"If-None-Match": "*"}),
        ("exports?version=synthetic_snapshot", {"If-None-Match": "*"}),
        ("download?format=csv", {"Range": "bytes=0-3", "If-Range": '"synthetic"'}),
        ("exports/probe_revision", {"If-None-Match": "*", "Range": "bytes=0-3"}),
    ):
        request_ids.append(check_disabled(port, f"{DATASET_PATH}/{route}", headers))
    require(len(set(request_ids)) == len(request_ids), "request IDs were reused")


def check_disabled(port, path, request_headers):
    request_id, problem, headers = get_json(
        port, path, 403, "application/problem+json", request_headers
    )
    expected_problem = {
        "type": "urn:rakyatdata:problem:dataset-disabled",
        "title": "Dataset disabled",
        "status": 403,
        "code": "DATASET_DISABLED",
        "request_id": request_id,
    }
    require(problem == expected_problem, f"{path}: unexpected disabled-dataset problem")
    require(
        not any(name in headers for name in (
            "ETag", "Last-Modified", "Location", "Content-Disposition", "Content-Range", "Accept-Ranges",
        )),
        f"{path}: disabled response exposed redirect or representation headers",
    )
    return request_id


def probe_synthetic_records(port):
    _, detail, _ = get_json(port, DATASET_PATH, 200, "application/json")
    _, listing, _ = get_json(port, "/v1/datasets?enabled=true", 200, "application/json")
    require(
        detail["data"]["enabled"] is True and detail["data"]["current_version"] == SYNTHETIC_VERSION,
        "synthetic dataset did not advertise its readable snapshot",
    )
    require(listing["data"] == [detail["data"]], "synthetic list and detail disagreed")
    freshness_id, freshness, _ = get_json(port, f"{DATASET_PATH}/freshness", 200, "application/json")
    expected_freshness = {"status": "unknown", "retrieved_at": None, "source_published_at": None}
    require(
        freshness == {"data": expected_freshness, "request_id": freshness_id},
        "synthetic dataset reported incorrect freshness",
    )

    records_path = f"{DATASET_PATH}/records"
    expected = {
        "data": [{"id": "fixture_a", "title_en": "Synthetic A"}],
        "next_cursor": None,
        "metadata": {
            "dataset_id": "synthetic_catalogue",
            "version_id": SYNTHETIC_VERSION,
            "source": detail["data"]["source"],
            "publisher": detail["data"]["publisher"],
            "license": "CC0-1.0",
            "freshness": expected_freshness,
        },
    }
    for path in (records_path, f"{records_path}?version={SYNTHETIC_VERSION}&limit=1"):
        _, body, _ = get_json(port, path, 200, "application/json")
        require(body == expected, f"{path}: unexpected synthetic records or provenance")

    for query, status, code in (
        ("version=private_smoke_probe", 404, "NOT_FOUND"),
        ("version=%00", 400, "INVALID_REQUEST"),
    ):
        path = f"{records_path}?{query}"
        request_id, body, _ = get_json(port, path, status, "application/problem+json")
        require(
            body["code"] == code and body["request_id"] == request_id,
            f"{path}: unexpected records error",
        )
        require("private_smoke_probe" not in json.dumps(body), f"{path}: echoed the supplied version")

    manifest_path = probe_snapshot_metadata(port, expected["metadata"])
    probe_csv_export(port, expected["data"], manifest_path)


def probe_snapshot_metadata(port, provenance):
    manifest_path = f"{DATASET_PATH}/manifest?version={SYNTHETIC_VERSION}"
    schema_path = f"{DATASET_PATH}/schema?version={SYNTHETIC_VERSION}"
    schema, schema_etag = get_revalidated_json(port, schema_path)
    latest_schema, _ = get_revalidated_json(port, f"{DATASET_PATH}/schema")
    require(latest_schema == schema, "current and pinned schema differ")
    fields = [
        {"logical_type": "string", "name": name, "nullable": False}
        for name in ("id", "title_en")
    ]
    canonical_schema = json.dumps({"fields": fields}, sort_keys=True, separators=(",", ":")).encode("utf-8")
    fingerprint = hashlib.sha256(canonical_schema).hexdigest()
    snapshot_identity = {
        "dataset_id": "synthetic_catalogue",
        "version_id": SYNTHETIC_VERSION,
        "schema_fingerprint": fingerprint,
    }
    require(schema == {"data": {**snapshot_identity, "fields": fields}}, "unexpected snapshot schema")

    manifest, manifest_etag = get_revalidated_json(port, manifest_path)
    require(
        manifest == {"data": {
            **snapshot_identity,
            **{name: provenance[name] for name in ("publisher", "source", "license")},
            "retrieved_at": "2026-12-10T09:10:54Z",
            "source_published_at": None,
            "published_at": "2026-12-10T09:10:54Z",
            "transform_revision": "synthetic_identity_v1",
        }},
        "manifest disagreed with the schema or records provenance",
    )
    require(manifest_etag != schema_etag, "manifest and schema reused validators")
    probe_versions(port, manifest["data"], manifest_etag)

    for path, status, code in (
        (f"{DATASET_PATH}/manifest", 400, "INVALID_REQUEST"),
        (f"{DATASET_PATH}/manifest?version=private_manifest_probe", 404, "NOT_FOUND"),
        (f"{DATASET_PATH}/schema?version=%00", 400, "INVALID_REQUEST"),
    ):
        request_id, problem, headers = get_json(
            port, path, status, "application/problem+json", {"If-None-Match": "*"}
        )
        require(problem["request_id"] == request_id and problem["code"] == code, "wrong snapshot error")
        require("private_manifest_probe" not in json.dumps(problem), "problem echoed snapshot selector")
        require("ETag" not in headers and "Link" not in headers, "problem exposed representation headers")
    return manifest_path


def probe_versions(port, manifest, manifest_etag):
    versions_path = f"{DATASET_PATH}/versions"
    page, page_etag = get_revalidated_json(port, versions_path)
    limited_page, _ = get_revalidated_json(port, f"{versions_path}?limit=1")
    require(page == {"data": [manifest], "next_cursor": None}, "versions disagreed with the manifest")
    require(limited_page == page, "valid limit changed the single-version page")
    require(page_etag != manifest_etag, "versions and manifest reused validators")

    for path, status, code in (
        (f"{versions_path}?limit=0", 400, "INVALID_REQUEST"),
        (f"{versions_path}?cursor=probe", 400, "INVALID_REQUEST"),
        ("/v1/datasets/Invalid-ID/versions", 400, "INVALID_REQUEST"),
        ("/v1/datasets/missing/versions", 404, "NOT_FOUND"),
    ):
        request_id, problem, headers = get_json(
            port, path, status, "application/problem+json", {"If-None-Match": "*"}
        )
        require(problem["request_id"] == request_id and problem["code"] == code, f"{path}: wrong error")
        require("ETag" not in headers, f"{path}: problem exposed a validator")


def get_revalidated_json(port, path):
    _, payload, headers = get_response(port, path, 200)
    require(headers.get("Content-Type") == "application/json", f"{path}: expected JSON")
    etag = f'"{hashlib.sha256(payload).hexdigest()}"'
    require(headers.get("ETag") == etag, f"{path}: validator did not match the response body")
    _, body, headers = get_response(port, path, 304, {"If-None-Match": f"W/{etag}"})
    require(body == b"" and headers.get("ETag") == etag, f"{path}: incorrect conditional response")
    return json.loads(payload), etag


def probe_csv_export(port, records, manifest_path):
    discovery = f"{DATASET_PATH}/exports?version={SYNTHETIC_VERSION}"
    request_id, body, _ = get_json(port, discovery, 200, "application/json")
    require(body["request_id"] == request_id and len(body["data"]) == 1, "unexpected export listing")
    export = body["data"][0]
    revision = export["export_revision"]
    require(re.fullmatch(r"[A-Za-z0-9_-]+", revision), "invalid export revision identifier")
    target = f"{DATASET_PATH}/exports/{revision}"
    require(
        export["download_url"] == target and export["dataset_id"] == "synthetic_catalogue"
        and export["version_id"] == SYNTHETIC_VERSION and export["format"] == "csv",
        "export metadata disagreed with the synthetic snapshot",
    )

    alias = f"{DATASET_PATH}/download?format=csv"
    for path in (alias, f"{alias}&version={SYNTHETIC_VERSION}"):
        _, redirect, headers = get_response(port, path, 307, {"Range": "bytes=0-3"})
        require(redirect == b"" and headers.get("Location") == target, "incorrect CSV redirect")
        require(headers.get("X-Export-Revision") == revision, "redirect revision mismatch")
        require(headers.get("X-Dataset-Version") == SYNTHETIC_VERSION, "redirect version mismatch")

    _, payload, headers = get_response(port, target, 200)
    require(headers.get("Content-Type", "").split(";")[0] == "text/csv", "wrong CSV media type")
    require(headers.get("Content-Disposition", "").startswith("attachment; "), "missing CSV attachment")
    require(headers.get("X-Dataset-Version") == SYNTHETIC_VERSION, "CSV version mismatch")
    require(headers.get("X-Export-Revision") == revision, "CSV revision mismatch")
    manifest_link = f'<{manifest_path}>; rel="describedby"'
    require(headers.get("Link") == manifest_link, "CSV provenance link mismatch")
    require(len(payload) == export["size_bytes"], "wrong CSV byte length")
    digest = hashlib.sha256(payload).hexdigest()
    require(digest == export["sha256"], "CSV bytes did not match the advertised hash")
    require(list(csv.DictReader(StringIO(payload.decode("utf-8")))) == records, "CSV rows differed from JSON")
    etag = headers.get("ETag", "")
    require(etag == f'"{digest}"' and revision == f"csv_{digest}", "CSV identity did not match its bytes")

    _, revalidated, headers = get_response(port, target, 304, {"If-None-Match": etag})
    require(revalidated == b"" and headers.get("ETag") == etag, "incorrect CSV revalidation")
    require(headers.get("Link") == manifest_link, "CSV revalidation lost the provenance link")
    _, ranged, headers = get_response(port, target, 200, {"Range": "bytes=0-3", "If-Range": etag})
    require(ranged == payload and "Content-Range" not in headers, "CSV range returned partial data")

    for path in (
        f"{DATASET_PATH}/download",
        f"{alias}&version=private_export_probe",
        f"{DATASET_PATH}/exports/private_export_probe",
    ):
        request_id, problem, headers = get_json(port, path, 404, "application/problem+json")
        require(
            problem["request_id"] == request_id and problem["code"] == "NOT_FOUND",
            "unexpected missing export problem",
        )
        require("private_export_probe" not in json.dumps(problem), "problem echoed export input")
        require("Location" not in headers and "ETag" not in headers, "problem exposed export headers")


def report_probe(port, check, outcomes):
    try:
        check(port)
    except Exception as error:
        outcomes.put(error)
    else:
        outcomes.put(None)


def run(binary, check, *args):
    process = subprocess.Popen([str(binary), "--port", "0", *args], stdout=subprocess.PIPE)
    announcements = Queue()
    reader = Thread(target=lambda: announcements.put(process.stdout.readline(128)), daemon=True)
    checker = None
    try:
        reader.start()
        try:
            line = announcements.get(timeout=STARTUP_TIMEOUT)
        except Empty as error:
            raise SmokeFailure("timed out waiting for the API to announce its listener") from error
        match = re.fullmatch(rb"Listening on http://127[.]0[.]0[.]1:([0-9]{1,5})\r?\n", line)
        require(match is not None, "API did not announce an IPv4 loopback listener")
        port = int(match[1])
        require(1 <= port <= 65535, "API announced an invalid listener port")
        outcomes = Queue()
        checker = Thread(target=report_probe, args=(port, check, outcomes), daemon=True)
        checker.start()
        try:
            failure = outcomes.get(timeout=PROBE_TIMEOUT)
        except Empty as error:
            raise SmokeFailure("timed out waiting for the loopback HTTP probes") from error
        if failure is not None:
            raise failure
    finally:
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=3)
        if reader.ident is not None:
            reader.join(timeout=1)
        if not reader.is_alive():
            process.stdout.close()
        if checker is not None and checker.ident is not None:
            checker.join(timeout=1)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="path to the built rakyatdata-api executable")
    args = parser.parse_args()
    try:
        binary = args.binary.resolve(strict=True)
        probe_startup_usage(binary)
        run(binary, probe)
        run(binary, probe_synthetic_records, "--synthetic-records")
    except (SmokeFailure, OSError, subprocess.SubprocessError) as error:
        print(f"API HTTP smoke test failed: {error}", file=sys.stderr)
        return 1
    print("API HTTP smoke test passed: startup usage, default denials, synthetic versions, records, provenance and CSV export")
    return 0


if __name__ == "__main__":
    sys.exit(main())
