#!/usr/bin/env python3
"""Exercise the built synthetic RakyatData API over real loopback HTTP."""

import argparse
import http.client
import json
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


def get_json(port, path, status, media_type, extra_headers=None):
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=HTTP_TIMEOUT)
    try:
        headers = {"X-Request-ID": CALLER_REQUEST_ID}
        if extra_headers:
            headers.update(extra_headers)
        connection.request("GET", path, headers=headers)
        with connection.getresponse() as response:
            require(response.status == status, f"{path}: expected {status}, got {response.status}")
            require(response.getheader("Content-Type") == media_type, f"{path}: unexpected content type")
            require(response.getheader("Cache-Control") == "no-store", f"{path}: expected no-store")
            request_ids = response.headers.get_all("X-Request-ID", [])
            require(
                len(request_ids) == 1 and request_ids[0].strip() and request_ids[0] != CALLER_REQUEST_ID,
                f"{path}: expected one generated request ID",
            )
            body = response.read(MAX_BODY_BYTES + 1)
            require(len(body) <= MAX_BODY_BYTES, f"{path}: response body exceeded the smoke bound")
            try:
                data = json.loads(body)
            except (UnicodeError, ValueError) as error:
                raise SmokeFailure(f"{path}: response body is not JSON") from error
            return request_ids[0], data, response.headers
    except (OSError, http.client.HTTPException) as error:
        raise SmokeFailure(f"{path}: local HTTP request failed: {error}") from error
    finally:
        connection.close()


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
        ("records", {"If-None-Match": "*"}),
        ("exports?version=synthetic_snapshot", {"If-None-Match": "*"}),
        ("download?format=csv", {"Range": "bytes=0-3", "If-Range": '"synthetic"'}),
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
        run(binary, probe)
        run(binary, probe_synthetic_records, "--synthetic-records")
    except (SmokeFailure, OSError, subprocess.SubprocessError) as error:
        print(f"API HTTP smoke test failed: {error}", file=sys.stderr)
        return 1
    print("API HTTP smoke test passed: default denials and opt-in synthetic records")
    return 0


if __name__ == "__main__":
    sys.exit(main())
