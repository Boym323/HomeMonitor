#!/usr/bin/env python3
"""Compare VictoriaMetrics counter continuity across a bounded sample gap."""

import argparse
from datetime import datetime, timezone
import json
import math
import os
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


INTERVAL_SECONDS = 10
GAP_SECONDS = 32


class _NoRedirectHandler(HTTPRedirectHandler):
    def redirect_request(self, request, response, code, message, headers, new_url):
        return None


def local_origin(raw: str) -> str:
    parsed = urlsplit(raw)
    if parsed.scheme != "http" or parsed.username or parsed.password or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("URL must be a plain local HTTP origin")
    if parsed.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise ValueError("synthetic staleness test is restricted to loopback")
    return raw.rstrip("/")


def request(base: str, path: str, query: dict[str, str] | None = None, body: bytes | None = None) -> bytes:
    url = base + path
    if query:
        url += "?" + urlencode(query)
    headers = {"Content-Type": "text/plain; version=0.0.4"} if body else {}
    opener = build_opener(ProxyHandler({}), _NoRedirectHandler())
    with opener.open(Request(url, data=body, headers=headers), timeout=5) as response:
        data = response.read((2 << 20) + 1)
        if len(data) > 2 << 20:
            raise RuntimeError("VictoriaMetrics response exceeds 2 MiB")
        if response.status < 200 or response.status >= 300:
            raise RuntimeError(f"VictoriaMetrics returned HTTP {response.status}")
        return data


def parse_export(data: bytes, metric: str, run_id: str) -> dict[str, list[tuple[int, float]]]:
    parsed: dict[str, list[tuple[int, float]]] = {}
    for line in data.splitlines():
        if not line:
            continue
        record = json.loads(line)
        labels = record.get("metric", {})
        if labels.get("__name__") != metric or labels.get("run_id") != run_id:
            continue
        probe = labels.get("probe")
        timestamps, values = record.get("timestamps"), record.get("values")
        if probe not in ("default", "extended") or not isinstance(timestamps, list) or not isinstance(values, list) or len(timestamps) != len(values):
            raise ValueError("VictoriaMetrics returned an invalid counter export")
        points = []
        for timestamp, value in zip(timestamps, values, strict=True):
            numeric = float(value)
            if type(timestamp) is not int or not math.isfinite(numeric):
                raise ValueError("VictoriaMetrics returned a non-numeric counter point")
            points.append((timestamp, numeric))
        parsed[probe] = points
    return parsed


def check_last_increases(points: dict[str, list[tuple[int, float]]]) -> dict[str, float]:
    result = {}
    for probe, expected in (("default", 0.0), ("extended", 10.0)):
        if probe not in points or not points[probe]:
            raise ValueError(f"missing {probe} counter rollup")
        actual = max(points[probe], key=lambda point: point[0])[1]
        if not math.isclose(actual, expected, rel_tol=1e-9, abs_tol=1e-9):
            raise ValueError(f"{probe} last increase expected {expected}, got {actual}")
        result[probe] = actual
    return result


def wait_for_next_window() -> None:
    now = time.time()
    target = (int(now) // INTERVAL_SECONDS + 1) * INTERVAL_SECONDS + 1
    while time.time() < target:
        time.sleep(min(0.25, max(0.001, target - time.time())))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", required=True, help="explicit loopback origin of an isolated VictoriaMetrics instance")
    parser.add_argument("--confirm-disposable-vm", action="store_true", help="confirm synthetic writes are safe")
    args = parser.parse_args()
    if not args.confirm_disposable_vm:
        parser.error("--confirm-disposable-vm is required because this check writes synthetic samples")
    try:
        base = local_origin(args.url)
    except ValueError as exc:
        parser.error(str(exc))

    run_id = f"{os.getpid():x}{time.time_ns() & 0xFFFFFF:x}"
    metric = "homemonitor_staleness_probe_total"

    def write(probe: str, value: int) -> None:
        line = f'{metric}{{probe="{probe}",run_id="{run_id}"}} {value}\n'.encode()
        request(base, "/api/v1/import/prometheus", body=line)

    wait_for_next_window()
    for probe in ("default", "extended"):
        write(probe, 100)
    time.sleep(1)
    for probe in ("default", "extended"):
        write(probe, 110)
    time.sleep(GAP_SECONDS)
    for probe in ("default", "extended"):
        write(probe, 120)
    time.sleep(INTERVAL_SECONDS + 2)

    output_metric = metric + ":10s_by_probe_run_id_increase_prometheus"
    raw = request(base, "/api/v1/export", {"match[]": output_metric})
    records = parse_export(raw, output_metric, run_id)
    last = check_last_increases(records)
    now = datetime.now(timezone.utc).isoformat()
    print(json.dumps({
        "status": "pass",
        "observed_at": now,
        "fixture": {"interval_seconds": INTERVAL_SECONDS, "gap_seconds": GAP_SECONDS, "counter_values": [100, 110, 120]},
        "last_increase_prometheus": last,
        "rollup_points": {probe: len(points) for probe, points in records.items()},
        "interpretation": "extended staleness preserves the counter delta across this bounded gap; default staleness does not",
    }, sort_keys=True))


if __name__ == "__main__":
    main()
