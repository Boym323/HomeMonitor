#!/usr/bin/env python3
"""Verify gauge rollups and counter resets on an isolated vmsingle instance."""

import argparse
import json
import math
import os
import re
import time
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen


def local_origin(raw: str) -> str:
    parsed = urlsplit(raw)
    if parsed.scheme != "http" or parsed.username or parsed.password or parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        raise ValueError("VictoriaMetrics URL must be a plain local HTTP origin")
    if parsed.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise ValueError("synthetic aggregation test is restricted to loopback")
    return raw.rstrip("/")


def request(base: str, path: str, query: dict[str, str] | None = None, body: bytes | None = None) -> bytes:
    url = base + path
    if query:
        url += "?" + urlencode(query)
    headers = {"Content-Type": "text/plain; version=0.0.4"} if body else {}
    with urlopen(Request(url, data=body, headers=headers), timeout=5) as response:
        data = response.read(2 << 20)
        if response.status < 200 or response.status >= 300:
            raise RuntimeError(f"VictoriaMetrics returned HTTP {response.status}")
        return data


def parse_exported_points(data: bytes, device: str) -> list[tuple[int, float]]:
    points = []
    for line in data.splitlines():
        if not line:
            continue
        record = json.loads(line)
        if record.get("metric", {}).get("device") != device:
            continue
        timestamps = record.get("timestamps")
        values = record.get("values")
        if not isinstance(timestamps, list) or not isinstance(values, list) or len(timestamps) != len(values):
            raise ValueError("VictoriaMetrics export returned mismatched values and timestamps")
        for timestamp, value in zip(timestamps, values, strict=True):
            if type(timestamp) is not int:
                raise ValueError("VictoriaMetrics export returned an invalid timestamp")
            numeric_value = float(value)
            if not math.isfinite(numeric_value):
                raise ValueError("VictoriaMetrics export returned a non-finite value")
            points.append((timestamp, numeric_value))
    return points


def exported_points(base: str, metric: str, device: str) -> list[tuple[int, float]]:
    data = request(base, "/api/v1/export", {"match[]": metric, "extra_label": f"device={device}"})
    return parse_exported_points(data, device)


def exported_values(base: str, metric: str, device: str) -> list[float]:
    return [value for _, value in exported_points(base, metric, device)]


def close(actual: float, expected: float) -> bool:
    return math.isclose(actual, expected, rel_tol=1e-9, abs_tol=1e-9)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default=os.environ.get("HOMEMONITOR_VICTORIA_URL", "http://127.0.0.1:8428"))
    parser.add_argument("--interval", default="5m", help="interval used by the loaded stream aggregation config")
    parser.add_argument("--wait-seconds", type=int, default=600)
    args = parser.parse_args()
    if not re.fullmatch(r"[1-9][0-9]*(ms|s|m|h)", args.interval) or not 1 <= args.wait_seconds <= 600:
        parser.error("interval or wait-seconds is outside the allowed range")
    base = local_origin(args.url)
    suffix = f"{os.getpid():x}{time.time_ns() & 0xFFFFFF:x}"
    device = "synthetic-" + suffix
    gauge = "homemonitor_test_gauge_" + suffix
    counter = "homemonitor_test_counter_total_" + suffix

    base_timestamp = int(time.time() * 1000) - 5000
    gauge_replayed_at = base_timestamp
    counter_replayed_at = base_timestamp + 1100
    samples = [
        (gauge, "gauge", 10, gauge_replayed_at),
        # Simulate a queue retry after an ambiguous acknowledgement: same
        # series, value, and original timestamp are sent again.
        (gauge, "gauge", 10, gauge_replayed_at),
        (gauge, "gauge", 20, base_timestamp + 100),
        (gauge, "gauge", 5, base_timestamp + 200),
        (gauge, "gauge", 15, base_timestamp + 300),
        (counter, "counter", 100, base_timestamp + 1000),
        (counter, "counter", 110, counter_replayed_at),
        (counter, "counter", 110, counter_replayed_at),
        (counter, "counter", 5, base_timestamp + 1200),
        (counter, "counter", 8, base_timestamp + 1300),
    ]
    for metric, kind, value, timestamp in samples:
        line = f'{metric}{{device="{device}",homemonitor_kind="{kind}"}} {value} {timestamp}\n'
        request(base, "/api/v1/import/prometheus", body=line.encode())

    outputs = {
        "minimum": gauge + f":{args.interval}_min",
        "maximum": gauge + f":{args.interval}_max",
        "sum": gauge + f":{args.interval}_sum_samples",
        "count": gauge + f":{args.interval}_count_samples",
        "counter_delta": counter + f":{args.interval}_increase_prometheus",
    }
    expected = {"minimum": 5, "maximum": 20, "sum": 60, "count": 5, "counter_delta": 18}
    deadline = time.monotonic() + args.wait_seconds
    observed = {}
    while time.monotonic() < deadline:
        observed = {name: exported_values(base, metric, device) for name, metric in outputs.items()}
        if all(observed[name] for name in outputs):
            break
        time.sleep(1)
    errors = []
    for name, wanted in expected.items():
        values = observed.get(name, [])
        actual = sum(values) if name in ("sum", "count", "counter_delta") else (min(values) if name == "minimum" and values else max(values) if values else math.nan)
        if not close(actual, wanted):
            errors.append(f"{name}: expected {wanted}, got {values}")
    raw_gauge = exported_points(base, gauge, device)
    raw_counter = exported_points(base, counter, device)
    expected_gauge = sorted([
        (base_timestamp, 10.0), (base_timestamp, 10.0),
        (base_timestamp + 100, 20.0), (base_timestamp + 200, 5.0), (base_timestamp + 300, 15.0),
    ])
    expected_counter = sorted([
        (base_timestamp + 1000, 100.0),
        (counter_replayed_at, 110.0), (counter_replayed_at, 110.0),
        (base_timestamp + 1200, 5.0), (base_timestamp + 1300, 8.0),
    ])
    if sorted(raw_gauge) != expected_gauge or sorted(raw_counter) != expected_counter:
        errors.append(f"raw samples were not kept: gauge={raw_gauge} counter={raw_counter}")
    if errors:
        raise SystemExit("stream aggregation check failed: " + "; ".join(errors))
    print(json.dumps({"status": "pass", "device": device, "outputs": observed}, sort_keys=True))


if __name__ == "__main__":
    main()
