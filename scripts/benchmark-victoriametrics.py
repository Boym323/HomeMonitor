#!/usr/bin/env python3
"""Small synthetic VictoriaMetrics write/query benchmark; no device access."""
import argparse
import json
import resource
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request


def request(url, data=None):
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "text/plain"} if data else {})
    with urllib.request.urlopen(req, timeout=30) as response:
        return response.read()


def percentile(values, p):
    ordered = sorted(values)
    return ordered[min(len(ordered)-1, int((len(ordered)-1)*p))]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:18428")
    parser.add_argument("--minutes", type=int, default=60)
    parser.add_argument("--batch", type=int, default=10000)
    args = parser.parse_args()
    if args.minutes < 1 or args.minutes > 1440 or args.batch < 1 or args.batch > 20000:
        parser.error("minutes must be 1..1440 and batch must be 1..20000")
    base = int(time.time()) - args.minutes*60
    written = 0
    write_latency = []
    batch = []
    for minute in range(args.minutes):
        ts = (base + minute*60)*1000
        for device in range(24):
            for series in range(200):
                value = ((device*17 + series*13 + minute*7) % 10000)/100
                batch.append(f'hm_bench_value{{device="synthetic-{device:02d}",series="{series:03d}"}} {value} {ts+device}')
                if len(batch) >= args.batch:
                    payload = ("\n".join(batch)+"\n").encode()
                    start=time.perf_counter(); request(args.url+"/api/v1/import/prometheus",payload); write_latency.append(time.perf_counter()-start)
                    written += len(batch); batch.clear()
    if batch:
        payload=("\n".join(batch)+"\n").encode(); start=time.perf_counter(); request(args.url+"/api/v1/import/prometheus",payload); write_latency.append(time.perf_counter()-start); written+=len(batch)
    query_lat=[]
    query="sum(avg_over_time(hm_bench_value[5m]))"
    for _ in range(10):
        params=urllib.parse.urlencode({"query":query,"start":base,"end":base+args.minutes*60,"step":"5m"})
        start=time.perf_counter(); request(args.url+"/api/v1/query_range?"+params); query_lat.append(time.perf_counter()-start)
    usage=resource.getrusage(resource.RUSAGE_SELF)
    print(json.dumps({"synthetic":True,"devices":24,"series_per_device":200,"minutes":args.minutes,"samples":written,"write_batches":len(write_latency),"write_latency_s":{"p50":statistics.median(write_latency),"p95":percentile(write_latency,.95)},"query_latency_s":{"p50":statistics.median(query_lat),"p95":percentile(query_lat,.95)},"benchmark_process_max_rss_kib":usage.ru_maxrss,"benchmark_client_cpu_s":usage.ru_utime+usage.ru_stime},sort_keys=True))


if __name__ == "__main__":
    try: main()
    except urllib.error.URLError as exc: raise SystemExit(f"VictoriaMetrics request failed: {exc.reason}")
