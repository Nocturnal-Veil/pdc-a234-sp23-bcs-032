"""Part-I, version 1: DATA parallelism.
Usage (from repo root): python pipeline\\data_parallel.py log.txt
Runs N = 1, 2, 4, 8 workers. Writes results.csv and summary_data_parallel.json."""
import sys, re, json, time, csv
from collections import Counter
from multiprocessing import Pool

ROLL = "SP23-BCS-032"
PATTERN = re.compile(r'^(\S+) - - \[[^\]]+\] "[A-Z]+ \S+ \S+" (\d{3}) (\d+)$')


def parse(line):
    """Stage 1: raw line -> {ip, status, bytes}, or None if malformed."""
    m = PATTERN.match(line.strip())
    if not m:
        return None
    return {"ip": m.group(1), "status": int(m.group(2)), "bytes": int(m.group(3))}


def bucket(status):
    """Stage 2: status -> 2xx/3xx/4xx/5xx, or None if out of range."""
    if 200 <= status < 300: return "2xx"
    if 300 <= status < 400: return "3xx"
    if 400 <= status < 500: return "4xx"
    if 500 <= status < 600: return "5xx"
    return None


def process_chunk(lines):
    """Full Parse -> Filter -> Aggregate on one chunk."""
    ip_count, ip_bytes, buckets = Counter(), Counter(), Counter()
    for line in lines:
        rec = parse(line)
        if rec is None:
            continue
        b = bucket(rec["status"])
        if b is None:
            continue
        ip_count[rec["ip"]] += 1
        ip_bytes[rec["ip"]] += rec["bytes"]
        buckets[b] += 1
    return ip_count, ip_bytes, buckets


def run(lines, n):
    size = -(-len(lines) // n)  # ceiling division
    chunks = [lines[i:i + size] for i in range(0, len(lines), size)]
    start = time.perf_counter()
    with Pool(n) as pool:
        partials = pool.map(process_chunk, chunks)
    ip_count, ip_bytes, buckets = Counter(), Counter(), Counter()
    for c, b, s in partials:  # merge on root
        ip_count.update(c)
        ip_bytes.update(b)
        buckets.update(s)
    elapsed = time.perf_counter() - start
    top_ip, top_n = ip_count.most_common(1)[0]
    return {
        "roll": ROLL,
        "mode": "data_parallel",
        "num_workers": n,
        "elapsed_seconds": round(elapsed, 2),
        "total_lines": len(lines),
        "status_counts": {k: buckets.get(k, 0) for k in ("2xx", "3xx", "4xx", "5xx")},
        "top_ip": top_ip,
        "top_ip_requests": top_n,
    }


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "log.txt"
    with open(path) as f:
        lines = f.read().splitlines()
    rows = []
    for n in (1, 2, 4, 8):
        summary = run(lines, n)
        rows.append((n, summary["elapsed_seconds"]))
        print(f"workers={n}  elapsed={summary['elapsed_seconds']}s")
        if n == 4:
            with open("summary_data_parallel.json", "w") as out:
                json.dump(summary, out, indent=2)
    with open("results.csv", "w", newline="") as out:
        w = csv.writer(out)
        w.writerow(["workers", "elapsed_seconds"])
        w.writerows(rows)
    base = rows[0][1]
    for n, t in rows:
        print(f"N={n}  speedup={base / t:.2f}x")