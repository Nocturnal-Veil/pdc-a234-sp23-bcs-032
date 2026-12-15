"""Part-I, version 3: MULTITHREADING (same as data_parallel, but threads).
Usage (from repo root): python pipeline\\threaded.py log.txt"""
import sys, time, json, csv
from collections import Counter
from multiprocessing.pool import ThreadPool
from data_parallel import process_chunk, ROLL


def run(lines, n):
    size = -(-len(lines) // n)
    chunks = [lines[i:i + size] for i in range(0, len(lines), size)]
    start = time.perf_counter()
    with ThreadPool(n) as pool:
        partials = pool.map(process_chunk, chunks)
    ip_count, ip_bytes, buckets = Counter(), Counter(), Counter()
    for c, b, s in partials:
        ip_count.update(c)
        ip_bytes.update(b)
        buckets.update(s)
    elapsed = time.perf_counter() - start
    top_ip, top_n = ip_count.most_common(1)[0]
    return {
        "roll": ROLL,
        "mode": "threaded",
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
        print(f"threads={n}  elapsed={summary['elapsed_seconds']}s")
        if n == 4:
            with open("summary_threaded.json", "w") as out:
                json.dump(summary, out, indent=2)
    with open("results_threaded.csv", "w", newline="") as out:
        w = csv.writer(out)
        w.writerow(["threads", "elapsed_seconds"])
        w.writerows(rows)
    base = rows[0][1]
    for n, t in rows:
        print(f"N={n}  speedup={base / t:.2f}x")