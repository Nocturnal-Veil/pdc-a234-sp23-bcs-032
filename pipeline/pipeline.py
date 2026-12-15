"""Part-I, version 2: TASK / PIPELINE parallelism.
Three concurrent processes connected by queues:
Parse -> Filter -> Aggregate.
Usage (from repo root): python pipeline\\pipeline.py log.txt"""
import sys, time, json
from collections import Counter
from multiprocessing import Process, Queue
from data_parallel import parse, bucket, process_chunk, ROLL

CHUNK = 5000


def parse_stage(path, q_out):
    """Stage 1: read file, parse lines into (ip, status, bytes) records."""
    total = 0
    batch = []

    def flush():
        recs = []
        for line in batch:
            r = parse(line)
            recs.append(None if r is None else (r["ip"], r["status"], r["bytes"]))
        q_out.put(recs)

    with open(path) as f:
        for line in f:
            batch.append(line)
            total += 1
            if len(batch) == CHUNK:
                flush()
                batch.clear()
    if batch:
        flush()
    q_out.put(("END", total))


def filter_stage(q_in, q_out):
    """Stage 2: drop malformed records, bucket status codes."""
    while True:
        item = q_in.get()
        if isinstance(item, tuple):  # end marker
            q_out.put(item)
            return
        out = []
        for r in item:
            if r is None:
                continue
            b = bucket(r[1])
            if b is None:
                continue
            out.append((r[0], b, r[2]))
        q_out.put(out)


def aggregate_stage(q_in, q_result):
    """Stage 3: per-IP counts/bytes and per-bucket counts."""
    ip_count, ip_bytes, buckets = Counter(), Counter(), Counter()
    while True:
        item = q_in.get()
        if isinstance(item, tuple):
            q_result.put((ip_count, ip_bytes, buckets, item[1]))
            return
        for ip, b, nbytes in item:
            ip_count[ip] += 1
            ip_bytes[ip] += nbytes
            buckets[b] += 1


if __name__ == "__main__":
    path = sys.argv[1] if len(sys.argv) > 1 else "log.txt"

    # Single-process baseline (includes file read, same as pipeline)
    t0 = time.perf_counter()
    with open(path) as f:
        lines = f.read().splitlines()
    process_chunk(lines)
    base = time.perf_counter() - t0
    n = len(lines)

    # Pipeline run
    q1, q2, qr = Queue(maxsize=20), Queue(maxsize=20), Queue()
    procs = [
        Process(target=parse_stage, args=(path, q1)),
        Process(target=filter_stage, args=(q1, q2)),
        Process(target=aggregate_stage, args=(q2, qr)),
    ]
    t0 = time.perf_counter()
    for p in procs:
        p.start()
    ip_count, ip_bytes, buckets, total = qr.get()
    elapsed = time.perf_counter() - t0
    for p in procs:
        p.join()

    top_ip, top_n = ip_count.most_common(1)[0]
    summary = {
        "roll": ROLL,
        "mode": "pipeline",
        "num_workers": 3,
        "elapsed_seconds": round(elapsed, 2),
        "total_lines": total,
        "status_counts": {k: buckets.get(k, 0) for k in ("2xx", "3xx", "4xx", "5xx")},
        "top_ip": top_ip,
        "top_ip_requests": top_n,
    }
    with open("summary_pipeline.json", "w") as out:
        json.dump(summary, out, indent=2)

    pipe_tp = total / elapsed
    base_tp = n / base
    msg = (f"baseline:  {base:.2f}s  {base_tp:,.0f} lines/s\n"
           f"pipeline:  {elapsed:.2f}s  {pipe_tp:,.0f} lines/s")
    print(msg)
    with open("throughput.txt", "w") as out:
        out.write(msg + "\n")