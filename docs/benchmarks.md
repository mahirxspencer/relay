# Benchmarks

Three runs per configuration on the development machine, reported as medians
with observed ranges. The variance is real and large; any single point value from
this machine should be distrusted, including mine.

## Environment

| | |
| --- | --- |
| OS | Windows 11 |
| CPU | 8 logical cores |
| Python | 3.14.7 |
| Storage | local NVMe, SQLite WAL, `synchronous=NORMAL` |
| Sender | stdlib `urllib`, one connection per request |
| Receiver | `http.server.ThreadingHTTPServer` on loopback, listen backlog 512 |

## Queue only: the important measurement

```bash
python scripts/bench_queue.py --events 2000 --workers 1,2,4,8,16,50 --poll-ms 5
```

An in-process sender returns `200` immediately, so this measures claim + ack
transactions and index maintenance — the queue itself, not the network.

Three runs, 2,000 events each, batch 8:

| Workers | Run 1 | Run 2 | Run 3 | Median | Range |
| --- | --- | --- | --- | --- | --- |
| 1 | 245/s | 1,506/s | 681/s | 681/s | 245–1,506/s |
| 2 | 975/s | 1,555/s | 1,318/s | 1,318/s | 975–1,555/s |
| 4 | 1,388/s | 1,065/s | 1,338/s | 1,338/s | 1,065–1,388/s |
| 8 | 1,033/s | 769/s | 835/s | 835/s | 769–1,033/s |
| 16 | 318/s | 770/s | 701/s | 701/s | 318–770/s |
| 50 | 123/s | 285/s | 156/s | 156/s | 123–285/s |

Every row delivered 2,000/2,000 with exactly 2,000 attempts.

**A handful of workers is fastest; more is worse.** Two to four workers won every
run. By sixteen the median is half of the two-to-four figure; at fifty it is an
eighth. Every claim and every ack is a write transaction, SQLite serializes
writers, and beyond a handful of threads the workers spend their time queueing
for the write lock instead of doing work.

The one-worker column is the noisiest (245–1,506/s) and is systematically behind
two to four workers: a single worker serializes "claim a batch, deliver it, ack
each row", with nothing to overlap while a transaction commits. Concurrency of
two to four pipelines that without yet contending.

Consequences:

- The operational advice is the opposite of the intuitive one: **two to four
  worker processes per node**, not one and certainly not fifty.
- This is why the Postgres `SKIP LOCKED` path in [DESIGN.md](DESIGN.md) is the
  next step: `SKIP LOCKED` lets N workers claim disjoint batches concurrently
  instead of serializing on one writer.

### Two harness effects that look like queue effects

Both of these were wrong in earlier versions of this document, and both are worth
knowing if you re-run anything here.

1. **Idle polling is load.** Sleeping 1 ms between empty claims produced roughly
   half these rates, because an idle poll takes the same write lock as a real
   claim. The shipped default is `RELAY_POLL_MS=200`; these sweeps use 5 ms.
2. **A test receiver needs a listen backlog.** `socketserver.TCPServer` defaults
   `request_queue_size` to 5. With fifty workers opening a connection per
   delivery, that dropped connection attempts, which appeared as 1,013 attempts
   for 1,000 deliveries and a one-second p95. It was the receiver, not Relay. With
   a 512 backlog, every run below reports exactly 1,000 attempts.

### Batch size

Not measured systematically. One run at batch 64 / 8 workers gave 742/s against a
batch-8 median of 835/s — inside the noise of the table above, so no claim is
made either way.

## End to end over real HTTP

```bash
python scripts/load_test.py --events 1000 --workers 8 --batch 8
```

Three runs each, 1,000 events:

| Workers | Rate | p95 | Attempts |
| --- | --- | --- | --- |
| 8 × 8 | 224/s (219–280) | 4–17 ms | 1,000 every run |
| 50 × 8 | 70/s (51–99) | 12 ms–1.6 s | 1,000 every run |

Sample output from the 8-worker configuration:

```
workers         8 threads x 8 per batch
enqueue         0.54s  (1,866/s)
drain           4.47s  (224 deliveries/s)
delivered       1000 / 1000
attempts        1000
receiver got    1000
http p50/p95    2ms / 17ms
result          ok
```

224/s here versus a 1,338/s queue-only median at four workers is the cost of the
HTTP path: a fresh TCP connection per delivery to a Python threaded server, with
no keep-alive pool. The receiver is part of that bottleneck, not just Relay.

Fifty workers is both slower and less predictable (51–99/s, p95 up to 1.6 s),
which is the same convoy effect the sweep shows, now with sockets in the loop.

## Correctness under load

`tests/test_contention.py` asserts, after draining 1,000 events with 16 workers:

- `delivered == 1000`, `pending == 0`, `inflight == 0`, `dead == 0`
- `SUM(attempt_count) == 1000` — exactly one claim per delivery
- `attempts_total == 1000` — one recorded attempt per delivery
- the sender saw 1,000 distinct delivery ids

The default run takes a few seconds. The same assertions run again at 50
workers over 1,000 events, in a `slow`-marked test: that is the configuration
where the convoy lives, and its runtime varies several-fold (5–13 s on this
machine), so it is kept out of the default suite and CI runs it as its own step
(`pytest -m slow`). `scripts/bench_queue.py` asserts the same property at 50
workers over 2,000 events as part of the throughput sweep.

## What is not measured

- **Sustained load.** These are 2,000- and 1,000-event bursts. No soak test, no
  memory growth curve, no run at millions of rows.
- **WAN latency.** Loopback only. A 100 ms receiver would dominate everything.
- **Multiple worker processes.** The sweeps use threads in one process, which
  exercises locking across independent connections but not multi-process
  scheduling. The crash test does use a real second process.
- **Recovery time after a crash.** The crash test asserts correctness, not how
  long WAL recovery takes.
- **Comparison to any other system.** No Redis/SQS/Postgres baseline was run, so
  no relative claim is made.
- **Effect of backlog size on claim latency.** The index behaviour is asserted
  structurally (`EXPLAIN QUERY PLAN` in `tests/test_store_claim.py`), not as a
  latency curve against a 100k-row backlog.
- **Batch size**, as noted above.

## Reproducing

```bash
pip install -e ".[dev]"
python scripts/bench_queue.py --events 2000 --workers 1,2,4,8,16,50 --poll-ms 5
python scripts/load_test.py --events 1000 --workers 8 --batch 8
pytest tests/test_contention.py -q -s            # 16 workers
pytest tests/test_contention.py -q -s -m slow    # 50 workers
```

Both scripts exit non-zero if any delivery is lost or duplicated, so they double
as smoke tests under load. Run them a few times before believing a number.
