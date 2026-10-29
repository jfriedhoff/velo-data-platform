"""
Fast backfill for the MovingSense generator: generates history in parallel
processes and sends it to Kafka with confluent-kafka (C library, much faster
than kafka-python).

Bikes never interact, so the fleet is split over worker processes (processes,
not threads: Python runs only one thread at a time for this CPU work). Weather
and events belong to the whole city: every worker draws them from the same
seeded random generator, so all workers see exactly the same weather and events.
Only the first worker prints the events.

The workers stay in step: after every simulated minute each worker sends what it
has buffered and waits for the others. Otherwise one worker could be hours of
simulated time ahead of another, and Spark's watermark (3 minutes) would drop the
messages of the slower workers as late.

The simulation itself (fleet, measurements, events, LoRa delays) is the code
from generator.py, so backfill and live data look the same.

You may need to pip install confluent-kafka

Usage:
  python backfill.py                       backfill FAST_BACKFILL_DAYS (7) days up to now, then stop
  python backfill.py --days 1 --workers 4
  python generator.py --fast-backfill      backfill 7 days with this script, then live in generator.py
"""
import argparse
import contextlib
import heapq
import itertools
import json
import os
import threading
import sys
import time
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta, timezone
import multiprocessing as mp

import numpy as np
from confluent_kafka import KafkaException, Producer

import generator as g

DEFAULT_WORKERS = max(1, (os.cpu_count() or 2) - 1)  # leave one core for Kafka & co

KAFKA_CONFIG = {
    "bootstrap.servers": g.KAFKA_SERVERS,
    "linger.ms": 5,  # short: every worker flushes once per simulated minute
    "batch.size": 1024 * 1024,
    "acks": 1,
    "request.timeout.ms": 10000,
    "queue.buffering.max.messages": 1_000_000,
    # same key -> same partition as kafka-python in generator.py (both use
    # Java's murmur2); confluent-kafka's own default would pick other partitions
    "partitioner": "murmur2_random",
}

# Fleet attributes that make up the state of the bikes
FLEET_FIELDS = ["sensors", "x", "y", "heading", "speed",
                "trip_left", "stop_left", "tunnel_left", "tunnel_cool"]


# --- Random generators ------------------------------------------------------------
# generator.py draws everything from its module-level `rng`. In a worker that is
# the worker's own generator (fleet, measurements, LoRa), and it is swapped for
# the shared one while weather or events are drawn.
@contextlib.contextmanager
def using(rng):
    saved, g.rng = g.rng, rng
    try:
        yield
    finally:
        g.rng = saved


class SharedWeather:
    """A generator.Weather that always draws from the shared generator."""

    def __init__(self, weather, shared):
        self.weather, self.shared = weather, shared

    @property
    def v(self):
        return self.weather.v

    def step(self):
        with using(self.shared):
            return self.weather.step()


def new_state(seed=g.SEED):
    """Shared state for a backfill that starts from scratch."""
    shared = np.random.default_rng(seed)
    return {"fleet": None,
            "rng": shared.bit_generator.state,
            "weather": [shared.normal(0, g.WEATHER_TEMP_STD), shared.normal(0, g.WEATHER_PM_STD)],
            "events": []}


# --- Worker: one slice of the fleet -----------------------------------------------
_progress = None  # per worker: number of simulated minutes done
_barrier = None  # all workers wait here after every simulated minute


def _init_worker(progress, barrier):
    global _progress, _barrier
    _progress, _barrier = progress, barrier


def _worker(idx, n_bikes, t_start, t_end, state, fleet_slice):
    seed = None if g.SEED is None else [g.SEED, idx + 1]
    g.rng = np.random.default_rng(seed)  # this worker's own generator
    shared = np.random.default_rng()
    shared.bit_generator.state = state["rng"]

    g.N_VEHICLES = n_bikes  # Fleet only knows its own slice
    fleet = g.Fleet()
    if fleet_slice is not None:
        for f in FLEET_FIELDS:
            setattr(fleet, f, fleet_slice[f])

    # unwrap first: a pool process can be reused for a second task
    g.weather_T = getattr(g.weather_T, "weather", g.weather_T)
    g.weather_pm = getattr(g.weather_pm, "weather", g.weather_pm)
    g.weather_T.v, g.weather_pm.v = state["weather"]
    g.weather_T = SharedWeather(g.weather_T, shared)
    g.weather_pm = SharedWeather(g.weather_pm, shared)
    events = state["events"]

    producer = Producer(KAFKA_CONFIG)
    errors = []

    def on_delivery(err, _msg):
        if err is not None:
            errors.append(err)

    def send(key, msg):
        value = json.dumps(msg).encode("utf-8")
        while True:
            try:
                producer.produce(g.TOPIC, key=key.encode("utf-8"), value=value,
                                 on_delivery=on_delivery)
                return
            except BufferError:  # local queue full: let Kafka catch up
                producer.poll(0.1)

    pending = []  # heap of late messages: (arrival, seq, key, msg)
    seq = itertools.count()
    sent = late = dropped = 0
    out = sys.stdout if idx == 0 else open(os.devnull, "w")  # events printed once
    try:
        with contextlib.redirect_stdout(out):
            t = t_start
            while t < t_end:
                t_next = t + timedelta(minutes=1)
                events = [e for e in events if e.end > t]
                with using(shared):
                    g.maybe_spawn(t, events)

                msgs = g.tick(t, events, fleet)
                fate = g.rng.random(len(msgs))
                for (key, msg), f in zip(msgs, fate):
                    if f < g.DROP_FRACTION:
                        dropped += 1
                    elif f < g.DROP_FRACTION + g.LATE_FRACTION:
                        arrival = t_next + timedelta(minutes=g.rng.uniform(*g.LATE_DELAY_MIN))
                        heapq.heappush(pending, (arrival, next(seq), key, msg))
                        late += 1
                    else:
                        send(key, msg)
                        sent += 1

                while pending and pending[0][0] <= t_next:  # late messages that "arrive" now
                    _, _, key, msg = heapq.heappop(pending)
                    send(key, msg)
                    sent += 1

                # stay in step: this minute is in Kafka before anyone starts the next
                producer.flush()
                if errors:
                    raise RuntimeError(f"Kafka error: {errors[0]!r}")
                t = t_next
                _progress[idx] += 1
                _barrier.wait(timeout=300)

        while pending:  # messages that would arrive after t_end: send them now
            _, _, key, msg = heapq.heappop(pending)
            send(key, msg)
            sent += 1
        producer.flush()
        if errors:
            raise RuntimeError(f"Kafka error: {errors[0]!r}")
    except BaseException:
        _barrier.abort()  # don't leave the other workers waiting forever
        raise

    return {"fleet": {f: getattr(fleet, f) for f in FLEET_FIELDS},
            "rng": shared.bit_generator.state,
            "weather": [g.weather_T.v, g.weather_pm.v],
            "events": events,
            "counts": (sent, late, dropped)}


# --- Run --------------------------------------------------------------------------
def run(t_start, t_end, n_vehicles=g.N_VEHICLES, workers=DEFAULT_WORKERS, state=None):
    """Simulate and send the minutes [t_start, t_end) (UTC, whole minutes).

    state: what a previous run returned, to continue where it stopped (None = new
    fleet, weather and events). Returns the state at t_end plus the message counts:
    {"fleet": {field: array}, "rng", "weather", "events", "counts": (sent, late, dropped)}.
    """
    try:
        Producer(KAFKA_CONFIG).list_topics(timeout=10)  # Producer() alone does not connect
    except KafkaException as exc:
        raise ConnectionError(f"Could not connect to Kafka at {g.KAFKA_SERVERS}: {exc}") from exc

    state = state or new_state()
    workers = max(1, min(workers, n_vehicles))
    slices = np.array_split(np.arange(n_vehicles), workers)
    minutes = int((t_end - t_start).total_seconds() // 60)
    print(f"[backfill] {t_start.astimezone(g.TZ):%d/%m %H:%M} - {t_end.astimezone(g.TZ):%d/%m %H:%M}, "
          f"{n_vehicles:,} bikes over {workers} processes")

    # "spawn" = fresh processes, also on Linux: forked ones would share the open
    # antwerp_cells.npz file of generator.py and read it over each other
    ctx = mp.get_context("spawn")
    progress = ctx.Array("q", workers, lock=False)
    barrier = ctx.Barrier(workers)
    begin = last_print = time.monotonic()
    with ProcessPoolExecutor(workers, mp_context=ctx, initializer=_init_worker,
                             initargs=(progress, barrier)) as pool:
        futures = [
            pool.submit(_worker, k, s.size, t_start, t_end, state,
                        None if state["fleet"] is None
                        else {f: state["fleet"][f][s] for f in FLEET_FIELDS})
            for k, s in enumerate(slices)]
        while not all(fu.done() for fu in futures):
            time.sleep(1)
            if any(fu.done() and fu.exception() for fu in futures):
                break  # result() below raises the error
            if time.monotonic() - last_print >= 30:
                last_print = time.monotonic()
                done = min(progress)
                sim = t_start + timedelta(minutes=done)
                print(f"[backfill] {done / max(minutes, 1):5.1%}  at {sim.astimezone(g.TZ):%d/%m %H:%M}  "
                      f"after {last_print - begin:,.0f} s", flush=True)
        # the worker that failed first, not the others that stopped waiting for it
        errors = [fu.exception() for fu in futures if fu.exception()]
        if errors:
            raise next((e for e in errors if not isinstance(e, threading.BrokenBarrierError)), errors[0])
        results = [fu.result() for fu in futures]

    counts = tuple(int(sum(r["counts"][i] for r in results)) for i in range(3))
    secs = time.monotonic() - begin
    print(f"[backfill] done in {secs:,.0f} s: sent {counts[0]:,}  late {counts[1]:,}  "
          f"dropped {counts[2]:,}  ({counts[0] / max(secs, 1e-9):,.0f} msg/s)")
    first = results[0]  # rng, weather and events are the same in every worker
    return {"fleet": {f: np.concatenate([r["fleet"][f] for r in results]) for f in FLEET_FIELDS},
            "rng": first["rng"], "weather": first["weather"], "events": first["events"],
            "counts": counts}


def main():
    parser = argparse.ArgumentParser(description="MovingSense fast backfill")
    parser.add_argument("--days", type=float, default=g.FAST_BACKFILL_DAYS,
                        help=f"days of history up to now (default {g.FAST_BACKFILL_DAYS})")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS,
                        help=f"number of processes (default {DEFAULT_WORKERS})")
    args = parser.parse_args()
    if args.days <= 0 or args.workers < 1:
        parser.error("--days must be > 0 and --workers >= 1")

    t_end = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    try:
        run(t_end - timedelta(days=args.days), t_end, workers=args.workers)
    except ConnectionError as exc:
        print(exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
