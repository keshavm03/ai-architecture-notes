"""Practice data-serving boundaries with synthetic events and a local SQLite database."""
from argparse import ArgumentParser
from collections import Counter
from contextlib import closing
from hashlib import blake2b
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import sqlite3

SCHEMA = """
CREATE TABLE events(
    event_id TEXT PRIMARY KEY,
    tenant TEXT NOT NULL,
    entity TEXT NOT NULL,
    occurred_ms INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK(kind IN ('accepted','delivered','read'))
);
CREATE TABLE outbox(
    position INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE REFERENCES events(event_id)
);
CREATE TABLE processed_events(event_id TEXT PRIMARY KEY);
CREATE TABLE ordered_projection(
    row_key BLOB PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    occurred_ms INTEGER NOT NULL,
    kind TEXT NOT NULL
);
CREATE TABLE analytics_facts(
    event_id TEXT PRIMARY KEY,
    occurred_ms INTEGER NOT NULL,
    kind TEXT NOT NULL
);
"""

DEMO = [
    ("event-1", "tenant-a", "order-1", 1700000000000, "accepted"),
    ("event-3", "tenant-a", "order-1", 1700000002500, "read"),
    ("event-4", "tenant-a", "order-10", 1700000000400, "accepted"),
    ("event-2", "tenant-a", "order-1", 1700000001500, "delivered"),
    ("event-5", "tenant-b", "order-1", 1700000003000, "delivered"),
]


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def prefix(tenant, entity):
    if not tenant or not entity or "|" in tenant or "|" in entity:
        raise ValueError("Use nonempty identifiers without the row-key delimiter.")
    return f"{tenant}|{entity}|".encode("ascii")


def prefix_end(key):
    """First possible byte string strictly above every key starting with key."""
    data = bytearray(key)
    while data and data[-1] == 255:
        data.pop()
    if not data:
        raise ValueError("No finite exclusive upper bound for this prefix.")
    data[-1] += 1
    return bytes(data)


def row_key(tenant, entity, timestamp_ms, event_id):
    if not 0 <= timestamp_ms < 10**13:
        raise ValueError("Timestamp is outside this lab's fixed-width key format.")
    return prefix(tenant, entity) + f"{timestamp_ms:013d}|{event_id}".encode("ascii")


def admit(conn, event):
    with conn:
        written = conn.execute("INSERT INTO events VALUES (?, ?, ?, ?, ?) ON CONFLICT(event_id) DO NOTHING", event).rowcount
        if written:
            conn.execute("INSERT INTO outbox(event_id) VALUES (?)", (event[0],))
        else:
            existing = conn.execute("SELECT * FROM events WHERE event_id=?", (event[0],)).fetchone()
            if existing != event:
                raise ValueError("An event ID was reused with different data.")


def project(conn, event_id):
    """Apply one event to two local projections, with replay-safe identity."""
    with conn:
        event = conn.execute("SELECT * FROM events WHERE event_id=?", (event_id,)).fetchone()
        if event is None:
            raise LookupError("Source event is missing.")
        if not conn.execute(
            "INSERT INTO processed_events VALUES (?) ON CONFLICT(event_id) DO NOTHING", (event_id,)
        ).rowcount:
            return
        _, tenant, entity, occurred_ms, kind = event
        conn.execute("INSERT INTO ordered_projection VALUES (?, ?, ?, ?)",
                     (row_key(tenant, entity, occurred_ms, event_id), event_id, occurred_ms, kind))
        conn.execute("INSERT INTO analytics_facts VALUES (?, ?, ?)", (event_id, occurred_ms, kind))


def timeline(conn, authenticated_tenant, entity):
    start = prefix(authenticated_tenant, entity)
    return conn.execute(
        "SELECT event_id, occurred_ms, kind FROM ordered_projection "
        "WHERE row_key >= ? AND row_key < ? ORDER BY row_key",
        (start, prefix_end(start)),
    ).fetchall()


def pipeline():
    with TemporaryDirectory(prefix="data-study-") as root:
        with closing(sqlite3.connect(Path(root) / "demo.sqlite")) as conn:
            conn.execute("PRAGMA foreign_keys = ON")
            conn.executescript(SCHEMA)
            for event in DEMO + [DEMO[0]]:
                admit(conn, event)
            try:
                admit(conn, (*DEMO[0][:-1], "read"))
            except ValueError:
                pass
            else:
                raise RuntimeError("A conflicting duplicate payload was admitted.")

            pending = conn.execute("SELECT event_id FROM outbox ORDER BY position").fetchall()
            for (event_id,) in pending + [pending[0]]:
                project(conn, event_id)
            rows = timeline(conn, "tenant-a", "order-1")
            require([r[2] for r in rows] == ["accepted", "delivered", "read"],
                    "Entity prefix, tenant scope, or event-time order failed.")
            other = timeline(conn, "tenant-b", "order-1")
            require(len(other) == 1 and other[0][0] == "event-5", "Tenant isolation failed.")
            totals = dict(conn.execute("SELECT kind, COUNT(*) FROM analytics_facts GROUP BY kind"))
            require(totals == {"accepted": 2, "delivered": 2, "read": 1}, "Replay inflated the analytics count.")
            require(len(pending) == len(DEMO), "Source duplicate produced a second outbox event.")
            print("Timeline: accepted -> delivered -> read")
            print(f"Analytics: {json.dumps(totals, sort_keys=True)}")
            print("Verified tenant isolation, range bounds, late event ordering, and replay safety.")


def row_keys():
    events = [(f"event-{number:04d}", 1700000000000 + number) for number in range(1024)]
    one_prefix = Counter()
    salted = Counter()
    for event_id, timestamp in events:
        natural = row_key("tenant-a", "hot-entity", timestamp, event_id)
        one_prefix[natural.split(b"|", 2)[1]] += 1
        bucket = int.from_bytes(blake2b(event_id.encode(), digest_size=2).digest(), "big") % 16
        salted[bucket] += 1
    require(len(one_prefix) == 1 and len(salted) == 16, "Bucket exercise did not use every bucket.")
    require(sum(salted.values()) == 1024 and max(salted.values()) < 100, "Unexpected bucket distribution.")
    print(f"Single entity prefix: {max(one_prefix.values())} writes on one logical prefix.")
    print(f"16 event-ID buckets: largest bucket has {max(salted.values())} writes.")
    print("An entity timeline now reads and merges up to 16 bucket ranges.")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("exercise", choices=("pipeline", "row-keys", "all"))
    option = parser.parse_args().exercise
    if option in ("pipeline", "all"):
        pipeline()
    if option in ("row-keys", "all"):
        row_keys()


if __name__ == "__main__":
    main()
