"""Study RCS delivery with SQLite, a fake provider, and optional local Kafka."""
from argparse import ArgumentParser
from collections import defaultdict
from contextlib import closing
from json import dumps, loads
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import uuid4
import re
import sqlite3

SEND = "send-requested"
RECEIPT = "receipt-received"
STATUS_RANK = {"ACCEPTED": 1, "DELIVERED": 2, "READ": 3}


class SimulatedCrash(Exception):
    """The fake provider accepted a send before the local transaction recorded it."""


class MemoryLog:
    """A deterministic log with offsets, useful for the zero-dependency lab."""

    def __init__(self):
        self.records = defaultdict(list)
        self.offsets = defaultdict(int)

    def send(self, topic, key, payload):
        self.records[topic].append((key, payload))

    def consume_until(self, topic, group, handler, done):
        bucket = (topic, group)
        while not done():
            index = self.offsets[bucket]
            if index >= len(self.records[topic]):
                raise RuntimeError(f"Log ended before {group} completed.")
            _, payload = self.records[topic][index]
            handler(payload)
            self.offsets[bucket] += 1

    def close(self):
        return


class LocalKafka:
    """Use an isolated topic prefix and manual commits on a loopback broker."""

    def __init__(self, bootstrap):
        if not re.fullmatch(r"(?:127\.0\.0\.1|localhost):[0-9]{1,5}", bootstrap):
            raise ValueError("Use a dedicated Kafka lab broker on localhost.")
        try:
            from kafka import KafkaConsumer, KafkaProducer
            from kafka.admin import KafkaAdminClient, NewTopic
        except ImportError as error:
            raise RuntimeError("Install kafka-python==2.3.0 for Kafka mode.") from error
        self.consumer_class = KafkaConsumer
        self.bootstrap = bootstrap
        self.prefix = "rcs-study-" + uuid4().hex[:10]
        with closing(KafkaAdminClient(bootstrap_servers=bootstrap)) as admin:
            admin.create_topics([
                NewTopic(self.name(topic), num_partitions=3, replication_factor=1)
                for topic in (SEND, RECEIPT)
            ])
        self.producer = KafkaProducer(bootstrap_servers=bootstrap, acks="all", enable_idempotence=True)
        self.admin_class = KafkaAdminClient

    def name(self, name):
        return self.prefix + "-" + name

    def send(self, topic, key, payload):
        self.producer.send(
            self.name(topic), key=key.encode(), value=dumps(payload).encode()
        ).get(timeout=15)

    def consume_until(self, topic, group, handler, done):
        consumer = self.consumer_class(
            self.name(topic), bootstrap_servers=self.bootstrap,
            group_id=self.name(group), enable_auto_commit=False,
            auto_offset_reset="earliest", max_poll_records=1,
        )
        try:
            deadline = monotonic() + 30
            while not done():
                if monotonic() >= deadline:
                    raise RuntimeError(f"Timed out waiting for {group}.")
                for messages in consumer.poll(timeout_ms=500, max_records=1).values():
                    for message in messages:
                        handler(loads(message.value))
                        # The handler committed its durable state. A crash above
                        # leaves this position uncommitted for redelivery.
                        consumer.commit()
        finally:
            consumer.close(autocommit=False)

    def close(self):
        self.producer.close()
        with closing(self.admin_class(bootstrap_servers=self.bootstrap)) as admin:
            admin.delete_topics([self.name(SEND), self.name(RECEIPT)])


SCHEMA = """
CREATE TABLE send(
    send_id TEXT PRIMARY KEY,
    recipient TEXT NOT NULL UNIQUE,
    capable INTEGER NOT NULL,
    state TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0,
    retry_at INTEGER,
    provider_id TEXT UNIQUE,
    delivered INTEGER NOT NULL DEFAULT 0,
    read INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE outbox(
    event_id TEXT PRIMARY KEY,
    topic TEXT NOT NULL,
    message_key TEXT NOT NULL,
    payload TEXT NOT NULL,
    published INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE inbox(event_id TEXT PRIMARY KEY);
"""


def simulate(db, provider_db, log):
    db.executescript(SCHEMA)
    provider_db.execute("CREATE TABLE accepted(send_id TEXT PRIMARY KEY, provider_id TEXT UNIQUE)")
    provider_db.commit()

    def outbox(event_id, topic, key, payload):
        db.execute("INSERT OR IGNORE INTO outbox VALUES(?, ?, ?, ?, 0)",
                   (event_id, topic, key, dumps(payload)))

    def publish_pending():
        pending = db.execute(
            "SELECT event_id, topic, message_key, payload FROM outbox WHERE NOT published ORDER BY rowid"
        ).fetchall()
        for event_id, topic, key, payload in pending:
            log.send(topic, key, loads(payload))
            with db:
                db.execute("UPDATE outbox SET published = 1 WHERE event_id = ?", (event_id,))

    with db:
        for send_id, recipient, capable in (("send-1", "demo-a", 1), ("send-2", "demo-b", 1), ("send-3", "demo-c", 0)):
            db.execute("INSERT INTO send(send_id, recipient, capable, state) VALUES(?, ?, ?, 'QUEUED')",
                       (send_id, recipient, capable))
            outbox("request-" + send_id, SEND, recipient, {"send_id": send_id})
    publish_pending()

    def accept_once(send_id):
        provider_id = "provider-" + send_id
        with provider_db:
            provider_db.execute("INSERT OR IGNORE INTO accepted VALUES(?, ?)", (send_id, provider_id))
        return provider_id

    crashed = False

    def handle_send(event):
        nonlocal crashed
        send_id = event["send_id"]
        state, capable, attempt = db.execute(
            "SELECT state, capable, attempt FROM send WHERE send_id = ?", (send_id,)
        ).fetchone()
        if state != "QUEUED":
            return
        if not capable:
            with db:
                db.execute("UPDATE send SET state = 'SKIPPED_NON_RCS' WHERE send_id = ?", (send_id,))
            return
        if send_id == "send-2" and attempt == 0:
            # The fake provider gave a known pre-accept rejection. The delay
            # is modeled by an explicit scheduler tick below.
            with db:
                db.execute("UPDATE send SET state = 'RETRY_WAIT', retry_at = 1 WHERE send_id = ?", (send_id,))
            return
        provider_id = accept_once(send_id)
        if send_id == "send-1" and not crashed:
            crashed = True
            raise SimulatedCrash()
        with db:
            db.execute("UPDATE send SET state = 'ACCEPTED', provider_id = ? WHERE send_id = ?",
                       (provider_id, send_id))

    def queue_processed():
        return db.execute("SELECT COUNT(*) FROM send WHERE state = 'QUEUED'").fetchone()[0] == 0

    try:
        log.consume_until(SEND, "send-worker", handle_send, queue_processed)
    except SimulatedCrash:
        log.consume_until(SEND, "send-worker", handle_send, queue_processed)
    assert crashed
    assert provider_db.execute("SELECT COUNT(*) FROM accepted WHERE send_id = 'send-1'").fetchone()[0] == 1
    print("Crash after provider acceptance: redelivery resolved with the same provider idempotency key.")

    with db:
        due = db.execute(
            "SELECT send_id, recipient FROM send WHERE state = 'RETRY_WAIT' AND retry_at <= ?", (1,)
        ).fetchall()
        assert due == [("send-2", "demo-b")]
        for send_id, recipient in due:
            db.execute("UPDATE send SET state = 'QUEUED', attempt = attempt + 1, retry_at = NULL WHERE send_id = ?",
                       (send_id,))
            outbox("retry-1-" + send_id, SEND, recipient, {"send_id": send_id})
    publish_pending()
    log.consume_until(SEND, "send-worker", handle_send, queue_processed)
    assert provider_db.execute("SELECT COUNT(*) FROM accepted").fetchone()[0] == 2
    print("Known pre-accept rejection retried once. The non-capable recipient was skipped.")

    # Webhook ingress acknowledges only after this durable transaction.
    for event_id, kind in (("e-1", "READ"), ("e-1", "READ"), ("e-2", "DELIVERED")):
        with db:
            outbox(event_id, RECEIPT, "provider-send-1",
                   {"event_id": event_id, "provider_id": "provider-send-1", "kind": kind})
    publish_pending()
    # Also simulate a relay replay after the broker accepted its publish.
    log.send(RECEIPT, "provider-send-1", {"event_id": "e-1", "provider_id": "provider-send-1", "kind": "READ"})
    processed = 0

    def handle_receipt(event):
        nonlocal processed
        with db:
            fresh = db.execute("INSERT OR IGNORE INTO inbox VALUES(?)", (event["event_id"],)).rowcount
            if fresh:
                current, delivered, read = db.execute(
                    "SELECT state, delivered, read FROM send WHERE provider_id = ?", (event["provider_id"],)
                ).fetchone()
                kind = event["kind"]
                state = kind if STATUS_RANK[kind] >= STATUS_RANK[current] else current
                db.execute("UPDATE send SET state = ?, delivered = ?, read = ? WHERE provider_id = ?",
                           (state, delivered or kind == "DELIVERED", read or kind == "READ", event["provider_id"]))
        processed += 1

    log.consume_until(RECEIPT, "receipt-worker", handle_receipt, lambda: processed == 3)
    assert db.execute("SELECT COUNT(*) FROM inbox").fetchone()[0] == 2
    assert db.execute("SELECT state, delivered, read FROM send WHERE send_id = 'send-1'").fetchone() == ("READ", 1, 1)
    print("Duplicate receipt ignored. A late delivery receipt filled its fact without undoing READ.")
    print("Final states: READ=1, ACCEPTED=1, SKIPPED_NON_RCS=1.")


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", help="Optional dedicated Kafka broker, e.g. 127.0.0.1:9092")
    args = parser.parse_args()
    log = LocalKafka(args.bootstrap) if args.bootstrap else MemoryLog()
    try:
        with TemporaryDirectory(prefix="rcs-study-") as directory:
            root = Path(directory)
            with closing(sqlite3.connect(root / "delivery.db")) as db:
                with closing(sqlite3.connect(root / "fake-provider.db")) as provider_db:
                    simulate(db, provider_db, log)
    finally:
        log.close()


if __name__ == "__main__":
    main()
