"""Kafka side of the lab: produce, consume, verify, in-sync.

Every message is "<run>:<number>", so verify can tell lost messages from repeated ones.
"""
import argparse
import json
import os
import signal
import sys
import time
from collections import Counter

from confluent_kafka import (Consumer, KafkaException, Producer, TopicCollection,
                             TopicPartition)
from confluent_kafka.admin import AdminClient

BOOTSTRAP = os.environ.get("BOOTSTRAP", "lab-kafka-bootstrap:9092")
ORDERS, PROCESSED, GROUP = "orders", "orders-processed", "order-workers"
BATCH = 20


def producer():
    # Idempotence implies acks=all: a write counts only once the in-sync replicas have it.
    return Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True})


def produce(run, count, rate):
    """Send count messages and report how many Kafka confirmed."""
    result = {"sent": count, "acked": 0, "failed": 0, "slowest_ack_s": 0.0}
    client = producer()

    def on_delivery(sent_at):
        def callback(error, _message):
            result["failed" if error else "acked"] += 1
            result["slowest_ack_s"] = max(result["slowest_ack_s"],
                                          round(time.monotonic() - sent_at, 1))
        return callback

    start = time.monotonic()
    for number in range(count):
        client.produce(ORDERS, key=str(number), value=f"{run}:{number}",
                       on_delivery=on_delivery(time.monotonic()))
        client.poll(0)
        if rate:
            time.sleep(max(0, start + (number + 1) / rate - time.monotonic()))
    client.flush()
    print(json.dumps(result))
    return 0 if result["acked"] == count else 1


def consume(work_seconds):
    """Process orders. Offsets are committed after the work, so a crash repeats work."""
    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)  # finish the batch when scaled down
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP,
                         "enable.auto.commit": False, "auto.offset.reset": "earliest",
                         "session.timeout.ms": 10000})
    consumer.subscribe([ORDERS])
    output = producer()
    while not stopping:
        messages = consumer.consume(BATCH, timeout=1)
        errors = []
        done = 0
        for message in messages:
            if message.error():
                print(message.error())
                continue
            time.sleep(work_seconds)
            output.produce(PROCESSED, key=message.key(), value=message.value(),
                           on_delivery=lambda error, _: errors.append(error) if error else None)
            output.poll(0)
            done += 1
        if not done:
            continue
        if output.flush(120) or errors:
            sys.exit(f"results not confirmed, exiting without a commit: {errors[:1]}")
        try:
            consumer.commit(asynchronous=False)
        except KafkaException as error:
            # For example a rebalance took the partition away: someone repeats the batch.
            print(f"commit failed: {error}")
    consumer.close()


def partitions(client, topic):
    return [TopicPartition(topic, number)
            for number in client.list_topics(topic, timeout=30).topics[topic].partitions]


def group_lag(client):
    lag = 0
    for part in client.committed(partitions(client, ORDERS), timeout=30):
        low, high = client.get_watermark_offsets(part, timeout=30)
        lag += high - (part.offset if part.offset >= 0 else low)
    return lag


def read_numbers(topic, run):
    """Read a whole topic up to its current end and return this run's message numbers."""
    reader = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": "verifier",
                       "enable.auto.commit": False})
    ends = {}
    for part in partitions(reader, topic):
        low, high = reader.get_watermark_offsets(part, timeout=30)
        if high > low:
            ends[part.partition] = high
    reader.assign([TopicPartition(topic, number, 0) for number in ends])
    numbers, position = [], dict.fromkeys(ends, 0)
    deadline = time.monotonic() + 120
    while any(position[p] < end for p, end in ends.items()):
        if time.monotonic() > deadline:
            raise SystemExit(f"timed out reading {topic}")
        for message in reader.consume(500, timeout=1):
            if message.error():
                continue
            position[message.partition()] = message.offset() + 1
            name, number = message.value().decode().rsplit(":", 1)
            if name == run:
                numbers.append(int(number))
    reader.close()
    return numbers


def compare(count, stored, processed):
    """Return what was lost and what was repeated."""
    expected, times = set(range(count)), Counter(processed)
    return {"expected": count,
            "lost_in_kafka": len(expected - set(stored)),
            "never_processed": len(expected - set(processed)),
            "processed_twice_or_more": sum(1 for seen in times.values() if seen > 1)}


def verify(run, count, timeout):
    client = Consumer({"bootstrap.servers": BOOTSTRAP, "group.id": GROUP,
                       "enable.auto.commit": False})
    deadline = time.monotonic() + timeout
    while (lag := group_lag(client)) > 0:
        if time.monotonic() > deadline:
            print(f"consumer lag is still {lag} after {timeout}s")
            return 1
        time.sleep(2)
    client.close()
    result = compare(count, read_numbers(ORDERS, run), read_numbers(PROCESSED, run))
    print(json.dumps(result))
    return 1 if result["lost_in_kafka"] or result["never_processed"] else 0


def in_sync(replicas, timeout):
    """Wait until every partition has all its replicas in sync again."""
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    topics = [ORDERS, PROCESSED]
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        try:
            found = admin.describe_topics(TopicCollection(topics), request_timeout=10)
            counts = [len(part.isr) for future in found.values()
                      for part in future.result().partitions]
            if min(counts) >= replicas:
                print(json.dumps({"in_sync_after_s": round(time.monotonic() - start)}))
                return 0
        except KafkaException as error:
            print(error)
        time.sleep(2)
    print("replicas are still out of sync")
    return 1


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    command = commands.add_parser("produce")
    command.add_argument("run")
    command.add_argument("count", type=int)
    command.add_argument("--rate", type=float, default=0, help="messages a second, 0 = no limit")
    command = commands.add_parser("consume")
    command.add_argument("--work-seconds", type=float, default=0.05)
    command = commands.add_parser("verify")
    command.add_argument("run")
    command.add_argument("count", type=int)
    command.add_argument("--timeout", type=int, default=300)
    command = commands.add_parser("in-sync")
    command.add_argument("--replicas", type=int, default=3)
    command.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args()
    if args.command == "produce":
        return produce(args.run, args.count, args.rate)
    if args.command == "consume":
        return consume(args.work_seconds)
    if args.command == "verify":
        return verify(args.run, args.count, args.timeout)
    return in_sync(args.replicas, args.timeout)


if __name__ == "__main__":
    sys.exit(main())
