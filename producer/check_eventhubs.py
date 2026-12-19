"""Pre-flight check for the Azure Event Hubs (Kafka) connection.

Run before starting the pipeline:
    docker compose run --rm --no-deps --entrypoint python producer check_eventhubs.py

Checks: settings in .env -> network + authentication -> both event hubs exist ->
send + receive one test message (on the output hub, so training data stays clean).
"""
import os
import sys
import time
import uuid

import certifi
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from dotenv import load_dotenv

from kafka_settings import resolve_kafka_settings

OK, FAIL = "  [OK]  ", "  [FAIL]"


def fail(msg, hints=()):
    print(f"{FAIL} {msg}")
    for h in hints:
        print(f"         - {h}")
    sys.exit(1)


def main():
    load_dotenv(os.getenv("ENV_FILE", "../.env"))
    print("Azure Event Hubs pre-flight check\n")

    # 1. Settings
    try:
        k = resolve_kafka_settings(os.environ)
    except ValueError as e:
        fail(str(e))
    if not k["event_hubs"]:
        fail("No Event Hubs credentials found in .env",
             ["Set EVENTHUBS_SAS_KEY (and EVENTHUBS_NAMESPACE) in .env"])
    print(f"{OK} Settings: {k['bootstrap_servers']}  topics: {k['topic']} -> {k['output_topic']}"
          f"  compression: {k['compression']}")

    base = {
        "bootstrap.servers": k["bootstrap_servers"],
        "security.protocol": "SASL_SSL",
        "sasl.mechanism": "PLAIN",
        "sasl.username": k["username"],
        "sasl.password": k["password"],
        "ssl.ca.location": certifi.where(),
        "request.timeout.ms": 60000,
    }

    # 2. Network + auth + topics (metadata request)
    consumer = Consumer({**base, "group.id": "preflight-check", "enable.auto.commit": False})
    try:
        md = consumer.list_topics(timeout=30)
    except Exception as e:  # noqa: BLE001
        fail(f"Could not connect/authenticate: {e}", [
            "Key wrong or regenerated? Copy the Primary key again from Shared access policies",
            "Namespace Networking set to 'Selected networks'? Add your public IP",
            "Is outbound port 9093 blocked by your network/VPN/college Wi-Fi?",
            "Namespace must be Standard tier or higher (Basic has no Kafka endpoint)",
        ])
    print(f"{OK} Connected and authenticated ({len(md.brokers)} broker endpoint(s))")

    for name in (k["topic"], k["output_topic"]):
        t = md.topics.get(name)
        if t is None or t.error is not None:
            fail(f"Event hub '{name}' not found in the namespace",
                 [f"Existing event hubs: {sorted(md.topics)}",
                  "Create it in the portal (Entities > Event Hubs > + Event Hub)"])
        print(f"{OK} Event hub '{name}' exists with {len(t.partitions)} partitions")

    lo_hi = [consumer.get_watermark_offsets(TopicPartition(k["topic"], p), timeout=30)
             for p in md.topics[k["topic"]].partitions]
    print(f"{OK} '{k['topic']}' currently holds {sum(h - l for l, h in lo_hi)} messages")

    # 3. Send + receive one message on the OUTPUT hub (not the training data)
    test_id = f"preflight-{uuid.uuid4()}"
    p = Producer({**base, "compression.type": k["compression"]})
    delivered = {}
    p.produce(k["output_topic"], key=test_id, value=b'{"preflight": true}',
              callback=lambda err, msg: delivered.update(err=err, msg=msg))
    p.flush(30)
    if not delivered or delivered["err"] is not None:
        fail(f"Sending failed: {delivered.get('err', 'timed out')}",
             ["The policy needs the 'Send' claim (RootManageSharedAccessKey has it)",
              "If KAFKA_COMPRESSION=gzip on a Standard namespace, set it to none"])
    msg = delivered["msg"]
    print(f"{OK} Sent test message to '{k['output_topic']}' (partition {msg.partition()}, offset {msg.offset()})")

    tp = TopicPartition(k["output_topic"], msg.partition(), msg.offset())
    consumer.assign([tp])
    deadline, got = time.time() + 30, False
    while time.time() < deadline and not got:
        m = consumer.poll(1.0)
        if m is None:
            continue
        if m.error() and m.error().code() != KafkaError._PARTITION_EOF:
            fail(f"Receiving failed: {m.error()}", ["The policy needs the 'Listen' claim"])
        got = m.error() is None and m.key() == test_id.encode()
    consumer.close()
    if not got:
        fail("Sent message was not read back within 30s")
    print(f"{OK} Read the test message back\n\nAll checks passed - Event Hubs is ready.")


if __name__ == "__main__":
    main()
