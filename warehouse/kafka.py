import threading

from confluent_kafka import Producer, Consumer, TopicPartition

from warehouse import config


def producer():
    return Producer({"bootstrap.servers": config.BROKERS, "enable.idempotence": True,
                     "acks": "all", "delivery.timeout.ms": 15000})


def publish(client, topic, key, value):
    result = []
    done = threading.Event()

    def delivered(error, message):
        result.append((error, message))
        done.set()

    client.produce(topic, key=key, value=value, on_delivery=delivered)
    # poll invokes callbacks; a positive response means the broker acknowledged the record.
    for _ in range(170):
        client.poll(0.1)
        if done.is_set():
            break
    if not result:
        raise TimeoutError("Kafka delivery confirmation timed out")
    error, message = result[0]
    if error:
        raise RuntimeError(str(error))
    return {"topic": message.topic(), "partition": message.partition(), "offset": message.offset()}


def observer():
    return Consumer({"bootstrap.servers": config.BROKERS, "group.id": config.GROUP,
                     "enable.auto.commit": False, "enable.auto.offset.store": False,
                     "allow.auto.create.topics": False})


def lag(client):
    # No subscribe/assign: this observer never joins the processing group.
    partitions = [TopicPartition(config.TOPIC, i) for i in range(config.PARTITIONS)]
    committed = client.committed(partitions, timeout=3)
    result = []
    for part in committed:
        low, high = client.get_watermark_offsets(part, timeout=3, cached=False)
        offset = max(low, part.offset) if part.offset >= 0 else low
        result.append({"partition": part.partition, "head": high, "committed": offset,
                       "lag": max(0, high - offset)})
    return result
