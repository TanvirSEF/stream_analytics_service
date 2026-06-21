import asyncio
import json
import time
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from app.config import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_CONSUMER_GROUP,
    KAFKA_TOPICS,
    KAFKA_DLQ_TOPIC,
)
from app.core.logging import get_logger

logger = get_logger(__name__)

consumer = None
producer = None


async def get_dlq_producer():
    global producer
    if producer is None:
        producer = AIOKafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda x: json.dumps(x).encode("utf-8"),
        )
        await producer.start()
    return producer


async def send_to_dlq(topic: str, event_data: dict, error: str):
    try:
        prod = await get_dlq_producer()
        dlq_message = {
            "original_topic": topic,
            "original_event": event_data,
            "error": str(error),
            "dlq_timestamp": time.time(),
        }
        await prod.send_and_wait(KAFKA_DLQ_TOPIC, dlq_message)
        logger.warning(
            "Event sent to DLQ", extra={"original_topic": topic, "error": str(error)}
        )
    except Exception as e:
        logger.error("Failed to send event to DLQ", extra={"error": str(e)})


async def start_consumer():
    global consumer

    topics = [t.strip() for t in KAFKA_TOPICS.split(",")]

    consumer = AIOKafkaConsumer(
        *topics,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        group_id=KAFKA_CONSUMER_GROUP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda x: json.loads(x.decode("utf-8")),
    )

    while True:
        try:
            await consumer.start()
            logger.info("Kafka consumer connected", extra={"topics": topics})
            break
        except Exception as e:
            logger.warning(
                "Kafka not ready, retrying in 5 seconds", extra={"error": str(e)}
            )
            await asyncio.sleep(5)


async def stop_consumer():
    global consumer, producer
    if consumer:
        await consumer.stop()
        logger.info("Kafka consumer stopped")
    if producer:
        await producer.stop()
        logger.info("Kafka DLQ producer stopped")


async def consume_events():
    await start_consumer()

    try:
        async for message in consumer:
            topic = message.topic
            event_data = message.value

            try:
                await process_event(topic, event_data)
            except Exception as e:
                logger.error(
                    "Event processing failed", extra={"topic": topic, "error": str(e)}
                )
                await send_to_dlq(topic, event_data, str(e))

    except Exception as e:
        logger.error("Kafka consumer error", extra={"error": str(e)})

    finally:
        await stop_consumer()


async def process_event(topic: str, event_data: dict):
    from app.services.analytics_service import handle_event

    try:
        await handle_event(topic, event_data)
    except Exception as e:
        logger.error(
            "Event processing failed", extra={"topic": topic, "error": str(e)}
        )
        await send_to_dlq(topic, event_data, str(e))
