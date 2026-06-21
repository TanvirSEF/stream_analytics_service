from app.db.async_cassandra import async_execute
from app.models.events import CDNMetrics
from app.core.logging import get_logger

logger = get_logger(__name__)


async def handle_cdn_event(event_data: dict):
    try:
        event_type = event_data.get("event_type", "")

        if event_type == "cdn.metrics":
            event = CDNMetrics(**event_data)

            cache_hit_ratio = 0.0
            if event.request_count > 0:
                cache_hit_ratio = event.cache_hits / event.request_count

            await async_execute(
                """
                INSERT INTO cdn_metrics (
                    edge_location, timestamp, bytes_transferred,
                    request_count, cache_hits, cache_misses,
                    cache_hit_ratio, avg_latency_ms
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
                (
                    event.edge_location,
                    event.timestamp,
                    event.bytes_transferred,
                    event.request_count,
                    event.cache_hits,
                    event.cache_misses,
                    cache_hit_ratio,
                    event.avg_latency_ms,
                ),
            )

            logger.info(
                "CDN metrics stored",
                extra={
                    "edge_location": event.edge_location,
                    "request_count": event.request_count,
                    "cache_hit_ratio": cache_hit_ratio,
                },
            )

        elif event_type == "cdn.health":
            logger.info("CDN health event received", extra={"event_data": event_data})

        else:
            logger.info("Unknown CDN event", extra={"event_type": event_type})

    except Exception as e:
        logger.error("Error handling CDN event", extra={"error": str(e)})
