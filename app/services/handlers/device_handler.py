from app.db.async_cassandra import async_execute
from app.models.events import DeviceEvent
from app.core.logging import get_logger
from datetime import datetime
from app.db.redis import increment_device_type

logger = get_logger(__name__)


async def ensure_device_exists(event):
    await async_execute(
        """
        INSERT INTO device_analytics (
            device_id, user_id, device_name, device_type,
            device_os, device_model, ip_address, status,
            event_type, is_authorized, created_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        IF NOT EXISTS
    """,
        (
            event.device_id,
            event.user_id,
            event.device_name,
            event.device_type,
            event.device_os,
            event.device_model,
            event.ip_address,
            event.status,
            event.event_type,
            event.is_authorized,
            event.created_at,
        ),
    )


async def handle_device_event(event_data: dict):
    try:
        event_type = event_data.get("event_type", "")
        user_id = event_data.get("user_id")
        now = datetime.utcnow()
        if not user_id:
            logger.warning(
                "Device event missing user_id", extra={"event_data": event_data}
            )
            return

        event = DeviceEvent(**event_data)

        if event_type == "device.registered":
            await async_execute(
                """
            INSERT INTO device_analytics (
                device_id, user_id, device_name, device_type,
                device_os, device_model, ip_address, status,
                event_type, is_authorized, last_active, created_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
                (
                    event.device_id,
                    event.user_id,
                    event.device_name,
                    event.device_type,
                    event.device_os,
                    event.device_model,
                    event.ip_address,
                    event.status,
                    event.event_type,
                    event.is_authorized,
                    now,
                    event.created_at,
                ),
            )
            increment_device_type(event.device_type)
            await async_execute(
                """
            INSERT INTO platform_metrics_hourly (
                date, hour, total_revenue, total_errors,
                concurrent_streams, active_users, new_signups,
                total_stream_starts, avg_stream_quality, avg_startup_time_ms
                ) VALUES (toDate(now()), %s, 0, 0, 0, 0, 0, 0, 0, 0)
            IF NOT EXISTS
            """,
                (now.hour,),
            )
            logger.info("Device registered", extra={"user_id": user_id})

        elif event_type == "device.removed":
            await ensure_device_exists(event)
            await async_execute(
                """
                UPDATE device_analytics
                SET status = %s, event_type = %s
                WHERE device_id = %s
            """,
                (event.status, event.event_type, event.device_id),
            )
            logger.info("Device removed", extra={"user_id": user_id})

        elif event_type == "device.authorized":
            await ensure_device_exists(event)
            await async_execute(
                """
                UPDATE device_analytics
                SET status = %s, event_type = %s
                WHERE device_id = %s
            """,
                (event.status, event.event_type, event.device_id),
            )
            logger.info("Device authorized", extra={"user_id": user_id})

        elif event_type == "device.deauthorized":
            await ensure_device_exists(event)
            await async_execute(
                """
                UPDATE device_analytics
                SET status = %s, event_type = %s
                WHERE device_id = %s
            """,
                (event.status, event.event_type, event.device_id),
            )
            logger.info("Device deauthorized", extra={"user_id": user_id})

        else:
            logger.warning("Unknown device event", extra={"event_type": event_type})

    except Exception as e:
        logger.error("Error handling device event", extra={"error": str(e)})
