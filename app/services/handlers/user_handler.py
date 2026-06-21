from app.db.async_cassandra import async_execute
from app.db.redis import get_redis_client
from app.core.logging import get_logger
from datetime import datetime

logger = get_logger(__name__)


async def handle_user_event(event_data: dict):
    try:
        event_type = event_data.get("event_type", "")
        user_id = event_data.get("user_id")
        device_type = event_data.get("device_type")

        if not user_id:
            logger.warning(
                "User event missing user_id", extra={"event_data": event_data}
            )
            return

        client = get_redis_client()
        now = datetime.utcnow()

        if event_type == "user.registered":
            await async_execute(
                """
                INSERT INTO user_analytics_daily (
                    user_id, date, total_watch_time_seconds,
                    session_count, content_viewed_count,
                    live_watch_time_seconds, vod_watch_time_seconds
                ) VALUES (%s, toDate(now()), 0, 0, 0, 0, 0)
                IF NOT EXISTS
            """,
                (user_id,),
            )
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
            await async_execute(
                """
                UPDATE platform_metrics_hourly
                SET new_signups = new_signups + 1
                WHERE date = toDate(now()) AND hour = %s
            """,
                (now.hour,),
            )
            logger.info("New user registered", extra={"user_id": user_id})

        elif event_type == "user.logged_in":
            await async_execute(
                """
                INSERT INTO user_analytics_daily (
                    user_id, date, total_watch_time_seconds,
                    session_count, content_viewed_count,
                    live_watch_time_seconds, vod_watch_time_seconds
                ) VALUES (%s, toDate(now()), 0, 0, 0, 0, 0)
                IF NOT EXISTS
            """,
                (user_id,),
            )
            await async_execute(
                """
                UPDATE user_analytics_daily
                SET session_count = session_count + 1
                WHERE user_id = %s AND date = toDate(now())
            """,
                (user_id,),
            )
            if device_type:
                await async_execute(
                    """
                    UPDATE user_analytics_daily
                    SET preferred_device = %s
                    WHERE user_id = %s AND date = toDate(now())
                """,
                    (device_type, user_id),
                )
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
            await async_execute(
                """
                UPDATE platform_metrics_hourly
                SET active_users = active_users + 1
                WHERE date = toDate(now()) AND hour = %s
            """,
                (now.hour,),
            )
            client.incr("analytics:active_users")
            logger.info("User logged in", extra={"user_id": user_id})

        elif event_type == "user.logged_out":
            await async_execute(
                """
                INSERT INTO user_analytics_daily (
                    user_id, date, total_watch_time_seconds,
                    session_count, content_viewed_count,
                    live_watch_time_seconds, vod_watch_time_seconds
                ) VALUES (%s, toDate(now()), 0, 0, 0, 0, 0)
                IF NOT EXISTS
            """,
                (user_id,),
            )
            await async_execute(
                """
                UPDATE user_analytics_daily
                SET last_logout_time = %s
                WHERE user_id = %s AND date = toDate(now())
            """,
                (datetime.utcnow(), user_id),
            )
            client.decr("analytics:active_users")
            logger.info("User logged out", extra={"user_id": user_id})

        elif event_type == "user.profile_created":
            logger.info("User profile created", extra={"user_id": user_id})

        elif event_type == "user.profile_updated":
            logger.info("User profile updated", extra={"user_id": user_id})

        elif event_type == "user.password_changed":
            logger.info("User password changed", extra={"user_id": user_id})

        else:
            logger.warning("Unknown user event", extra={"event_type": event_type})

    except Exception as e:
        logger.error("Error handling user event", extra={"error": str(e)})
