from app.db.async_cassandra import async_execute
from app.db.redis import (
    increment_active_streams,
    decrement_active_streams,
    increment_trending_content,
    increment_geo_viewer,
    track_stream_quality,
    track_startup_time,
)
from app.models.events import StreamEvent
from app.config import QUALITY_MAP
from app.core.logging import get_logger

logger = get_logger(__name__)


async def handle_stream_event(event_data: dict):
    try:
        event = StreamEvent(**event_data)
        await async_execute(
            """
            INSERT INTO stream_events(
                event_id, user_id, content_id, content_type,
                event_type, device_type, device_os, country,
                city, quality, bitrate, buffer_count,
                buffer_duration_ms, event_time
                ) VALUES(
                %s, %s, %s, %s,
                %s, %s, %s, %s,
                %s, %s, %s, %s,
                %s, %s)
                """,
            (
                event.event_id,
                event.user_id,
                event.content_id,
                event.content_type,
                event.event_type,
                event.device_type,
                event.device_os,
                event.country,
                event.city,
                event.quality,
                event.bitrate,
                event.buffer_count,
                event.buffer_duration_ms,
                event.event_time,
            ),
        )

        if event.event_type == "stream.started":
            increment_active_streams()
            increment_trending_content(event.content_id)

            quality_score = QUALITY_MAP.get(event.quality.lower(), 2.5)
            track_stream_quality(quality_score)

            if event.buffer_duration_ms > 0:
                track_startup_time(float(event.buffer_duration_ms))

            await async_execute(
                """
            INSERT INTO platform_metrics_hourly (
                date, hour, total_revenue, total_errors,
                concurrent_streams, active_users, new_signups,
                total_stream_starts, avg_stream_quality, avg_startup_time_ms
            ) VALUES (toDate(now()), %s, 0, 0, 0, 0, 0, 0, 0, 0)
            IF NOT EXISTS
            """,
                (event.event_time.hour,),
            )
            await async_execute(
                """
            UPDATE platform_metrics_hourly
                SET total_stream_starts = total_stream_starts + 1,
                concurrent_streams = concurrent_streams + 1
            WHERE date = toDate(now()) AND hour = %s
            """,
                (event.event_time.hour,),
            )

            if event.country:
                increment_geo_viewer(event.country, event.city or "")

            logger.info(
                "Stream started",
                extra={
                    "user_id": str(event.user_id),
                    "content_id": event.content_id,
                    "quality": event.quality,
                    "country": event.country,
                },
            )

        elif event.event_type == "stream.ended":
            decrement_active_streams()
            await async_execute(
                """
            INSERT INTO user_analytics_daily (
                user_id, date, total_watch_time_seconds,
                session_count, content_viewed_count,
                live_watch_time_seconds, vod_watch_time_seconds
            ) VALUES (%s, toDate(now()), 0, 0, 0, 0, 0)
            IF NOT EXISTS
            """,
                (event.user_id,),
            )
            watch_seconds = event.buffer_duration_ms // 1000
            await async_execute(
                """
            UPDATE user_analytics_daily
                SET total_watch_time_seconds = total_watch_time_seconds + %s,
                content_viewed_count = content_viewed_count + 1
            WHERE user_id = %s AND date = toDate(now())
            """,
                (watch_seconds, event.user_id),
            )

            await async_execute(
                """
            INSERT INTO content_analytics_daily (
                content_id, date, view_count, unique_viewers,
                total_watch_time_seconds, completion_count,
                avg_watch_percentage, top_country
            ) VALUES (%s, toDate(now()), 0, 0, 0, 0, 0, '')
            IF NOT EXISTS
            """,
                (event.content_id,),
            )
            await async_execute(
                """
            UPDATE content_analytics_daily
            SET view_count = view_count + 1,
            total_watch_time_seconds = total_watch_time_seconds + %s
            WHERE content_id = %s AND date = toDate(now())
            """,
                (watch_seconds, event.content_id),
            )

            if event.content_type == "live":
                await async_execute(
                    """
                UPDATE user_analytics_daily
                    SET live_watch_time_seconds = live_watch_time_seconds + %s
                WHERE user_id = %s AND date = toDate(now())
                """,
                    (watch_seconds, event.user_id),
                )
            elif event.content_type == "vod":
                await async_execute(
                    """
                UPDATE user_analytics_daily
                    SET vod_watch_time_seconds = vod_watch_time_seconds + %s
                WHERE user_id = %s AND date = toDate(now())
                """,
                    (watch_seconds, event.user_id),
                )

            if event.country and event.city:
                from datetime import datetime

                today = datetime.utcnow().date()
                await async_execute(
                    """
                    INSERT INTO geographic_metrics_daily (
                        date, country, city, viewer_count,
                        stream_count, total_watch_time_seconds
                    ) VALUES (%s, %s, %s, 0, 0, 0)
                    IF NOT EXISTS
                """,
                    (today, event.country, event.city),
                )
                await async_execute(
                    """
                    UPDATE geographic_metrics_daily
                    SET stream_count = stream_count + 1,
                        total_watch_time_seconds = total_watch_time_seconds + %s
                    WHERE date = %s AND country = %s AND city = %s
                """,
                    (watch_seconds, today, event.country, event.city),
                )

            logger.info(
                "Stream ended",
                extra={
                    "user_id": str(event.user_id),
                    "content_id": event.content_id,
                    "watch_seconds": watch_seconds,
                },
            )

        elif event.event_type == "stream.heartbeat":
            increment_active_streams()
            logger.debug(
                "Stream heartbeat",
                extra={"user_id": str(event.user_id), "content_id": event.content_id},
            )

    except Exception as e:
        logger.error("Error handling stream event", extra={"error": str(e)})
