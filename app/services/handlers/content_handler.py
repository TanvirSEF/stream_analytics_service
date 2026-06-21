from app.db.async_cassandra import async_execute
from app.db.redis import increment_trending_content
from app.core.logging import get_logger
from datetime import datetime
from uuid import UUID

logger = get_logger(__name__)


async def handle_content_event(event_data: dict):
    try:
        event_type = event_data.get("event_type", "")
        content_id = event_data.get("content_id")
        user_id = event_data.get("user_id")

        if not content_id:
            logger.warning(
                "Content event missing content_id", extra={"event_data": event_data}
            )
            return

        if event_type == "content.viewed":
            genre = event_data.get("genre")
            content_type = event_data.get("content_type", "vod")
            watch_percentage = event_data.get("watch_percentage", 0.0)
            country = event_data.get("country", "")

            now = datetime.utcnow()
            today = now.date()

            await async_execute(
                """
                INSERT INTO content_analytics_daily (
                    content_id, date, view_count, unique_viewers,
                    total_watch_time_seconds, completion_count,
                    avg_watch_percentage, top_country
                ) VALUES (%s, %s, 0, 0, 0, 0, 0, '')
                IF NOT EXISTS
            """,
                (content_id, today),
            )

            await async_execute(
                """
                UPDATE content_analytics_daily
                SET view_count = view_count + 1
                WHERE content_id = %s AND date = %s
            """,
                (content_id, today),
            )

            if user_id:
                try:
                    user_uuid = UUID(str(user_id))
                    await async_execute(
                        """
                        UPDATE user_analytics_daily
                        SET content_viewed_count = content_viewed_count + 1
                        WHERE user_id = %s AND date = %s
                    """,
                        (user_uuid, today),
                    )
                except (ValueError, TypeError):
                    pass

            increment_trending_content(str(content_id))

            if genre:
                from app.db.redis import increment_genre_count

                increment_genre_count(genre)
                if user_id:
                    try:
                        user_uuid = UUID(str(user_id))
                        await async_execute(
                            """
                            UPDATE user_analytics_daily
                            SET most_watched_genre = %s
                            WHERE user_id = %s AND date = %s
                        """,
                            (genre, user_uuid, today),
                        )
                    except (ValueError, TypeError):
                        pass

            logger.info(
                "Content viewed",
                extra={
                    "content_id": content_id,
                    "user_id": user_id,
                    "genre": genre,
                    "content_type": content_type,
                },
            )

        else:
            logger.info("Unknown content event", extra={"event_type": event_type})

    except Exception as e:
        logger.error("Error handling content event", extra={"error": str(e)})
