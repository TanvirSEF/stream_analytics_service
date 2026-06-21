from app.db.async_cassandra import async_execute
from app.db.redis import (
    get_active_streams,
    get_active_users,
    get_trending_content,
    get_churn_count,
    get_fraud_attempts,
    get_device_type_stats,
    get_total_revenue,
    cache_dashboard,
)
from app.core.logging import get_logger
from datetime import datetime

logger = get_logger(__name__)


async def handle_analytics_event(event_data: dict):
    try:
        event_type = event_data.get("event_type", "")
        now = datetime.utcnow()

        if event_type == "analytics.snapshot":
            active_streams = get_active_streams()
            active_users = get_active_users()
            trending = get_trending_content(limit=10)
            churn_count = get_churn_count()
            fraud_attempts = get_fraud_attempts()
            device_stats = get_device_type_stats()
            total_revenue = get_total_revenue()

            result = await async_execute(
                """
                SELECT concurrent_streams, active_users,
                    new_signups, total_errors, total_revenue
                FROM platform_metrics_hourly
                WHERE date = toDate(now()) AND hour=%s
                """,
                (now.hour,),
            )
            row = result.one()
            import json

            snapshot = {
                "timestamp": now.isoformat(),
                "active_streams": active_streams,
                "active_users": active_users,
                "trending_content": trending,
                "churn_count": churn_count,
                "fraud_attempts": fraud_attempts,
                "device_stats": device_stats,
                "total_revenue": total_revenue,
                "hourly_metrics": {
                    "concurrent_streams": row.concurrent_streams if row else 0,
                    "active_users": row.active_users if row else 0,
                    "new_signups": row.new_signups if row else 0,
                    "total_errors": row.total_errors if row else 0,
                    "total_revenue": float(row.total_revenue) if row else 0.0,
                },
            }

            cache_dashboard(json.dumps(snapshot), ttl=30)
            logger.info(
                "Analytics snapshot cached", extra={"timestamp": now.isoformat()}
            )
        elif event_type == "analytics.hourly_rollup":
            await async_execute(
                """
                INSERT INTO platform_metrics_hourly(
                date, hour, total_revenue, total_errors,
                concurrent_streams, active_users, new_signups,
                total_stream_starts, avg_stream_quality, avg_startup_time_ms)
                VALUES (toDate(now()), %s, 0, 0, 0, 0, 0, 0, 0, 0)
                IF NOT EXISTS
                """,
                (now.hour,),
            )
            logger.info("Hourly rollup processed", extra={"hour": now.hour})
        else:
            logger.warning("Unknown analytics event", extra={"event_type": event_type})
    except Exception as e:
        logger.error("Error handling analytics event", extra={"error": str(e)})
