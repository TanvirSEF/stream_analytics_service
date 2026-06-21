from app.db.async_cassandra import async_execute
from app.db.redis import (
    add_low_balance_reseller,
    remove_low_balance_reseller,
    increment_reseller_revenue,
)
from app.models.events import ResellerEvent
from app.core.logging import get_logger
from datetime import datetime

logger = get_logger(__name__)


async def ensure_reseller_exists(event):
    await async_execute(
        """
        INSERT INTO reseller_analytics (
            reseller_id, user_id, company_name,
            credits, currency, commission_rate,
            transaction_type, status, event_type, created_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        IF NOT EXISTS
    """,
        (
            event.reseller_id,
            event.user_id,
            event.company_name,
            event.credits,
            event.currency,
            event.commission_rate,
            event.transaction_type,
            event.status,
            event.event_type,
            event.created_at,
        ),
    )


async def handle_reseller_event(event_data: dict):
    try:
        event_type = event_data.get("event_type", "")
        user_id = event_data.get("user_id")

        if not user_id:
            logger.warning(
                "Reseller event missing user_id", extra={"event_data": event_data}
            )
            return

        event = ResellerEvent(**event_data)
        now = datetime.utcnow()

        if event_type == "reseller.registered":
            await async_execute(
                """
                INSERT INTO reseller_analytics (
                    reseller_id, user_id, company_name,
                    credits, currency, commission_rate,
                    transaction_type, status, event_type, created_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
                (
                    event.reseller_id,
                    event.user_id,
                    event.company_name,
                    event.credits,
                    event.currency,
                    event.commission_rate,
                    event.transaction_type,
                    event.status,
                    event.event_type,
                    event.created_at,
                ),
            )
            logger.info(
                "Reseller registered", extra={"reseller_id": str(event.reseller_id)}
            )

        elif event_type == "reseller.credit_purchased":
            await ensure_reseller_exists(event)
            await async_execute(
                """
                UPDATE reseller_analytics
                SET credits = %s, status = %s,
                    event_type = %s, transaction_type = %s
                WHERE reseller_id = %s
            """,
                (
                    event.credits,
                    event.status,
                    event.event_type,
                    event.transaction_type,
                    event.reseller_id,
                ),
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
                SET total_revenue = total_revenue + %s
                WHERE date = toDate(now()) AND hour = %s
            """,
                (event.credits or 0, now.hour),
            )
            increment_reseller_revenue(event.credits or 0)
            remove_low_balance_reseller(str(event.reseller_id))
            logger.info(
                "Reseller credit purchased",
                extra={
                    "credits": str(event.credits),
                    "reseller_id": str(event.reseller_id),
                },
            )

        elif event_type == "reseller.subscription_created":
            await ensure_reseller_exists(event)
            await async_execute(
                """
                UPDATE reseller_analytics
                SET status = %s, event_type = %s
                WHERE reseller_id = %s
            """,
                (event.status, event.event_type, event.reseller_id),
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
            logger.info(
                "Reseller subscription created",
                extra={"reseller_id": str(event.reseller_id)},
            )

        elif event_type == "reseller.credit_low_balance":
            await ensure_reseller_exists(event)
            await async_execute(
                """
                UPDATE reseller_analytics
                SET status = %s, event_type = %s
                WHERE reseller_id = %s
            """,
                (event.status, event.event_type, event.reseller_id),
            )
            add_low_balance_reseller(str(event.reseller_id))
            logger.warning(
                "Reseller low balance alert",
                extra={"reseller_id": str(event.reseller_id)},
            )

        else:
            logger.warning("Unknown reseller event", extra={"event_type": event_type})

    except Exception as e:
        logger.error("Error handling reseller event", extra={"error": str(e)})
