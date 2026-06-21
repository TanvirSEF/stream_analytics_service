from app.db.async_cassandra import async_execute
from app.db.redis import increment_churn_count
from app.models.events import SubscriptionEvent
from app.core.logging import get_logger
from datetime import datetime

logger = get_logger(__name__)


async def ensure_subscription_exists(event):
    await async_execute(
        """
        INSERT INTO subscription_analytics (
            subscription_id, user_id, plan_id, plan_name,
            billing_cycle, currency, start_date, end_date,
            trial_end_date, auto_renew, cancellation_reason,
            status, event_type, created_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        IF NOT EXISTS
    """,
        (
            event.subscription_id,
            event.user_id,
            event.plan_id,
            event.plan_name,
            event.billing_cycle,
            event.currency,
            event.start_date,
            event.end_date,
            event.trial_end_date,
            event.auto_renew,
            event.cancellation_reason,
            event.status,
            event.event_type,
            event.created_at,
        ),
    )


async def handle_subscription_event(event_data: dict):
    try:
        event_type = event_data.get("event_type", "")
        user_id = event_data.get("user_id")

        if not user_id:
            logger.warning(
                "Subscription event missing user_id", extra={"event_data": event_data}
            )
            return

        event = SubscriptionEvent(**event_data)
        now = datetime.utcnow()

        if event_type == "subscription.created":
            await async_execute(
                """
                INSERT INTO subscription_analytics (
                    subscription_id, user_id, plan_id, plan_name,
                    billing_cycle, currency, start_date, end_date,
                    trial_end_date, auto_renew, cancellation_reason,
                    status, event_type, created_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
                (
                    event.subscription_id,
                    event.user_id,
                    event.plan_id,
                    event.plan_name,
                    event.billing_cycle,
                    event.currency,
                    event.start_date,
                    event.end_date,
                    event.trial_end_date,
                    event.auto_renew,
                    event.cancellation_reason,
                    event.status,
                    event.event_type,
                    event.created_at,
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
                SET new_signups = new_signups + 1
                WHERE date = toDate(now()) AND hour = %s
            """,
                (now.hour,),
            )
            logger.info("Subscription created", extra={"user_id": user_id})

        elif event_type == "subscription.upgraded":
            await ensure_subscription_exists(event)
            await async_execute(
                """
                UPDATE subscription_analytics
                SET status = %s, event_type = %s,
                    plan_name = %s, plan_id = %s
                WHERE subscription_id = %s
            """,
                (
                    event.status,
                    event.event_type,
                    event.plan_name,
                    event.plan_id,
                    event.subscription_id,
                ),
            )
            logger.info("Subscription upgraded", extra={"user_id": user_id})

        elif event_type == "subscription.downgraded":
            await ensure_subscription_exists(event)
            await async_execute(
                """
                UPDATE subscription_analytics
                SET status = %s, event_type = %s,
                    plan_name = %s, plan_id = %s
                WHERE subscription_id = %s
            """,
                (
                    event.status,
                    event.event_type,
                    event.plan_name,
                    event.plan_id,
                    event.subscription_id,
                ),
            )
            logger.info("Subscription downgraded", extra={"user_id": user_id})

        elif event_type == "subscription.paused":
            await ensure_subscription_exists(event)
            await async_execute(
                """
                UPDATE subscription_analytics
                SET status = %s, event_type = %s
                WHERE subscription_id = %s
            """,
                (event.status, event.event_type, event.subscription_id),
            )
            logger.info("Subscription paused", extra={"user_id": user_id})

        elif event_type == "subscription.resumed":
            await ensure_subscription_exists(event)
            await async_execute(
                """
                UPDATE subscription_analytics
                SET status = %s, event_type = %s
                WHERE subscription_id = %s
            """,
                (event.status, event.event_type, event.subscription_id),
            )
            logger.info("Subscription resumed", extra={"user_id": user_id})

        elif event_type == "subscription.cancelled":
            await ensure_subscription_exists(event)
            await async_execute(
                """
                UPDATE subscription_analytics
                SET status = %s, event_type = %s,
                    cancellation_reason = %s
                WHERE subscription_id = %s
            """,
                (
                    event.status,
                    event.event_type,
                    event.cancellation_reason,
                    event.subscription_id,
                ),
            )
            increment_churn_count()
            logger.info(
                "Subscription cancelled - churn recorded", extra={"user_id": user_id}
            )

        elif event_type == "subscription.renewed":
            await ensure_subscription_exists(event)
            await async_execute(
                """
                UPDATE subscription_analytics
                SET status = %s, event_type = %s,
                    end_date = %s, auto_renew = %s
                WHERE subscription_id = %s
            """,
                (
                    event.status,
                    event.event_type,
                    event.end_date,
                    event.auto_renew,
                    event.subscription_id,
                ),
            )
            logger.info("Subscription renewed", extra={"user_id": user_id})

        elif event_type == "subscription.expired":
            await ensure_subscription_exists(event)
            await async_execute(
                """
                UPDATE subscription_analytics
                SET status = %s, event_type = %s
                WHERE subscription_id = %s
            """,
                (event.status, event.event_type, event.subscription_id),
            )
            increment_churn_count()
            logger.info(
                "Subscription expired - churn recorded", extra={"user_id": user_id}
            )

        else:
            logger.warning(
                "Unknown subscription event", extra={"event_type": event_type}
            )

    except Exception as e:
        logger.error("Error handling subscription event", extra={"error": str(e)})
