from app.db.async_cassandra import async_execute
from app.db.redis import increment_total_revenue, decrement_total_revenue
from app.models.events import PaymentEvent
from app.core.logging import get_logger
from datetime import datetime

logger = get_logger(__name__)


async def handle_payment_event(event_data: dict):
    try:
        event_type = event_data.get("event_type", "")
        user_id = event_data.get("user_id")
        now = datetime.utcnow()
        current_hour = now.hour

        await async_execute(
            """
            INSERT INTO platform_metrics_hourly (
                date, hour, total_revenue, total_errors,
                concurrent_streams, active_users, new_signups,
                total_stream_starts, avg_stream_quality, avg_startup_time_ms
            ) VALUES (toDate(now()), %s, 0, 0, 0, 0, 0, 0, 0, 0)
            IF NOT EXISTS
        """,
            (current_hour,),
        )

        if event_type == "payment.succeeded":
            event = PaymentEvent(**event_data)
            await async_execute(
                """
                INSERT INTO payment_analytics (
                    payment_id, user_id, subscription_id,
                    payment_number, amount, currency,
                    payment_status, payment_method,
                    payment_gateway, gateway_transaction_id,
                    paid_at, created_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
                (
                    event.payment_id,
                    event.user_id,
                    event.subscription_id,
                    event.payment_number,
                    event.amount,
                    event.currency,
                    event.payment_status,
                    event.payment_method,
                    event.payment_gateway,
                    event.gateway_transaction_id,
                    event.paid_at,
                    event.created_at,
                ),
            )
            await async_execute(
                """
                UPDATE platform_metrics_hourly
                SET total_revenue = total_revenue + %s
                WHERE date = toDate(now()) AND hour = %s
            """,
                (event.amount, current_hour),
            )
            increment_total_revenue(event.amount)
            logger.info(
                "Payment succeeded",
                extra={"amount": str(event.amount), "user_id": user_id},
            )

        elif event_type == "payment.failed":
            event = PaymentEvent(**event_data)
            await async_execute(
                """
                INSERT INTO payment_analytics (
                    payment_id, user_id, subscription_id,
                    payment_number, amount, currency,
                    payment_status, payment_method,
                    payment_gateway, gateway_transaction_id,
                    paid_at, created_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
                (
                    event.payment_id,
                    event.user_id,
                    event.subscription_id,
                    event.payment_number,
                    event.amount,
                    event.currency,
                    event.payment_status,
                    event.payment_method,
                    event.payment_gateway,
                    event.gateway_transaction_id,
                    event.paid_at,
                    event.created_at,
                ),
            )
            await async_execute(
                """
                UPDATE platform_metrics_hourly
                SET total_errors = total_errors + 1
                WHERE date = toDate(now()) AND hour = %s
            """,
                (current_hour,),
            )
            logger.warning("Payment failed", extra={"user_id": user_id})

        elif event_type == "payment.refunded":
            event = PaymentEvent(**event_data)
            await async_execute(
                """
                UPDATE payment_analytics
                SET payment_status = 'refunded'
                WHERE payment_id = %s
            """,
                (event.payment_id,),
            )
            await async_execute(
                """
                UPDATE platform_metrics_hourly
                SET total_revenue = total_revenue - %s
                WHERE date = toDate(now()) AND hour = %s
            """,
                (event.amount, current_hour),
            )
            decrement_total_revenue(event.amount)
            logger.info(
                "Payment refunded",
                extra={"amount": str(event.amount), "user_id": user_id},
            )

        elif event_type == "payment.initiated":
            logger.info("Payment initiated", extra={"user_id": user_id})

        elif event_type == "invoice.generated":
            logger.info("Invoice generated", extra={"user_id": user_id})

        else:
            logger.warning("Unknown payment event", extra={"event_type": event_type})

    except Exception as e:
        logger.error("Error handling payment event", extra={"error": str(e)})
