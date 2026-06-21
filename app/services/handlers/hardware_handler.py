from app.db.async_cassandra import async_execute
from app.db.redis import increment_hardware_revenue
from app.models.events import HardwareEvent
from app.core.logging import get_logger
from datetime import datetime

logger = get_logger(__name__)


async def ensure_order_exists(event):
    await async_execute(
        """
        INSERT INTO hardware_analytics (
            order_id, user_id, order_number,
            product_name, amount, shipping_cost,
            currency, tracking_number, carrier,
            estimated_delivery, actual_delivery,
            activation_code_id, payment_method, payment_id,
            status, event_type, created_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        IF NOT EXISTS
    """,
        (
            event.order_id,
            event.user_id,
            event.order_number,
            event.product_name,
            event.amount,
            event.shipping_cost,
            event.currency,
            event.tracking_number,
            event.carrier,
            event.estimated_delivery,
            event.actual_delivery,
            event.activation_code_id,
            event.payment_method,
            event.payment_id,
            event.status,
            event.event_type,
            event.created_at,
        ),
    )


async def handle_hardware_event(event_data: dict):
    try:
        event_type = event_data.get("event_type", "")
        user_id = event_data.get("user_id")

        if not user_id:
            logger.warning(
                "Hardware event missing user_id", extra={"event_data": event_data}
            )
            return

        event = HardwareEvent(**event_data)
        now = datetime.utcnow()

        if event_type == "order.created":
            await async_execute(
                """
                INSERT INTO hardware_analytics (
                    order_id, user_id, order_number,
                    product_name, amount, shipping_cost,
                    currency, tracking_number, carrier,
                    estimated_delivery, actual_delivery,
                    activation_code_id, payment_method, payment_id,
                    status, event_type, created_at
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
                (
                    event.order_id,
                    event.user_id,
                    event.order_number,
                    event.product_name,
                    event.amount,
                    event.shipping_cost,
                    event.currency,
                    event.tracking_number,
                    event.carrier,
                    event.estimated_delivery,
                    event.actual_delivery,
                    event.activation_code_id,
                    event.payment_method,
                    event.payment_id,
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
                SET total_revenue = total_revenue + %s
                WHERE date = toDate(now()) AND hour = %s
            """,
                (event.amount or 0, now.hour),
            )
            increment_hardware_revenue(event.amount or 0)
            logger.info(
                "Hardware order created",
                extra={"order_number": event.order_number, "user_id": user_id},
            )

        elif event_type == "order.shipped":
            await ensure_order_exists(event)
            await async_execute(
                """
                UPDATE hardware_analytics
                SET status = %s, event_type = %s,
                    tracking_number = %s, carrier = %s,
                    estimated_delivery = %s
                WHERE order_id = %s
            """,
                (
                    event.status,
                    event.event_type,
                    event.tracking_number,
                    event.carrier,
                    event.estimated_delivery,
                    event.order_id,
                ),
            )
            logger.info(
                "Hardware order shipped",
                extra={"order_number": event.order_number, "user_id": user_id},
            )

        elif event_type == "order.delivered":
            await ensure_order_exists(event)
            await async_execute(
                """
                UPDATE hardware_analytics
                SET status = %s, event_type = %s,
                    actual_delivery = %s
                WHERE order_id = %s
            """,
                (event.status, event.event_type, now, event.order_id),
            )
            logger.info(
                "Hardware order delivered",
                extra={"order_number": event.order_number, "user_id": user_id},
            )

        elif event_type == "order.cancelled":
            await ensure_order_exists(event)
            await async_execute(
                """
                UPDATE hardware_analytics
                SET status = %s, event_type = %s
                WHERE order_id = %s
            """,
                (event.status, event.event_type, event.order_id),
            )
            await async_execute(
                """
                UPDATE platform_metrics_hourly
                SET total_revenue = total_revenue - %s
                WHERE date = toDate(now()) AND hour = %s
            """,
                (event.amount or 0, now.hour),
            )
            increment_hardware_revenue(-(event.amount or 0))
            logger.info(
                "Hardware order cancelled",
                extra={"order_number": event.order_number, "user_id": user_id},
            )

        else:
            logger.warning("Unknown hardware event", extra={"event_type": event_type})

    except Exception as e:
        logger.error("Error handling hardware event", extra={"error": str(e)})
