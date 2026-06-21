from app.db.async_cassandra import async_execute
from app.models.events import ActivationEvent
from app.core.logging import get_logger
from datetime import datetime
from app.db.redis import increment_fraud_attempts

logger = get_logger(__name__)


async def ensure_activation_exists(event):
    await async_execute(
        """
        INSERT INTO activation_analytics (
            activation_id, user_id, device_id, code,
            code_type, plan_id, reseller_id, ip_address,
            user_agent, status, error_message, event_type, created_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        IF NOT EXISTS
    """,
        (
            event.activation_id,
            event.user_id,
            event.device_id,
            event.code,
            event.code_type,
            event.plan_id,
            event.reseller_id,
            event.ip_address,
            event.user_agent,
            event.status,
            event.error_message,
            event.event_type,
            event.created_at,
        ),
    )


async def handle_activation_event(event_data: dict):
    try:
        event_type = event_data.get("event_type", "")
        event = ActivationEvent(**event_data)
        now = datetime.utcnow()

        if event_type == "activation.code_generated":
            await async_execute(
                """
            INSERT INTO activation_analytics (
                activation_id, user_id, device_id, code,
                code_type, plan_id, reseller_id, ip_address,
                user_agent, status, error_message, event_type, created_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
                (
                    event.activation_id,
                    event.user_id,
                    event.device_id,
                    event.code,
                    event.code_type,
                    event.plan_id,
                    event.reseller_id,
                    event.ip_address,
                    event.user_agent,
                    event.status,
                    event.error_message,
                    event.event_type,
                    event.created_at,
                ),
            )
            logger.info("Activation code generated", extra={"code": event.code})

        elif event_type == "activation.code_used":
            await ensure_activation_exists(event)
            await async_execute(
                """
                UPDATE activation_analytics
                SET status = %s, event_type = %s, user_id = %s
                WHERE activation_id = %s
            """,
                (event.status, event.event_type, event.user_id, event.activation_id),
            )
            logger.info(
                "Activation code used",
                extra={"code": event.code, "user_id": event.user_id},
            )

        elif event_type == "activation.code_expired":
            await ensure_activation_exists(event)
            await async_execute(
                """
                UPDATE activation_analytics
                SET status = %s, event_type = %s
                WHERE activation_id = %s
            """,
                (event.status, event.event_type, event.activation_id),
            )
            logger.info("Activation code expired", extra={"code": event.code})

        elif event_type == "activation.fraud_detected":
            await ensure_activation_exists(event)
            await async_execute(
                """
            UPDATE activation_analytics
                SET status = %s, event_type = %s,
                    error_message = %s
            WHERE activation_id = %s
            """,
                (
                    event.status,
                    event.event_type,
                    event.error_message,
                    event.activation_id,
                ),
            )
            increment_fraud_attempts()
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
                SET total_errors = total_errors + 1
                WHERE date = toDate(now()) AND hour = %s
            """,
                (now.hour,),
            )
            logger.warning("Fraud detected", extra={"code": event.code})

        else:
            logger.warning("Unknown activation event", extra={"event_type": event_type})

    except Exception as e:
        logger.error("Error handling activation event", extra={"error": str(e)})
