from app.services.handlers.stream_handler import handle_stream_event
from app.services.handlers.user_handler import handle_user_event
from app.services.handlers.payment_handler import handle_payment_event
from app.services.handlers.subscription_handler import handle_subscription_event
from app.services.handlers.device_handler import handle_device_event
from app.services.handlers.activation_handler import handle_activation_event
from app.services.handlers.reseller_handler import handle_reseller_event
from app.services.handlers.hardware_handler import handle_hardware_event
from app.services.handlers.analytics_handler import handle_analytics_event
from app.services.handlers.content_handler import handle_content_event
from app.services.handlers.cdn_handler import handle_cdn_event
from app.core.logging import get_logger

logger = get_logger(__name__)


async def handle_event(topic: str, event_data: dict):
    if topic == "stream.events":
        await handle_stream_event(event_data)
    elif topic == "user.events":
        await handle_user_event(event_data)
    elif topic == "payment.events":
        await handle_payment_event(event_data)
    elif topic == "subscription.events":
        await handle_subscription_event(event_data)
    elif topic == "device.events":
        await handle_device_event(event_data)
    elif topic == "activation.events":
        await handle_activation_event(event_data)
    elif topic == "reseller.events":
        await handle_reseller_event(event_data)
    elif topic == "hardware.events":
        await handle_hardware_event(event_data)
    elif topic == "analytics.events":
        await handle_analytics_event(event_data)
    elif topic == "content.events":
        await handle_content_event(event_data)
    elif topic == "cdn.events":
        await handle_cdn_event(event_data)
    else:
        await handle_generic_event(topic, event_data)


async def handle_generic_event(topic: str, event_data: dict):
    logger.info(
        "Received event from unhandled topic",
        extra={"topic": topic, "event_type": event_data.get("event_type")},
    )
