import pytest
from unittest.mock import MagicMock, patch, AsyncMock
from uuid import uuid4
from datetime import datetime


@pytest.mark.asyncio
async def test_event_router_routes_stream_events(mock_cassandra_and_redis):
    with patch(
        "app.services.analytics_service.handle_stream_event",
        new_callable=AsyncMock,
    ) as mock_handler:
        from app.services.analytics_service import handle_event

        event_data = {"event_type": "stream.started"}
        await handle_event("stream.events", event_data)
        mock_handler.assert_called_once_with(event_data)


@pytest.mark.asyncio
async def test_event_router_routes_user_events(mock_cassandra_and_redis):
    with patch(
        "app.services.analytics_service.handle_user_event",
        new_callable=AsyncMock,
    ) as mock_handler:
        from app.services.analytics_service import handle_event

        event_data = {"event_type": "user.registered"}
        await handle_event("user.events", event_data)
        mock_handler.assert_called_once_with(event_data)


@pytest.mark.asyncio
async def test_event_router_routes_payment_events(mock_cassandra_and_redis):
    with patch(
        "app.services.analytics_service.handle_payment_event",
        new_callable=AsyncMock,
    ) as mock_handler:
        from app.services.analytics_service import handle_event

        event_data = {"event_type": "payment.succeeded"}
        await handle_event("payment.events", event_data)
        mock_handler.assert_called_once_with(event_data)


@pytest.mark.asyncio
async def test_event_router_routes_subscription_events(mock_cassandra_and_redis):
    with patch(
        "app.services.analytics_service.handle_subscription_event",
        new_callable=AsyncMock,
    ) as mock_handler:
        from app.services.analytics_service import handle_event

        event_data = {"event_type": "subscription.created"}
        await handle_event("subscription.events", event_data)
        mock_handler.assert_called_once_with(event_data)


@pytest.mark.asyncio
async def test_event_router_routes_device_events(mock_cassandra_and_redis):
    with patch(
        "app.services.analytics_service.handle_device_event",
        new_callable=AsyncMock,
    ) as mock_handler:
        from app.services.analytics_service import handle_event

        event_data = {"event_type": "device.registered"}
        await handle_event("device.events", event_data)
        mock_handler.assert_called_once_with(event_data)


@pytest.mark.asyncio
async def test_event_router_routes_activation_events(mock_cassandra_and_redis):
    with patch(
        "app.services.analytics_service.handle_activation_event",
        new_callable=AsyncMock,
    ) as mock_handler:
        from app.services.analytics_service import handle_event

        event_data = {"event_type": "activation.code_generated"}
        await handle_event("activation.events", event_data)
        mock_handler.assert_called_once_with(event_data)


@pytest.mark.asyncio
async def test_event_router_routes_reseller_events(mock_cassandra_and_redis):
    with patch(
        "app.services.analytics_service.handle_reseller_event",
        new_callable=AsyncMock,
    ) as mock_handler:
        from app.services.analytics_service import handle_event

        event_data = {"event_type": "reseller.registered"}
        await handle_event("reseller.events", event_data)
        mock_handler.assert_called_once_with(event_data)


@pytest.mark.asyncio
async def test_event_router_routes_hardware_events(mock_cassandra_and_redis):
    with patch(
        "app.services.analytics_service.handle_hardware_event",
        new_callable=AsyncMock,
    ) as mock_handler:
        from app.services.analytics_service import handle_event

        event_data = {"event_type": "order.created"}
        await handle_event("hardware.events", event_data)
        mock_handler.assert_called_once_with(event_data)


@pytest.mark.asyncio
async def test_event_router_routes_analytics_events(mock_cassandra_and_redis):
    with patch(
        "app.services.analytics_service.handle_analytics_event",
        new_callable=AsyncMock,
    ) as mock_handler:
        from app.services.analytics_service import handle_event

        event_data = {"event_type": "analytics.snapshot"}
        await handle_event("analytics.events", event_data)
        mock_handler.assert_called_once_with(event_data)


@pytest.mark.asyncio
async def test_event_router_routes_content_events(mock_cassandra_and_redis):
    with patch(
        "app.services.analytics_service.handle_content_event",
        new_callable=AsyncMock,
    ) as mock_handler:
        from app.services.analytics_service import handle_event

        event_data = {"event_type": "content.viewed", "content_id": "movie-1"}
        await handle_event("content.events", event_data)
        mock_handler.assert_called_once_with(event_data)


@pytest.mark.asyncio
async def test_event_router_routes_cdn_events(mock_cassandra_and_redis):
    with patch(
        "app.services.analytics_service.handle_cdn_event",
        new_callable=AsyncMock,
    ) as mock_handler:
        from app.services.analytics_service import handle_event

        event_data = {"event_type": "cdn.metrics"}
        await handle_event("cdn.events", event_data)
        mock_handler.assert_called_once_with(event_data)


@pytest.mark.asyncio
async def test_event_router_unknown_topic(mock_cassandra_and_redis):
    from app.services.analytics_service import handle_event

    await handle_event("unknown.events", {"event_type": "test"})


@pytest.mark.asyncio
async def test_process_event_delegates_to_handle_event():
    with patch(
        "app.services.analytics_service.handle_event", new_callable=AsyncMock
    ) as mock_handle:
        from app.consumers.kafka_consumer import process_event

        await process_event("stream.events", {"event_type": "stream.started"})
        mock_handle.assert_called_once_with(
            "stream.events", {"event_type": "stream.started"}
        )


@pytest.mark.asyncio
async def test_process_event_sends_to_dlq_on_failure():
    with patch(
        "app.services.analytics_service.handle_event",
        new_callable=AsyncMock,
        side_effect=Exception("handler error"),
    ):
        with patch(
            "app.consumers.kafka_consumer.send_to_dlq", new_callable=AsyncMock
        ) as mock_dlq:
            from app.consumers.kafka_consumer import process_event

            await process_event("stream.events", {"event_type": "stream.started"})
            mock_dlq.assert_called_once()


@pytest.mark.asyncio
async def test_send_to_dlq():
    mock_producer = AsyncMock()
    with patch(
        "app.consumers.kafka_consumer.get_dlq_producer",
        new_callable=AsyncMock,
        return_value=mock_producer,
    ):
        from app.consumers.kafka_consumer import send_to_dlq

        await send_to_dlq("stream.events", {"event": "data"}, "some error")
        mock_producer.send_and_wait.assert_called_once()


@pytest.mark.asyncio
async def test_start_consumer_parses_topics():
    with patch("app.consumers.kafka_consumer.AIOKafkaConsumer") as mock_consumer_cls:
        mock_consumer_instance = AsyncMock()
        mock_consumer_cls.return_value = mock_consumer_instance
        from app.consumers.kafka_consumer import start_consumer

        await start_consumer()
        call_args = mock_consumer_cls.call_args
        topics = call_args[0]
        assert len(topics) == 11


@pytest.mark.asyncio
async def test_stop_consumer():
    import app.consumers.kafka_consumer as kafka_mod

    mock_consumer = AsyncMock()
    mock_producer = AsyncMock()
    kafka_mod.consumer = mock_consumer
    kafka_mod.producer = mock_producer
    from app.consumers.kafka_consumer import stop_consumer

    await stop_consumer()
    mock_consumer.stop.assert_called_once()
    mock_producer.stop.assert_called_once()
