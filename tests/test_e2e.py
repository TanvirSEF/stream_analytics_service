import pytest
from unittest.mock import MagicMock, patch, AsyncMock
from uuid import uuid4
from datetime import datetime


@pytest.mark.asyncio
async def test_full_stream_pipeline(mock_cassandra_and_redis):
    mock_ae, mock_result, redis = mock_cassandra_and_redis
    from app.services.analytics_service import handle_event

    now = datetime.utcnow()
    uid = uuid4()
    cid = "movie-e2e-001"

    started_event = {
        "event_id": str(uuid4()),
        "user_id": str(uid),
        "content_id": cid,
        "content_type": "vod",
        "event_type": "stream.started",
        "device_type": "smart_tv",
        "device_os": "Tizen",
        "country": "US",
        "city": "New York",
        "quality": "1080p",
        "bitrate": 5000,
        "buffer_count": 0,
        "buffer_duration_ms": 200,
        "event_time": now.isoformat(),
    }
    await handle_event("stream.events", started_event)
    assert mock_ae.call_count >= 1
    assert redis.incr.call_count >= 1
    assert redis.zincrby.call_count >= 1
    mock_ae.reset_mock()
    redis.reset_mock()

    ended_event = started_event.copy()
    ended_event["event_type"] = "stream.ended"
    ended_event["event_id"] = str(uuid4())
    ended_event["buffer_duration_ms"] = 3600000
    await handle_event("stream.events", ended_event)
    assert mock_ae.call_count >= 1
    assert redis.decr.call_count >= 1


@pytest.mark.asyncio
async def test_full_payment_pipeline(mock_cassandra_and_redis):
    mock_ae, mock_result, redis = mock_cassandra_and_redis
    from app.services.analytics_service import handle_event

    now = datetime.utcnow()
    uid = uuid4()
    pid = uuid4()
    sid = uuid4()

    succeeded = {
        "payment_id": str(pid),
        "user_id": str(uid),
        "subscription_id": str(sid),
        "payment_number": "PAY-001",
        "amount": 14.99,
        "currency": "USD",
        "payment_status": "succeeded",
        "payment_method": "credit_card",
        "payment_gateway": "stripe",
        "gateway_transaction_id": "txn-e2e-001",
        "paid_at": now.isoformat(),
        "created_at": now.isoformat(),
        "event_type": "payment.succeeded",
    }
    await handle_event("payment.events", succeeded)
    assert mock_ae.call_count >= 2
    redis.incrbyfloat.assert_called()
    mock_ae.reset_mock()
    redis.reset_mock()

    refunded = succeeded.copy()
    refunded["event_type"] = "payment.refunded"
    refunded["payment_status"] = "refunded"
    await handle_event("payment.events", refunded)
    assert mock_ae.call_count >= 2
    redis.incrbyfloat.assert_called()


@pytest.mark.asyncio
async def test_full_subscription_lifecycle(mock_cassandra_and_redis):
    mock_ae, mock_result, redis = mock_cassandra_and_redis
    from app.services.analytics_service import handle_event

    now = datetime.utcnow()
    uid = uuid4()
    sid = uuid4()
    pid = uuid4()

    created = {
        "subscription_id": str(sid),
        "user_id": str(uid),
        "plan_id": str(pid),
        "plan_name": "Basic",
        "billing_cycle": "monthly",
        "currency": "USD",
        "start_date": now.isoformat(),
        "end_date": None,
        "trial_end_date": None,
        "auto_renew": True,
        "cancellation_reason": None,
        "status": "active",
        "event_type": "subscription.created",
        "created_at": now.isoformat(),
    }
    await handle_event("subscription.events", created)
    assert mock_ae.call_count >= 1
    mock_ae.reset_mock()

    cancelled = created.copy()
    cancelled["event_type"] = "subscription.cancelled"
    cancelled["status"] = "cancelled"
    cancelled["cancellation_reason"] = "price"
    await handle_event("subscription.events", cancelled)
    redis.incr.assert_called()


@pytest.mark.asyncio
async def test_full_content_pipeline(mock_cassandra_and_redis):
    mock_ae, mock_result, redis = mock_cassandra_and_redis
    from app.services.analytics_service import handle_event

    content_event = {
        "content_id": "show-e2e-001",
        "user_id": str(uuid4()),
        "content_type": "vod",
        "genre": "Drama",
        "event_type": "content.viewed",
        "watch_percentage": 92.0,
        "country": "GB",
    }
    await handle_event("content.events", content_event)
    assert mock_ae.call_count >= 1
    assert redis.zincrby.call_count >= 2


@pytest.mark.asyncio
async def test_full_device_pipeline(mock_cassandra_and_redis):
    mock_ae, mock_result, redis = mock_cassandra_and_redis
    from app.services.analytics_service import handle_event

    now = datetime.utcnow()
    did = uuid4()
    uid = uuid4()

    registered = {
        "device_id": str(did),
        "user_id": str(uid),
        "device_name": "iPhone 15",
        "device_type": "mobile",
        "device_os": "iOS",
        "device_model": "iPhone15,2",
        "ip_address": "10.0.0.1",
        "status": "registered",
        "event_type": "device.registered",
        "is_authorized": True,
        "created_at": now.isoformat(),
    }
    await handle_event("device.events", registered)
    assert mock_ae.call_count >= 1
    redis.hincrby.assert_called()


@pytest.mark.asyncio
async def test_api_ingest_to_handler_pipeline(
    test_client, auth_headers, mock_cassandra_and_redis
):
    with patch("app.services.analytics_service.handle_event") as mock_handle:
        import asyncio

        async def fake_handle(topic, data):
            pass

        mock_handle.side_effect = fake_handle

        payload = {
            "event_type": "stream.started",
            "topic": "stream.events",
            "data": {
                "event_type": "stream.started",
                "event_id": str(uuid4()),
                "user_id": str(uuid4()),
                "content_id": "movie-api-001",
            },
        }
        resp = test_client.post(
            "/api/v1/analytics/events",
            json=payload,
            headers=auth_headers,
        )
        assert resp.status_code == 200
        assert resp.json()["status"] == "success"


@pytest.mark.asyncio
async def test_full_reseller_pipeline(mock_cassandra_and_redis):
    mock_ae, mock_result, redis = mock_cassandra_and_redis
    from app.services.analytics_service import handle_event

    now = datetime.utcnow()
    rid = uuid4()
    uid = uuid4()

    registered = {
        "reseller_id": str(rid),
        "user_id": str(uid),
        "company_name": "Test Reseller",
        "credits": 0.0,
        "currency": "USD",
        "commission_rate": 0.10,
        "transaction_type": None,
        "status": "pending",
        "event_type": "reseller.registered",
        "created_at": now.isoformat(),
    }
    await handle_event("reseller.events", registered)
    mock_ae.assert_called()
    mock_ae.reset_mock()

    credit_purchased = registered.copy()
    credit_purchased["event_type"] = "reseller.credit_purchased"
    credit_purchased["status"] = "active"
    credit_purchased["transaction_type"] = "credit_purchase"
    credit_purchased["credits"] = 500.0
    await handle_event("reseller.events", credit_purchased)
    redis.incrbyfloat.assert_called()
    redis.srem.assert_called()


@pytest.mark.asyncio
async def test_full_hardware_pipeline(mock_cassandra_and_redis):
    mock_ae, mock_result, redis = mock_cassandra_and_redis
    from app.services.analytics_service import handle_event

    now = datetime.utcnow()
    oid = uuid4()
    uid = uuid4()

    created = {
        "order_id": str(oid),
        "user_id": str(uid),
        "order_number": "ORD-E2E-001",
        "product_name": "Omni Box Pro",
        "amount": 149.99,
        "shipping_cost": 9.99,
        "currency": "USD",
        "tracking_number": None,
        "carrier": None,
        "estimated_delivery": "2026-05-01",
        "actual_delivery": None,
        "activation_code_id": str(uuid4()),
        "payment_method": "credit_card",
        "payment_id": "pay-e2e-001",
        "status": "pending",
        "event_type": "order.created",
        "created_at": now.isoformat(),
    }
    await handle_event("hardware.events", created)
    assert mock_ae.call_count >= 2
    redis.incrbyfloat.assert_called()


@pytest.mark.asyncio
async def test_full_activation_fraud_pipeline(mock_cassandra_and_redis):
    redis = mock_cassandra_and_redis[2]
    from app.services.analytics_service import handle_event

    now = datetime.utcnow()
    aid = uuid4()

    fraud_event = {
        "activation_id": str(aid),
        "user_id": str(uuid4()),
        "device_id": str(uuid4()),
        "code": "FRAUD-CODE",
        "code_type": "premium",
        "plan_id": str(uuid4()),
        "reseller_id": str(uuid4()),
        "ip_address": "192.168.1.1",
        "user_agent": "Bot",
        "status": "fraud",
        "error_message": "Multiple activation attempts",
        "event_type": "activation.fraud_detected",
        "created_at": now.isoformat(),
    }
    await handle_event("activation.events", fraud_event)
    redis.incr.assert_called()


@pytest.mark.asyncio
async def test_full_cdn_metrics_pipeline(mock_cassandra_and_redis):
    mock_ae, mock_result, redis = mock_cassandra_and_redis
    from app.services.analytics_service import handle_event

    now = datetime.utcnow()
    cdn_event = {
        "event_type": "cdn.metrics",
        "edge_location": "eu-west-1",
        "timestamp": now.isoformat(),
        "bytes_transferred": 2048000,
        "request_count": 1000,
        "cache_hits": 950,
        "cache_misses": 50,
        "cache_hit_ratio": 0.95,
        "avg_latency_ms": 8.5,
    }
    await handle_event("cdn.events", cdn_event)
    mock_ae.assert_called_once()
