import os
import sys
import pytest
import jwt
from unittest.mock import MagicMock, patch, AsyncMock
from datetime import datetime, date
from uuid import uuid4

os.environ.setdefault("JWT_SECRET_KEY", "test-secret-key-for-testing")
os.environ.setdefault("ANALYTICS_API_KEY", "test-api-key-12345")
os.environ.setdefault("CASSANDRA_HOST", "localhost")
os.environ.setdefault("REDIS_HOST", "localhost")


@pytest.fixture
def mock_cassandra_result():
    result = MagicMock()
    result.one = MagicMock(return_value=None)
    result.__iter__ = MagicMock(return_value=iter([]))
    return result


@pytest.fixture
def mock_cassandra_session(mock_cassandra_result):
    # Shared AsyncMock so call_count tracks across all patched modules
    shared_mock = AsyncMock(return_value=mock_cassandra_result)

    # Patch async_execute in every module that imports it
    handler_modules = [
        "app.services.handlers.stream_handler",
        "app.services.handlers.user_handler",
        "app.services.handlers.payment_handler",
        "app.services.handlers.subscription_handler",
        "app.services.handlers.device_handler",
        "app.services.handlers.activation_handler",
        "app.services.handlers.reseller_handler",
        "app.services.handlers.hardware_handler",
        "app.services.handlers.analytics_handler",
        "app.services.handlers.content_handler",
        "app.services.handlers.cdn_handler",
        "app.api.v1.analytics",
        "app.db.async_cassandra",
    ]
    patches = []
    for mod in handler_modules:
        p = patch(f"{mod}.async_execute", shared_mock)
        p.start()
        patches.append(p)

    yield shared_mock, mock_cassandra_result

    for p in patches:
        p.stop()


@pytest.fixture
def mock_redis_client():
    client = MagicMock()
    client.get = MagicMock(return_value=None)
    client.set = MagicMock(return_value=True)
    client.setex = MagicMock(return_value=True)
    client.incr = MagicMock(return_value=1)
    client.decr = MagicMock(return_value=0)
    client.zincrby = MagicMock(return_value=1.0)
    client.zrevrange = MagicMock(return_value=[])
    client.hincrby = MagicMock(return_value=1)
    client.hgetall = MagicMock(return_value={})
    client.incrbyfloat = MagicMock(return_value=1.0)
    client.sadd = MagicMock(return_value=1)
    client.srem = MagicMock(return_value=1)
    client.smembers = MagicMock(return_value=set())

    # Modules that import get_redis_client at top level
    redis_modules = [
        "app.services.handlers.user_handler",
        "app.api.v1.analytics",
        "app.db.redis",
    ]
    patches = []
    for mod in redis_modules:
        p = patch(f"{mod}.get_redis_client", return_value=client)
        p.start()
        patches.append(p)

    yield client

    for p in patches:
        p.stop()


@pytest.fixture
def mock_cassandra_and_redis(mock_cassandra_session, mock_redis_client):
    mock_ae, mock_result = mock_cassandra_session
    return mock_ae, mock_result, mock_redis_client


def _make_jwt_token(user_id=1, secret="test-secret-key-for-testing"):
    return jwt.encode(
        {"user_id": user_id, "token_type": "access"},
        secret,
        algorithm="HS256",
    )


@pytest.fixture
def auth_headers():
    token = _make_jwt_token()
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture
def api_key_headers():
    return {"X-Api-Key": "test-api-key-12345"}


@pytest.fixture
def test_client(mock_cassandra_and_redis):
    from fastapi.testclient import TestClient
    from app.main import app

    with patch("app.main.wait_for_cassandra", new_callable=AsyncMock):
        with patch("app.main.wait_for_redis", new_callable=AsyncMock):
            with TestClient(app, raise_server_exceptions=False) as client:
                yield client


@pytest.fixture
def sample_stream_event():
    now = datetime.utcnow()
    return {
        "event_id": str(uuid4()),
        "user_id": str(uuid4()),
        "content_id": "movie-123",
        "content_type": "vod",
        "event_type": "stream.started",
        "device_type": "smart_tv",
        "device_os": "Tizen",
        "country": "US",
        "city": "New York",
        "quality": "1080p",
        "bitrate": 5000,
        "buffer_count": 0,
        "buffer_duration_ms": 250,
        "event_time": now.isoformat(),
    }


@pytest.fixture
def sample_payment_event():
    now = datetime.utcnow()
    return {
        "event_id": str(uuid4()),
        "payment_id": str(uuid4()),
        "user_id": str(uuid4()),
        "subscription_id": str(uuid4()),
        "payment_number": "PAY-001",
        "amount": 9.99,
        "currency": "USD",
        "payment_status": "succeeded",
        "payment_method": "credit_card",
        "payment_gateway": "stripe",
        "gateway_transaction_id": "txn-123",
        "paid_at": now.isoformat(),
        "created_at": now.isoformat(),
        "event_type": "payment.succeeded",
    }


@pytest.fixture
def sample_subscription_event():
    now = datetime.utcnow()
    return {
        "subscription_id": str(uuid4()),
        "user_id": str(uuid4()),
        "plan_id": str(uuid4()),
        "plan_name": "Premium",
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


@pytest.fixture
def sample_user_event():
    now = datetime.utcnow()
    return {
        "user_id": str(uuid4()),
        "event_type": "user.registered",
        "device_type": "mobile",
        "timestamp": now.isoformat(),
    }


@pytest.fixture
def sample_device_event():
    now = datetime.utcnow()
    return {
        "device_id": str(uuid4()),
        "user_id": str(uuid4()),
        "device_name": "Samsung TV",
        "device_type": "smart_tv",
        "device_os": "Tizen",
        "device_model": "UN55CU8000",
        "ip_address": "192.168.1.1",
        "status": "registered",
        "event_type": "device.registered",
        "is_authorized": True,
        "created_at": now.isoformat(),
    }


@pytest.fixture
def sample_content_event():
    return {
        "content_id": "movie-456",
        "user_id": str(uuid4()),
        "content_type": "vod",
        "genre": "Action",
        "event_type": "content.viewed",
        "watch_percentage": 85.5,
        "country": "US",
    }


@pytest.fixture
def sample_cdn_event():
    now = datetime.utcnow()
    return {
        "event_type": "cdn.metrics",
        "edge_location": "us-east-1",
        "timestamp": now.isoformat(),
        "bytes_transferred": 1024000,
        "request_count": 500,
        "cache_hits": 450,
        "cache_misses": 50,
        "cache_hit_ratio": 0.9,
        "avg_latency_ms": 12.5,
    }


@pytest.fixture
def sample_activation_event():
    now = datetime.utcnow()
    return {
        "activation_id": str(uuid4()),
        "user_id": str(uuid4()),
        "device_id": str(uuid4()),
        "code": "ACT-12345",
        "code_type": "premium",
        "plan_id": str(uuid4()),
        "reseller_id": str(uuid4()),
        "ip_address": "10.0.0.1",
        "user_agent": "Mozilla/5.0",
        "status": "active",
        "error_message": None,
        "event_type": "activation.code_generated",
        "created_at": now.isoformat(),
    }


@pytest.fixture
def sample_reseller_event():
    now = datetime.utcnow()
    return {
        "reseller_id": str(uuid4()),
        "user_id": str(uuid4()),
        "company_name": "Test Reseller Co",
        "credits": 100.0,
        "currency": "USD",
        "commission_rate": 0.15,
        "transaction_type": "purchase",
        "status": "active",
        "event_type": "reseller.registered",
        "created_at": now.isoformat(),
    }


@pytest.fixture
def sample_hardware_event():
    now = datetime.utcnow()
    return {
        "order_id": str(uuid4()),
        "user_id": str(uuid4()),
        "order_number": "ORD-001",
        "product_name": "Omni Stream Box",
        "amount": 99.99,
        "shipping_cost": 9.99,
        "currency": "USD",
        "tracking_number": None,
        "carrier": None,
        "estimated_delivery": "2026-05-01",
        "actual_delivery": None,
        "activation_code_id": str(uuid4()),
        "payment_method": "credit_card",
        "payment_id": "pay-123",
        "status": "pending",
        "event_type": "order.created",
        "created_at": now.isoformat(),
    }


@pytest.fixture
def sample_analytics_event():
    now = datetime.utcnow()
    return {
        "event_type": "analytics.snapshot",
        "timestamp": now.isoformat(),
    }
