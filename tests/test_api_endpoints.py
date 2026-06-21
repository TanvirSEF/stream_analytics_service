import pytest
from unittest.mock import MagicMock, patch
from uuid import uuid4
from datetime import datetime, date


def _make_row(**kwargs):
    row = MagicMock()
    for k, v in kwargs.items():
        setattr(row, k, v)
    return row


class TestIngestEvent:
    def test_ingest_event_success(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        payload = {
            "event_type": "stream.started",
            "topic": "stream.events",
            "data": {"event_type": "stream.started", "event_id": str(uuid4())},
        }
        with patch("app.services.analytics_service.handle_event") as mock_handle:
            import asyncio

            async def fake_handle(topic, data):
                pass

            mock_handle.side_effect = fake_handle
            resp = test_client.post(
                "/api/v1/analytics/events",
                json=payload,
                headers=auth_headers,
            )
            assert resp.status_code == 200

    def test_ingest_event_missing_event_type(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        payload = {
            "event_type": "test",
            "topic": "stream.events",
            "data": {"something": "else"},
        }
        resp = test_client.post(
            "/api/v1/analytics/events",
            json=payload,
            headers=auth_headers,
        )
        assert resp.status_code == 400

    def test_ingest_event_no_auth(self, test_client, mock_cassandra_and_redis):
        payload = {
            "event_type": "stream.started",
            "topic": "stream.events",
            "data": {"event_type": "stream.started"},
        }
        resp = test_client.post("/api/v1/analytics/events", json=payload)
        assert resp.status_code == 401

    def test_ingest_event_with_api_key(
        self, test_client, api_key_headers, mock_cassandra_and_redis
    ):
        payload = {
            "event_type": "stream.started",
            "topic": "stream.events",
            "data": {"event_type": "stream.started"},
        }
        with patch("app.services.analytics_service.handle_event") as mock_handle:
            import asyncio

            async def fake_handle(topic, data):
                pass

            mock_handle.side_effect = fake_handle
            resp = test_client.post(
                "/api/v1/analytics/events",
                json=payload,
                headers=api_key_headers,
            )
            assert resp.status_code == 200


class TestGetUserAnalytics:
    def test_user_analytics_found(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        uid = str(uuid4())
        row = _make_row(
            user_id=uid,
            date=date(2026, 4, 10),
            total_watch_time_seconds=3600,
            session_count=5,
            content_viewed_count=10,
            live_watch_time_seconds=1800,
            vod_watch_time_seconds=1800,
            most_watched_genre="Action",
            preferred_device="smart_tv",
        )
        mock_result.__iter__ = MagicMock(return_value=iter([row]))
        resp = test_client.get(
            f"/api/v1/analytics/users/{uid}",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "success"
        assert "engagement_summary" in data

    def test_user_analytics_not_found(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        mock_result.__iter__ = MagicMock(return_value=iter([]))
        uid = str(uuid4())
        resp = test_client.get(
            f"/api/v1/analytics/users/{uid}",
            headers=auth_headers,
        )
        assert resp.status_code == 404

    def test_user_analytics_with_date_range(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        uid = str(uuid4())
        row = _make_row(
            user_id=uid,
            date=date(2026, 4, 10),
            total_watch_time_seconds=1000,
            session_count=3,
            content_viewed_count=5,
            live_watch_time_seconds=500,
            vod_watch_time_seconds=500,
            most_watched_genre="Comedy",
            preferred_device="mobile",
        )
        mock_result.__iter__ = MagicMock(return_value=iter([row]))
        resp = test_client.get(
            f"/api/v1/analytics/users/{uid}?start_date=2026-04-01&end_date=2026-04-10",
            headers=auth_headers,
        )
        assert resp.status_code == 200

    def test_user_analytics_invalid_uuid(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        resp = test_client.get(
            "/api/v1/analytics/users/not-a-uuid",
            headers=auth_headers,
        )
        assert resp.status_code == 422


class TestGetContentAnalytics:
    def test_content_analytics_found(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        row = _make_row(
            content_id="movie-123",
            date=date(2026, 4, 10),
            view_count=100,
            unique_viewers=80,
            total_watch_time_seconds=50000,
            completion_count=60,
            avg_watch_percentage=75.5,
            top_country="US",
        )
        mock_result.__iter__ = MagicMock(return_value=iter([row]))
        resp = test_client.get(
            "/api/v1/analytics/content/movie-123",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert "popularity_summary" in data

    def test_content_analytics_not_found(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        mock_result.__iter__ = MagicMock(return_value=iter([]))
        resp = test_client.get(
            "/api/v1/analytics/content/nonexistent",
            headers=auth_headers,
        )
        assert resp.status_code == 404


class TestGetDashboard:
    def test_dashboard_success(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        mock_result.__iter__ = MagicMock(return_value=iter([]))
        resp = test_client.get(
            "/api/v1/analytics/dashboard",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["status"] == "success"
        assert "real_time" in data["data"]

    def test_dashboard_cached(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        redis = mock_cassandra_and_redis[2]
        redis.get.return_value = '{"active_streams": 5}'
        resp = test_client.get(
            "/api/v1/analytics/dashboard",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert data["source"] == "cache"


class TestGetReports:
    def test_reports_default(self, test_client, auth_headers, mock_cassandra_and_redis):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        mock_result.__iter__ = MagicMock(return_value=iter([]))
        resp = test_client.get(
            "/api/v1/analytics/reports",
            headers=auth_headers,
        )
        assert resp.status_code == 200

    def test_reports_csv_export(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        mock_result.__iter__ = MagicMock(return_value=iter([]))
        resp = test_client.get(
            "/api/v1/analytics/reports?format=csv",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        assert resp.headers["content-type"] == "text/csv; charset=utf-8"

    def test_reports_pdf_export(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        mock_result.__iter__ = MagicMock(return_value=iter([]))
        resp = test_client.get(
            "/api/v1/analytics/reports?format=pdf",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        assert "pdf" in resp.headers["content-type"]

    def test_reports_weekly_aggregation(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        row = _make_row(
            date=date(2026, 4, 10),
            hour=14,
            total_revenue=100.0,
            total_errors=2,
            new_signups=5,
            total_stream_starts=50,
            concurrent_streams=20,
            active_users=100,
        )
        mock_result.__iter__ = MagicMock(return_value=iter([row]))
        resp = test_client.get(
            "/api/v1/analytics/reports?period=weekly",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert "aggregated_breakdown" in data["data"]

    def test_reports_monthly_aggregation(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        row = _make_row(
            date=date(2026, 4, 10),
            hour=14,
            total_revenue=200.0,
            total_errors=3,
            new_signups=10,
            total_stream_starts=100,
            concurrent_streams=40,
            active_users=200,
        )
        mock_result.__iter__ = MagicMock(return_value=iter([row]))
        resp = test_client.get(
            "/api/v1/analytics/reports?period=monthly",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert "aggregated_breakdown" in data["data"]


class TestGetRealTimeMetrics:
    def test_real_time_success(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        resp = test_client.get(
            "/api/v1/analytics/real-time",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert "active_streams" in data["data"]
        assert "avg_stream_quality" in data["data"]


class TestGetGeographicDistribution:
    def test_geographic_no_country(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        mock_result.__iter__ = MagicMock(return_value=iter([]))
        resp = test_client.get(
            "/api/v1/analytics/geographic",
            headers=auth_headers,
        )
        assert resp.status_code == 200

    def test_geographic_with_country(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        row = _make_row(
            country="US",
            city="New York",
            viewer_count=100,
            stream_count=50,
            total_watch_time_seconds=5000,
        )
        mock_result.__iter__ = MagicMock(return_value=iter([row]))
        resp = test_client.get(
            "/api/v1/analytics/geographic?country=US",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert "country_cities" in data["data"]


class TestGetCDNMetrics:
    def test_cdn_metrics_success(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        row = _make_row(
            edge_location="us-east-1",
            timestamp=datetime.utcnow(),
            bytes_transferred=1024000,
            request_count=500,
            cache_hits=450,
            cache_misses=50,
            cache_hit_ratio=0.9,
            avg_latency_ms=12.5,
        )
        mock_result.__iter__ = MagicMock(return_value=iter([row]))
        resp = test_client.get(
            "/api/v1/analytics/cdn",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert "summary" in data["data"]
        assert data["data"]["summary"]["total_requests"] == 500


class TestGetChurnReport:
    def test_churn_report(self, test_client, auth_headers, mock_cassandra_and_redis):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        mock_result.__iter__ = MagicMock(return_value=iter([]))
        resp = test_client.get(
            "/api/v1/analytics/churn",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert "total_churn_count" in data["data"]


class TestGetErrorReport:
    def test_error_report(self, test_client, auth_headers, mock_cassandra_and_redis):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        mock_result.__iter__ = MagicMock(return_value=iter([]))
        resp = test_client.get(
            "/api/v1/analytics/errors",
            headers=auth_headers,
        )
        assert resp.status_code == 200

    def test_error_report_with_type_filter(
        self, test_client, auth_headers, mock_cassandra_and_redis
    ):
        mock_ae, mock_result, redis = mock_cassandra_and_redis
        mock_result.__iter__ = MagicMock(return_value=iter([]))
        resp = test_client.get(
            "/api/v1/analytics/errors?error_type=playback",
            headers=auth_headers,
        )
        assert resp.status_code == 200


class TestGetGenreAnalytics:
    def test_genre_analytics(self, test_client, auth_headers, mock_cassandra_and_redis):
        redis = mock_cassandra_and_redis[2]
        redis.zrevrange.return_value = [("Action", 100.0), ("Comedy", 50.0)]
        resp = test_client.get(
            "/api/v1/analytics/genres",
            headers=auth_headers,
        )
        assert resp.status_code == 200
        data = resp.json()
        assert len(data["data"]) == 2


class TestHealthEndpoints:
    def test_health(self, test_client, mock_cassandra_and_redis):
        resp = test_client.get("/health")
        assert resp.status_code == 200
        assert resp.json()["status"] == "healthy"

    def test_ready(self, test_client, mock_cassandra_and_redis):
        resp = test_client.get("/ready")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ready"


class TestAuth:
    def test_invalid_jwt(self, test_client, mock_cassandra_and_redis):
        headers = {"Authorization": "Bearer invalid-token"}
        resp = test_client.get(
            "/api/v1/analytics/real-time",
            headers=headers,
        )
        assert resp.status_code == 401

    def test_invalid_api_key(self, test_client, mock_cassandra_and_redis):
        headers = {"X-Api-Key": "wrong-key"}
        resp = test_client.get(
            "/api/v1/analytics/real-time",
            headers=headers,
        )
        assert resp.status_code == 401

    def test_no_auth(self, test_client, mock_cassandra_and_redis):
        resp = test_client.get("/api/v1/analytics/real-time")
        assert resp.status_code == 401
