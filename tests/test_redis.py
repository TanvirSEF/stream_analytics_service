import pytest
from unittest.mock import MagicMock, patch


@pytest.fixture
def mock_client():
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
    return client


@pytest.fixture(autouse=True)
def reset_redis_global():
    import app.db.redis as redis_mod

    redis_mod.redis_client = None
    yield
    redis_mod.redis_client = None


class TestStreamCounters:
    def test_increment_active_streams(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_active_streams

            result = increment_active_streams()
            mock_client.incr.assert_called_once_with("analytics:active_streams")
            assert result == 1

    def test_decrement_active_streams(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import decrement_active_streams

            result = decrement_active_streams()
            mock_client.decr.assert_called_once_with("analytics:active_streams")
            assert result == 0

    def test_get_active_streams_with_value(self, mock_client):
        mock_client.get.return_value = "42"
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_active_streams

            result = get_active_streams()
            assert result == 42

    def test_get_active_streams_no_value(self, mock_client):
        mock_client.get.return_value = None
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_active_streams

            result = get_active_streams()
            assert result == 0


class TestTrendingContent:
    def test_increment_trending_content(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_trending_content

            increment_trending_content("movie-123")
            mock_client.zincrby.assert_called_once_with(
                "analytics:trending", 1, "movie-123"
            )

    def test_get_trending_content(self, mock_client):
        mock_client.zrevrange.return_value = [
            ("movie-1", 100.0),
            ("movie-2", 50.0),
        ]
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_trending_content

            result = get_trending_content(limit=10)
            mock_client.zrevrange.assert_called_once_with(
                "analytics:trending", 0, 9, withscores=True
            )
            assert len(result) == 2


class TestDashboardCache:
    def test_cache_dashboard(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import cache_dashboard

            cache_dashboard('{"key": "value"}', ttl=60)
            mock_client.setex.assert_called_once_with(
                "analytics:cache:dashboard", 60, '{"key": "value"}'
            )

    def test_get_cached_dashboard_hit(self, mock_client):
        mock_client.get.return_value = '{"cached": true}'
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_cached_dashboard

            result = get_cached_dashboard()
            assert result == '{"cached": true}'

    def test_get_cached_dashboard_miss(self, mock_client):
        mock_client.get.return_value = None
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_cached_dashboard

            result = get_cached_dashboard()
            assert result is None


class TestResellerBalance:
    def test_add_low_balance_reseller(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import add_low_balance_reseller

            add_low_balance_reseller("reseller-1")
            mock_client.sadd.assert_called_once_with(
                "analytics:reseller:low_balance", "reseller-1"
            )

    def test_remove_low_balance_reseller(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import remove_low_balance_reseller

            remove_low_balance_reseller("reseller-1")
            mock_client.srem.assert_called_once_with(
                "analytics:reseller:low_balance", "reseller-1"
            )

    def test_get_low_balance_resellers(self, mock_client):
        mock_client.smembers.return_value = {"reseller-1", "reseller-2"}
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_low_balance_resellers

            result = get_low_balance_resellers()
            assert len(result) == 2


class TestDeviceType:
    def test_increment_device_type(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_device_type

            increment_device_type("smart_tv")
            mock_client.hincrby.assert_called_once_with(
                "analytics:device_types", "smart_tv", 1
            )

    def test_get_device_type_stats(self, mock_client):
        mock_client.hgetall.return_value = {
            "smart_tv": "10",
            "mobile": "25",
        }
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_device_type_stats

            result = get_device_type_stats()
            assert "smart_tv" in result


class TestFraudAttempts:
    def test_increment_fraud_attempts(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_fraud_attempts

            increment_fraud_attempts()
            mock_client.incr.assert_called_once_with("analytics:fraud_attempts")

    def test_get_fraud_attempts_with_value(self, mock_client):
        mock_client.get.return_value = "5"
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_fraud_attempts

            result = get_fraud_attempts()
            assert result == 5

    def test_get_fraud_attempts_no_value(self, mock_client):
        mock_client.get.return_value = None
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_fraud_attempts

            result = get_fraud_attempts()
            assert result == 0


class TestRevenue:
    def test_increment_total_revenue(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_total_revenue

            increment_total_revenue(9.99)
            mock_client.incrbyfloat.assert_called_once_with(
                "analytics:total_revenue", 9.99
            )

    def test_decrement_total_revenue(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import decrement_total_revenue

            decrement_total_revenue(5.0)
            mock_client.incrbyfloat.assert_called_once_with(
                "analytics:total_revenue", -5.0
            )

    def test_get_total_revenue_with_value(self, mock_client):
        mock_client.get.return_value = "99.99"
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_total_revenue

            result = get_total_revenue()
            assert result == 99.99

    def test_get_total_revenue_no_value(self, mock_client):
        mock_client.get.return_value = None
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_total_revenue

            result = get_total_revenue()
            assert result == 0.0


class TestChurnCount:
    def test_increment_churn_count(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_churn_count

            increment_churn_count()
            mock_client.incr.assert_called_once_with("analytics:churn_count")

    def test_get_churn_count_with_value(self, mock_client):
        mock_client.get.return_value = "3"
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_churn_count

            result = get_churn_count()
            assert result == 3

    def test_get_churn_count_no_value(self, mock_client):
        mock_client.get.return_value = None
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_churn_count

            result = get_churn_count()
            assert result == 0


class TestGeoTracking:
    def test_increment_geo_viewer_country_only(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_geo_viewer

            increment_geo_viewer("US")
            mock_client.hincrby.assert_called_once_with(
                "analytics:geo:countries", "US", 1
            )

    def test_increment_geo_viewer_with_city(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_geo_viewer

            increment_geo_viewer("US", "New York")
            assert mock_client.hincrby.call_count == 2

    def test_get_geo_distribution(self, mock_client):
        mock_client.hgetall.return_value = {"US": "100", "GB": "50"}
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_geo_distribution

            result = get_geo_distribution()
            assert "US" in result

    def test_get_country_cities(self, mock_client):
        mock_client.hgetall.return_value = {"New York": "50", "LA": "30"}
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_country_cities

            result = get_country_cities("US")
            mock_client.hgetall.assert_called_once_with("analytics:geo:cities:US")


class TestGenreTracking:
    def test_increment_genre_count(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_genre_count

            increment_genre_count("Action")
            mock_client.zincrby.assert_called_once_with("analytics:genres", 1, "Action")

    def test_get_genre_stats(self, mock_client):
        mock_client.zrevrange.return_value = [
            ("Action", 100.0),
            ("Comedy", 50.0),
        ]
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_genre_stats

            result = get_genre_stats(limit=5)
            mock_client.zrevrange.assert_called_once_with(
                "analytics:genres", 0, 4, withscores=True
            )
            assert len(result) == 2


class TestErrorTypeTracking:
    def test_increment_error_type(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_error_type

            increment_error_type("playback")
            mock_client.hincrby.assert_called_once_with(
                "analytics:error_types", "playback", 1
            )

    def test_get_error_type_stats(self, mock_client):
        mock_client.hgetall.return_value = {"playback": "10", "buffering": "5"}
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_error_type_stats

            result = get_error_type_stats()
            assert "playback" in result


class TestQualityTracking:
    def test_track_stream_quality(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import track_stream_quality

            track_stream_quality(3.0)
            mock_client.incrbyfloat.assert_called_once_with(
                "analytics:quality_total", 3.0
            )
            mock_client.incr.assert_called_once_with("analytics:quality_count")

    def test_get_avg_stream_quality_with_data(self, mock_client):
        mock_client.get.side_effect = ["30.0", "10"]
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_avg_stream_quality

            result = get_avg_stream_quality()
            assert result == 3.0

    def test_get_avg_stream_quality_no_data(self, mock_client):
        mock_client.get.return_value = None
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_avg_stream_quality

            result = get_avg_stream_quality()
            assert result == 0.0


class TestStartupTime:
    def test_track_startup_time(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import track_startup_time

            track_startup_time(250.0)
            mock_client.incrbyfloat.assert_called_once_with(
                "analytics:startup_total_ms", 250.0
            )
            mock_client.incr.assert_called_once_with("analytics:startup_count")

    def test_get_avg_startup_time_with_data(self, mock_client):
        mock_client.get.side_effect = ["5000.0", "20"]
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_avg_startup_time

            result = get_avg_startup_time()
            assert result == 250.0

    def test_get_avg_startup_time_no_data(self, mock_client):
        mock_client.get.return_value = None
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_avg_startup_time

            result = get_avg_startup_time()
            assert result == 0.0


class TestActiveUsers:
    def test_increment_active_users(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_active_users

            increment_active_users()
            mock_client.incr.assert_called_once_with("analytics:active_users")

    def test_decrement_active_users(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import decrement_active_users

            decrement_active_users()
            mock_client.decr.assert_called_once_with("analytics:active_users")

    def test_get_active_users(self, mock_client):
        mock_client.get.return_value = "15"
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_active_users

            result = get_active_users()
            assert result == 15


class TestHardwareRevenue:
    def test_increment_hardware_revenue(self, mock_client):
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import increment_hardware_revenue

            increment_hardware_revenue(99.99)
            mock_client.incrbyfloat.assert_called_once_with(
                "analytics:hardware_revenue", 99.99
            )

    def test_get_hardware_revenue(self, mock_client):
        mock_client.get.return_value = "199.98"
        with patch("app.db.redis.get_redis_client", return_value=mock_client):
            from app.db.redis import get_hardware_revenue

            result = get_hardware_revenue()
            assert result == 199.98


class TestCloseRedis:
    def test_close_redis_connected(self, mock_client):
        import app.db.redis as redis_mod

        redis_mod.redis_client = mock_client
        redis_mod.close_redis()
        mock_client.close.assert_called_once()
        assert redis_mod.redis_client is None

    def test_close_redis_not_connected(self):
        import app.db.redis as redis_mod

        redis_mod.redis_client = None
        redis_mod.close_redis()
