import pytest
from unittest.mock import MagicMock, patch, call


@pytest.fixture(autouse=True)
def reset_cassandra_global():
    import app.db.cassandra as cass_mod

    cass_mod.cluster = None
    cass_mod.session = None
    yield
    cass_mod.cluster = None
    cass_mod.session = None


class TestGetCassandraSession:
    def test_returns_existing_session(self):
        import app.db.cassandra as cass_mod

        mock_session = MagicMock()
        cass_mod.session = mock_session
        from app.db.cassandra import get_cassandra_session

        result = get_cassandra_session()
        assert result is mock_session

    def test_creates_new_session_on_first_call(self):
        import app.db.cassandra as cass_mod

        cass_mod.session = None
        mock_cluster = MagicMock()
        mock_session = MagicMock()

        with patch("app.db.cassandra.Cluster", return_value=mock_cluster):
            mock_cluster.connect.return_value = mock_session
            with patch("app.db.cassandra.create_keyspace"):
                with patch("app.db.cassandra.create_tables"):
                    with patch("app.db.cassandra.apply_ttl_policies"):
                        from app.db.cassandra import get_cassandra_session

                        result = get_cassandra_session()
                        assert result is mock_session
                        mock_cluster.connect.assert_called_once()


class TestCreateKeyspace:
    def test_create_keyspace_executes(self):
        session = MagicMock()
        from app.db.cassandra import create_keyspace

        create_keyspace(session)
        session.execute.assert_called_once()
        call_args = session.execute.call_args[0][0]
        assert "CREATE KEYSPACE" in call_args
        assert "analytics" in call_args


class TestCreateTables:
    def test_creates_all_13_tables(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        assert session.execute.call_count == 13

    def test_stream_events_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        first_call = session.execute.call_args_list[0][0][0]
        assert "stream_events" in first_call

    def test_user_analytics_daily_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        second_call = session.execute.call_args_list[1][0][0]
        assert "user_analytics_daily" in second_call

    def test_content_analytics_daily_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        third_call = session.execute.call_args_list[2][0][0]
        assert "content_analytics_daily" in third_call

    def test_platform_metrics_hourly_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        fourth_call = session.execute.call_args_list[3][0][0]
        assert "platform_metrics_hourly" in fourth_call

    def test_cdn_metrics_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        fifth_call = session.execute.call_args_list[4][0][0]
        assert "cdn_metrics" in fifth_call

    def test_payment_analytics_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        sixth_call = session.execute.call_args_list[5][0][0]
        assert "payment_analytics" in sixth_call

    def test_subscription_analytics_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        seventh_call = session.execute.call_args_list[6][0][0]
        assert "subscription_analytics" in seventh_call

    def test_device_analytics_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        eighth_call = session.execute.call_args_list[7][0][0]
        assert "device_analytics" in eighth_call

    def test_activation_analytics_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        ninth_call = session.execute.call_args_list[8][0][0]
        assert "activation_analytics" in ninth_call

    def test_reseller_analytics_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        tenth_call = session.execute.call_args_list[9][0][0]
        assert "reseller_analytics" in tenth_call

    def test_hardware_analytics_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        eleventh_call = session.execute.call_args_list[10][0][0]
        assert "hardware_analytics" in eleventh_call

    def test_geographic_metrics_daily_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        twelfth_call = session.execute.call_args_list[11][0][0]
        assert "geographic_metrics_daily" in twelfth_call

    def test_error_reports_table_created(self):
        session = MagicMock()
        from app.db.cassandra import create_tables

        create_tables(session)
        thirteenth_call = session.execute.call_args_list[12][0][0]
        assert "error_reports" in thirteenth_call


class TestTTLPolicies:
    def test_ttl_clause_default(self):
        from app.db.cassandra import _ttl_clause

        result = _ttl_clause("unknown_table")
        assert "7776000" in result

    def test_ttl_clause_stream_events(self):
        from app.db.cassandra import _ttl_clause

        result = _ttl_clause("stream_events")
        assert "7776000" in result

    def test_ttl_clause_user_analytics(self):
        from app.db.cassandra import _ttl_clause

        result = _ttl_clause("user_analytics_daily")
        assert "31536000" in result

    def test_ttl_clause_platform_metrics(self):
        from app.db.cassandra import _ttl_clause

        result = _ttl_clause("platform_metrics_hourly")
        assert "15552000" in result

    def test_ttl_clause_payment_analytics(self):
        from app.db.cassandra import _ttl_clause

        result = _ttl_clause("payment_analytics")
        assert "63072000" in result

    def test_table_ttl_has_13_entries(self):
        from app.db.cassandra import TABLE_TTL

        assert len(TABLE_TTL) == 13

    def test_apply_ttl_policies(self):
        session = MagicMock()
        from app.db.cassandra import apply_ttl_policies

        apply_ttl_policies(session)
        assert session.execute.call_count == 13

    def test_apply_ttl_policies_handles_errors(self):
        session = MagicMock()
        session.execute.side_effect = Exception("alter failed")
        from app.db.cassandra import apply_ttl_policies

        apply_ttl_policies(session)
        assert session.execute.call_count == 13


class TestCloseCassandra:
    def test_close_cassandra_connected(self):
        import app.db.cassandra as cass_mod

        mock_cluster = MagicMock()
        cass_mod.cluster = mock_cluster
        from app.db.cassandra import close_cassandra

        close_cassandra()
        mock_cluster.shutdown.assert_called_once()

    def test_close_cassandra_not_connected(self):
        import app.db.cassandra as cass_mod

        cass_mod.cluster = None
        from app.db.cassandra import close_cassandra

        close_cassandra()
