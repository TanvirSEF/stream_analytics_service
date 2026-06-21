from cassandra.cluster import Cluster
from cassandra.cluster import OperationTimedOut, NoHostAvailable
from app.config import CASSANDRA_HOST, CASSANDRA_PORT, CASSANDRA_KEYSPACE, CASSANDRA_REPLICATION_FACTOR
import time
from app.core.logging import get_logger

logger = get_logger(__name__)

cluster = None
session = None

TABLE_TTL = {
    "stream_events": 7776000,
    "user_analytics_daily": 31536000,
    "content_analytics_daily": 31536000,
    "platform_metrics_hourly": 15552000,
    "cdn_metrics": 7776000,
    "payment_analytics": 63072000,
    "subscription_analytics": 63072000,
    "device_analytics": 31536000,
    "activation_analytics": 31536000,
    "reseller_analytics": 63072000,
    "hardware_analytics": 63072000,
    "geographic_metrics_daily": 31536000,
    "error_reports": 7776000,
}


def get_cassandra_session():
    global cluster, session
    if session is not None:
        return session

    retries = 12
    delay = 5
    attempt = 0

    while session is None and attempt < retries:
        try:
            cluster = Cluster([CASSANDRA_HOST], port=CASSANDRA_PORT)
            session = cluster.connect()
            create_keyspace(session)
            session.set_keyspace(CASSANDRA_KEYSPACE)
            create_tables(session)
            apply_ttl_policies(session)
            return session
        except (OperationTimedOut, NoHostAvailable) as e:
            attempt += 1
            logger.warning(
                f"Cassandra connection attempt {attempt}/{retries} failed",
                extra={"error": str(e)},
            )
            time.sleep(delay)

    if session is None:
        raise Exception(f"Could not connect to Cassandra after {retries} attempts")

    return session


def create_keyspace(session):
    session.execute(f"""
        CREATE KEYSPACE IF NOT EXISTS {CASSANDRA_KEYSPACE}
        WITH replication = {{'class': 'SimpleStrategy', 'replication_factor':'{CASSANDRA_REPLICATION_FACTOR}'}}""")


def _ttl_clause(table_name: str) -> str:
    ttl = TABLE_TTL.get(table_name, 7776000)
    return f"WITH default_time_to_live = {ttl}"


def create_tables(session):
    session.execute(f"""
        CREATE TABLE IF NOT EXISTS stream_events(
        event_id UUID PRIMARY KEY,
        user_id UUID,
        content_id TEXT,
        content_type TEXT,
        event_type TEXT,
        device_type TEXT,
        device_os TEXT,
        country TEXT,
        city TEXT,
        quality TEXT,
        bitrate INT,
        buffer_count INT,
        buffer_duration_ms INT,
        event_time TIMESTAMP
        ) {_ttl_clause("stream_events")}
    """)

    session.execute(f"""
        CREATE TABLE IF NOT EXISTS user_analytics_daily (
            user_id UUID,
            date DATE,
            total_watch_time_seconds INT,
            session_count INT,
            content_viewed_count INT,
            live_watch_time_seconds INT,
            vod_watch_time_seconds INT,
            most_watched_genre TEXT,
            preferred_device TEXT,
            last_logout_time TIMESTAMP,
            PRIMARY KEY (user_id, date)
        ) {_ttl_clause("user_analytics_daily")}
    """)

    session.execute(f"""
        CREATE TABLE IF NOT EXISTS content_analytics_daily (
            content_id TEXT,
            date DATE,
            view_count INT,
            unique_viewers INT,
            total_watch_time_seconds INT,
            completion_count INT,
            avg_watch_percentage DECIMAL,
            top_country TEXT,
            PRIMARY KEY (content_id, date)
        ) {_ttl_clause("content_analytics_daily")}
    """)

    session.execute(f"""
        CREATE TABLE IF NOT EXISTS platform_metrics_hourly (
            date DATE,
            hour INT,
            concurrent_streams INT,
            active_users INT,
            new_signups INT,
            total_stream_starts INT,
            total_errors INT,
            avg_stream_quality DECIMAL,
            avg_startup_time_ms DECIMAL,
            total_revenue DECIMAL,
            PRIMARY KEY (date, hour)
        ) {_ttl_clause("platform_metrics_hourly")}
    """)

    session.execute(f"""
        CREATE TABLE IF NOT EXISTS cdn_metrics (
            edge_location TEXT,
            timestamp TIMESTAMP,
            bytes_transferred BIGINT,
            request_count INT,
            cache_hits INT,
            cache_misses INT,
            cache_hit_ratio DECIMAL,
            avg_latency_ms DECIMAL,
            PRIMARY KEY (edge_location, timestamp)
        ) {_ttl_clause("cdn_metrics")}
    """)

    session.execute(f"""
    CREATE TABLE IF NOT EXISTS payment_analytics (
        payment_id UUID PRIMARY KEY,
        user_id UUID,
        subscription_id UUID,
        payment_number TEXT,
        amount DECIMAL,
        currency TEXT,
        payment_status TEXT,
        payment_method TEXT,
        payment_gateway TEXT,
        gateway_transaction_id TEXT,
        paid_at TIMESTAMP,
        created_at TIMESTAMP
    ) {_ttl_clause("payment_analytics")}
    """)

    session.execute(f"""
    CREATE TABLE IF NOT EXISTS subscription_analytics (
        subscription_id UUID PRIMARY KEY,
        user_id UUID,
        plan_id UUID,
        plan_name TEXT,
        billing_cycle TEXT,
        currency TEXT,
        start_date TIMESTAMP,
        end_date TIMESTAMP,
        trial_end_date TIMESTAMP,
        auto_renew BOOLEAN,
        cancellation_reason TEXT,
        status TEXT,
        event_type TEXT,
        created_at TIMESTAMP
    ) {_ttl_clause("subscription_analytics")}
    """)

    session.execute(f"""
        CREATE TABLE IF NOT EXISTS device_analytics (
        device_id UUID PRIMARY KEY,
        user_id UUID,
        device_name TEXT,
        device_type TEXT,
        device_os TEXT,
        device_model TEXT,
        ip_address TEXT,
        status TEXT,
        event_type TEXT,
        is_authorized BOOLEAN,
        last_active TIMESTAMP,
        created_at TIMESTAMP
    ) {_ttl_clause("device_analytics")}
    """)

    session.execute(f"""
    CREATE TABLE IF NOT EXISTS activation_analytics (
        activation_id UUID PRIMARY KEY,
        user_id UUID,
        device_id UUID,
        code TEXT,
        code_type TEXT,
        plan_id UUID,
        reseller_id UUID,
        ip_address TEXT,
        user_agent TEXT,
        status TEXT,
        error_message TEXT,
        event_type TEXT,
        created_at TIMESTAMP
    ) {_ttl_clause("activation_analytics")}
    """)

    session.execute(f"""
    CREATE TABLE IF NOT EXISTS reseller_analytics (
        reseller_id UUID PRIMARY KEY,
        user_id UUID,
        company_name TEXT,
        credits DECIMAL,
        currency TEXT,
        commission_rate DECIMAL,
        transaction_type TEXT,
        status TEXT,
        event_type TEXT,
        created_at TIMESTAMP
    ) {_ttl_clause("reseller_analytics")}
    """)

    session.execute(f"""
        CREATE TABLE IF NOT EXISTS hardware_analytics (
            order_id UUID PRIMARY KEY,
            user_id UUID,
            order_number TEXT,
            product_name TEXT,
            amount DECIMAL,
            shipping_cost DECIMAL,
            currency TEXT,
            tracking_number TEXT,
            carrier TEXT,
            estimated_delivery DATE,
            actual_delivery TIMESTAMP,
            activation_code_id UUID,
            payment_method TEXT,
            payment_id TEXT,
            status TEXT,
            event_type TEXT,
            created_at TIMESTAMP
    ) {_ttl_clause("hardware_analytics")}
    """)

    session.execute(f"""
        CREATE TABLE IF NOT EXISTS geographic_metrics_daily (
            date DATE,
            country TEXT,
            city TEXT,
            viewer_count INT,
            stream_count INT,
            total_watch_time_seconds INT,
            PRIMARY KEY ((date), country, city)
        ) {_ttl_clause("geographic_metrics_daily")}
    """)

    session.execute(f"""
        CREATE TABLE IF NOT EXISTS error_reports (
            error_id UUID PRIMARY KEY,
            error_type TEXT,
            error_source TEXT,
            error_message TEXT,
            user_id UUID,
            content_id TEXT,
            device_type TEXT,
            country TEXT,
            created_at TIMESTAMP
        ) {_ttl_clause("error_reports")}
    """)

    logger.info("All Cassandra tables created/verified with TTL policies")


def apply_ttl_policies(session):
    for table_name, ttl in TABLE_TTL.items():
        try:
            session.execute(
                f"ALTER TABLE {CASSANDRA_KEYSPACE}.{table_name} "
                f"WITH default_time_to_live = {ttl}"
            )
            logger.debug(f"TTL applied to {table_name}: {ttl}s")
        except Exception as e:
            logger.debug(f"TTL skipped for {table_name}", extra={"error": str(e)})
    logger.info("TTL policies applied to all tables")


def close_cassandra():
    global cluster
    if cluster:
        cluster.shutdown()
        logger.info("Cassandra connection closed")
