import redis
from app.config import REDIS_HOST, REDIS_PORT
from app.core.logging import get_logger

logger = get_logger(__name__)

redis_client = None


def get_redis_client():
    global redis_client
    if redis_client is None:
        redis_client = redis.Redis(
            host=REDIS_HOST, port=REDIS_PORT, decode_responses=True
        )
    return redis_client


def increment_active_streams():
    client = get_redis_client()
    return client.incr("analytics:active_streams")


def decrement_active_streams():
    client = get_redis_client()
    return client.decr("analytics:active_streams")


def get_active_streams():
    client = get_redis_client()
    count = client.get("analytics:active_streams")
    return int(count) if count else 0


def increment_trending_content(content_id: str):
    client = get_redis_client()
    return client.zincrby("analytics:trending", 1, content_id)


def get_trending_content(limit: int = 10):
    client = get_redis_client()
    return client.zrevrange("analytics:trending", 0, limit - 1, withscores=True)


def cache_dashboard(data: str, ttl: int = 30):
    client = get_redis_client()
    return client.setex("analytics:cache:dashboard", ttl, data)


def get_cached_dashboard():
    client = get_redis_client()
    return client.get("analytics:cache:dashboard")


def add_low_balance_reseller(reseller_id: str):
    client = get_redis_client()
    client.sadd("analytics:reseller:low_balance", reseller_id)


def remove_low_balance_reseller(reseller_id: str):
    client = get_redis_client()
    client.srem("analytics:reseller:low_balance", reseller_id)


def get_low_balance_resellers():
    client = get_redis_client()
    return client.smembers("analytics:reseller:low_balance")


def increment_device_type(device_type: str):
    client = get_redis_client()
    client.hincrby("analytics:device_types", device_type, 1)


def get_device_type_stats():
    client = get_redis_client()
    return client.hgetall("analytics:device_types")


def increment_fraud_attempts():
    client = get_redis_client()
    client.incr("analytics:fraud_attempts")


def get_fraud_attempts():
    client = get_redis_client()
    count = client.get("analytics:fraud_attempts")
    return int(count) if count else 0


def increment_total_revenue(amount: float):
    client = get_redis_client()
    client.incrbyfloat("analytics:total_revenue", amount)


def decrement_total_revenue(amount: float):
    client = get_redis_client()
    client.incrbyfloat("analytics:total_revenue", -amount)


def get_total_revenue():
    client = get_redis_client()
    amount = client.get("analytics:total_revenue")
    return float(amount) if amount else 0.0


def increment_reseller_revenue(amount: float):
    client = get_redis_client()
    client.incrbyfloat("analytics:reseller_revenue", amount)


def increment_churn_count():
    client = get_redis_client()
    client.incr("analytics:churn_count")


def get_churn_count():
    client = get_redis_client()
    count = client.get("analytics:churn_count")
    return int(count) if count else 0


def increment_hardware_revenue(amount: float):
    client = get_redis_client()
    client.incrbyfloat("analytics:hardware_revenue", amount)


def get_hardware_revenue():
    client = get_redis_client()
    amount = client.get("analytics:hardware_revenue")
    return float(amount) if amount else 0.0


def increment_active_users():
    client = get_redis_client()
    client.incr("analytics:active_users")


def decrement_active_users():
    client = get_redis_client()
    client.decr("analytics:active_users")


def get_active_users():
    client = get_redis_client()
    count = client.get("analytics:active_users")
    return int(count) if count else 0


def increment_geo_viewer(country: str, city: str = ""):
    client = get_redis_client()
    client.hincrby("analytics:geo:countries", country, 1)
    if city:
        key = f"analytics:geo:cities:{country}"
        client.hincrby(key, city, 1)


def get_geo_distribution():
    client = get_redis_client()
    return client.hgetall("analytics:geo:countries")


def get_country_cities(country: str):
    client = get_redis_client()
    return client.hgetall(f"analytics:geo:cities:{country}")


def increment_genre_count(genre: str):
    client = get_redis_client()
    client.zincrby("analytics:genres", 1, genre)


def get_genre_stats(limit: int = 20):
    client = get_redis_client()
    return client.zrevrange("analytics:genres", 0, limit - 1, withscores=True)


def increment_error_type(error_type: str):
    client = get_redis_client()
    client.hincrby("analytics:error_types", error_type, 1)


def get_error_type_stats():
    client = get_redis_client()
    return client.hgetall("analytics:error_types")


def track_stream_quality(quality_score: float):
    client = get_redis_client()
    client.incrbyfloat("analytics:quality_total", quality_score)
    client.incr("analytics:quality_count")


def get_avg_stream_quality():
    client = get_redis_client()
    total = client.get("analytics:quality_total")
    count = client.get("analytics:quality_count")
    if total and count and int(count) > 0:
        return float(total) / int(count)
    return 0.0


def track_startup_time(ms: float):
    client = get_redis_client()
    client.incrbyfloat("analytics:startup_total_ms", ms)
    client.incr("analytics:startup_count")


def get_avg_startup_time():
    client = get_redis_client()
    total = client.get("analytics:startup_total_ms")
    count = client.get("analytics:startup_count")
    if total and count and int(count) > 0:
        return float(total) / int(count)
    return 0.0


def close_redis():
    global redis_client
    if redis_client:
        redis_client.close()
        redis_client = None
        logger.info("Redis connection closed")
