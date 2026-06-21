from decouple import config
import os

APP_NAME = config("APP_NAME", default="omni-stream-analytics-service")
ANALYTICS_API_KEY = os.getenv("ANALYTICS_API_KEY")

JWT_SECRET_KEY = os.getenv("JWT_SECRET_KEY")
JWT_ALGORITHM = os.getenv("JWT_ALGORITHM", "HS256")

APP_PORT = config("APP_PORT", cast=int, default=8008)
DEBUG = config("DEBUG", cast=bool, default=False)
LOG_LEVEL = config("LOG_LEVEL", default="INFO")

CASSANDRA_HOST = config("CASSANDRA_HOST", default="localhost")
CASSANDRA_PORT = config("CASSANDRA_PORT", cast=int, default=9042)
CASSANDRA_KEYSPACE = config("CASSANDRA_KEYSPACE", default="analytics")
CASSANDRA_REPLICATION_FACTOR = config(
    "CASSANDRA_REPLICATION_FACTOR", cast=int, default=1
)

REDIS_HOST = config("REDIS_HOST", default="localhost")
REDIS_PORT = config("REDIS_PORT", cast=int, default=6379)

KAFKA_BOOTSTRAP_SERVERS = config("KAFKA_BOOTSTRAP_SERVERS", default="localhost:9092")
KAFKA_CONSUMER_GROUP = config("KAFKA_CONSUMER_GROUP", default="analytics-service")
KAFKA_TOPICS = config(
    "KAFKA_TOPICS",
    default="stream.events,user.events,payment.events,subscription.events,device.events,activation.events,reseller.events,hardware.events,analytics.events,content.events,cdn.events",
)
KAFKA_DLQ_TOPIC = config("KAFKA_DLQ_TOPIC", default="analytics.events.dlq")

CORS_ORIGINS = config("CORS_ORIGINS", default="*")

RATE_LIMIT_PER_MINUTE = config("RATE_LIMIT_PER_MINUTE", cast=int, default=60)

OTEL_ENABLED = config("OTEL_ENABLED", cast=bool, default=False)
OTEL_SERVICE_NAME = config("OTEL_SERVICE_NAME", default="omni-stream-analytics")
OTEL_EXPORTER_ENDPOINT = config(
    "OTEL_EXPORTER_ENDPOINT", default="http://localhost:4317"
)

TLS_ENABLED = config("TLS_ENABLED", cast=bool, default=False)
TLS_CERT_FILE = config("TLS_CERT_FILE", default="/app/certs/server.crt")
TLS_KEY_FILE = config("TLS_KEY_FILE", default="/app/certs/server.key")

QUALITY_MAP = {
    "4k": 4.0,
    "2160p": 4.0,
    "1440p": 3.5,
    "1080p": 3.0,
    "720p": 2.0,
    "480p": 1.0,
    "360p": 0.5,
    "240p": 0.25,
    "auto": 2.5,
}
