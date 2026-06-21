import asyncio
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from starlette.responses import JSONResponse
from app.db.cassandra import get_cassandra_session, close_cassandra
from app.db.redis import get_redis_client, close_redis
from app.consumers.kafka_consumer import consume_events, stop_consumer
from app.api.v1.analytics import router as analytics_router
from app.config import (
    JWT_SECRET_KEY,
    ANALYTICS_API_KEY,
    CORS_ORIGINS,
    LOG_LEVEL,
    RATE_LIMIT_PER_MINUTE,
    OTEL_ENABLED,
    OTEL_SERVICE_NAME,
    OTEL_EXPORTER_ENDPOINT,
    TLS_ENABLED,
    TLS_CERT_FILE,
    TLS_KEY_FILE,
)
from app.core.logging import setup_logging, get_logger

logger = get_logger(__name__)


def _setup_otel():
    if not OTEL_ENABLED:
        return
    try:
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import (
            OTLPSpanExporter,
        )
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

        resource = Resource.create({"service.name": OTEL_SERVICE_NAME})
        provider = TracerProvider(resource=resource)
        exporter = OTLPSpanExporter(endpoint=OTEL_EXPORTER_ENDPOINT, insecure=True)
        provider.add_span_processor(BatchSpanProcessor(exporter))
        trace.set_tracer_provider(provider)
        logger.info(
            "OpenTelemetry tracing enabled", extra={"endpoint": OTEL_EXPORTER_ENDPOINT}
        )
    except ImportError:
        logger.warning("OpenTelemetry packages not installed — tracing disabled")
    except Exception as e:
        logger.warning("OpenTelemetry setup failed", extra={"error": str(e)})


def _setup_rate_limiter(app: FastAPI):
    try:
        from slowapi import Limiter
        from slowapi.util import get_remote_address
        from slowapi.errors import RateLimitExceeded
        from slowapi.middleware import SlowAPIMiddleware

        limiter = Limiter(
            key_func=get_remote_address,
            default_limit=[f"{RATE_LIMIT_PER_MINUTE}/minute"],
        )
        app.state.limiter = limiter
        app.add_middleware(SlowAPIMiddleware)

        @app.exception_handler(RateLimitExceeded)
        async def rate_limit_handler(request: Request, exc: RateLimitExceeded):
            return JSONResponse(
                status_code=429, content={"detail": "Rate limit exceeded"}
            )

        logger.info(
            "Rate limiting enabled", extra={"limit": f"{RATE_LIMIT_PER_MINUTE}/minute"}
        )
    except ImportError:
        logger.warning("slowapi not installed — rate limiting disabled")
    except Exception as e:
        logger.warning("Rate limiter setup failed", extra={"error": str(e)})


def _setup_prometheus(app: FastAPI):
    try:
        from prometheus_fastapi_instrumentator import Instrumentator

        Instrumentator(
            should_group_status_codes=True,
            should_group_uncommon_paths=True,
            excluded_handlers=["/health", "/ready"],
        ).instrument(app).expose(app, endpoint="/metrics", include_in_schema=True)
        logger.info("Prometheus metrics endpoint enabled at /metrics")
    except ImportError:
        logger.warning(
            "prometheus-fastapi-instrumentator not installed — metrics disabled"
        )
    except Exception as e:
        logger.warning("Prometheus setup failed", extra={"error": str(e)})


async def wait_for_cassandra(retries=10, delay=5):
    for i in range(retries):
        try:
            get_cassandra_session()
            logger.info("Cassandra connected")
            return
        except Exception as e:
            logger.warning(
                f"Cassandra not ready, retry {i + 1}/{retries}", extra={"error": str(e)}
            )
            await asyncio.sleep(delay)
    raise Exception("Cassandra not reachable after retries")


async def wait_for_redis(retries=10, delay=5):
    for i in range(retries):
        try:
            get_redis_client()
            logger.info("Redis connected")
            return
        except Exception as e:
            logger.warning(
                f"Redis not ready, retry {i + 1}/{retries}", extra={"error": str(e)}
            )
            await asyncio.sleep(delay)
    raise Exception("Redis not reachable after retries")


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging(LOG_LEVEL)
    logger.info("Starting Omni Stream Analytics Service...")

    if not JWT_SECRET_KEY:
        raise Exception("JWT_SECRET_KEY environment variable is required")
    if not ANALYTICS_API_KEY:
        raise Exception("ANALYTICS_API_KEY environment variable is required")

    await wait_for_cassandra()
    await wait_for_redis()

    consumer_task = asyncio.create_task(consume_events())
    logger.info("Kafka consumer background task started")

    yield

    logger.info("Shutting down Omni Stream Analytics Service...")
    consumer_task.cancel()
    await stop_consumer()
    logger.info("Kafka consumer stopped")
    close_redis()
    close_cassandra()
    logger.info("All connections closed")


ssl_kwargs = {}
if TLS_ENABLED:
    import ssl as ssl_module

    ssl_context = ssl_module.SSLContext(ssl_module.PROTOCOL_TLS_SERVER)
    ssl_context.load_cert_chain(TLS_CERT_FILE, TLS_KEY_FILE)
    ssl_kwargs["ssl"] = ssl_context
    logger.info("TLS enabled", extra={"cert_file": TLS_CERT_FILE})

app = FastAPI(
    title="Omni Stream Analytics Service",
    description="Analytics service for Omni Stream OTT platform",
    version="1.0.0",
    lifespan=lifespan,
)

_setup_otel()

origins = [o.strip() for o in CORS_ORIGINS.split(",")] if CORS_ORIGINS != "*" else ["*"]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

_setup_rate_limiter(app)

app.include_router(analytics_router, prefix="/api/v1/analytics", tags=["analytics"])

_setup_prometheus(app)


@app.get("/ready")
async def readiness_check():
    return {"status": "ready", "service": "analytics", "version": "1.0.0"}


@app.get("/health")
async def health_check():
    return {"status": "healthy", "service": "analytics", "version": "1.0.0"}
