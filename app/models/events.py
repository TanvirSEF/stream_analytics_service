from pydantic import BaseModel
from typing import Optional, Union
from datetime import datetime, date
from datetime import date as DateType
from uuid import UUID


class StreamEvent(BaseModel):
    event_id: UUID
    user_id: UUID
    content_id: str
    content_type: str
    event_type: str
    device_type: str
    device_os: str
    country: str
    city: str
    quality: str
    bitrate: int
    buffer_count: int
    buffer_duration_ms: int
    event_time: datetime


class UserAnalyticsDaily(BaseModel):
    user_id: UUID
    date: date
    total_watch_time_seconds: int
    session_count: int
    content_viewed_count: int
    live_watch_time_seconds: int
    vod_watch_time_seconds: int
    most_watched_genre: Optional[str] = None
    preferred_device: Optional[str] = None
    last_logout_time: Optional[datetime] = None


class ContentAnalyticsDaily(BaseModel):
    content_id: str
    date: date
    view_count: int
    unique_viewers: int
    total_watch_time_seconds: int
    completion_count: int
    avg_watch_percentage: float
    top_country: Optional[str] = None


class PlatformMetricsHourly(BaseModel):
    date: date
    hour: int
    concurrent_streams: int
    active_users: int
    new_signups: int
    total_stream_starts: int
    total_errors: int
    avg_stream_quality: float
    avg_startup_time_ms: float
    total_revenue: Optional[float] = None


class CDNMetrics(BaseModel):
    edge_location: str
    timestamp: datetime
    bytes_transferred: int
    request_count: int
    cache_hits: int
    cache_misses: int
    cache_hit_ratio: float
    avg_latency_ms: float


class ContentEvent(BaseModel):
    content_id: str
    user_id: Optional[Union[UUID, str]] = None
    content_type: Optional[str] = "vod"
    genre: Optional[str] = None
    event_type: str = "content.viewed"
    watch_percentage: Optional[float] = 0.0
    country: Optional[str] = None
    timestamp: Optional[datetime] = None


class EventIngestRequest(BaseModel):
    event_type: str
    topic: Optional[str] = "analytics.events"
    data: dict


class ErrorReportEvent(BaseModel):
    error_id: UUID
    error_type: str
    error_source: str
    error_message: Optional[str] = None
    user_id: Optional[UUID] = None
    content_id: Optional[str] = None
    device_type: Optional[str] = None
    country: Optional[str] = None
    created_at: datetime


class PaymentEvent(BaseModel):
    payment_id: UUID
    user_id: UUID
    subscription_id: Optional[UUID] = None
    payment_number: Optional[str] = None
    amount: float
    currency: str
    payment_status: str
    payment_method: Optional[str] = None
    payment_gateway: Optional[str] = None
    gateway_transaction_id: Optional[str] = None
    paid_at: Optional[datetime] = None
    created_at: datetime


class SubscriptionEvent(BaseModel):
    subscription_id: UUID
    user_id: UUID
    plan_id: Optional[UUID] = None
    plan_name: str
    billing_cycle: Optional[str] = None
    currency: Optional[str] = None
    start_date: Optional[datetime] = None
    end_date: Optional[datetime] = None
    trial_end_date: Optional[datetime] = None
    auto_renew: Optional[bool] = None
    cancellation_reason: Optional[str] = None
    status: str
    event_type: str
    created_at: datetime


class DeviceEvent(BaseModel):
    device_id: UUID
    user_id: UUID
    device_name: Optional[str] = None
    device_type: str
    device_os: str
    device_model: Optional[str] = None
    ip_address: Optional[str] = None
    status: str
    event_type: str
    is_authorized: Optional[bool] = None
    created_at: datetime


class ActivationEvent(BaseModel):
    activation_id: UUID
    user_id: Optional[UUID] = None
    device_id: Optional[UUID] = None
    code: str
    code_type: Optional[str] = None
    plan_id: Optional[UUID] = None
    reseller_id: Optional[UUID] = None
    ip_address: Optional[str] = None
    user_agent: Optional[str] = None
    status: str
    error_message: Optional[str] = None
    event_type: str
    created_at: datetime


class ResellerEvent(BaseModel):
    reseller_id: UUID
    user_id: UUID
    company_name: Optional[str] = None
    credits: Optional[float] = None
    currency: Optional[str] = None
    commission_rate: Optional[float] = None
    transaction_type: Optional[str] = None
    status: str
    event_type: str
    created_at: datetime


class HardwareEvent(BaseModel):
    order_id: UUID
    user_id: UUID
    order_number: Optional[str] = None
    product_name: Optional[str] = None
    amount: Optional[float] = None
    shipping_cost: Optional[float] = None
    currency: Optional[str] = None
    tracking_number: Optional[str] = None
    carrier: Optional[str] = None
    estimated_delivery: Optional[DateType] = None
    actual_delivery: Optional[datetime] = None
    activation_code_id: Optional[UUID] = None
    payment_method: Optional[str] = None
    payment_id: Optional[str] = None
    status: str
    event_type: str
    created_at: datetime


class GenericEvent(BaseModel):
    event_id: UUID
    event_type: str
    payload: dict
    timestamp: datetime
