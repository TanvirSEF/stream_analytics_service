## 3.9.2 Analytics & Reporting

### Functional Requirements

- **FR-126**: Real-time viewer statistics
- **FR-127**: Concurrent stream monitoring
- **FR-128**: Revenue reports (daily, weekly, monthly)
- **FR-129**: Content popularity analytics
- **FR-130**: User engagement metrics
- **FR-131**: Churn analysis
- **FR-132**: Geographic distribution
- **FR-133**: Device usage statistics
- **FR-134**: Error and issue reports
- **FR-135**: Export reports to CSV/PDF

### 5.10 Analytics Service

**Purpose:** Collect and process viewing analytics, engagement metrics

**API Endpoints:**


| Method | Endpoint                              | Description       |
| ------ | ------------------------------------- | ----------------- |
| POST   | /api/v1/analytics/events              | Ingest events     |
| GET    | /api/v1/analytics/users/{userId}      | User analytics    |
| GET    | /api/v1/analytics/content/{contentId} | Content analytics |
| GET    | /api/v1/analytics/dashboard           | Admin dashboard   |
| GET    | /api/v1/analytics/reports             | Generate reports  |
| GET    | /api/v1/analytics/real-time           | Real-time metrics |


#### 3.2.3 Analytics Service


| Attribute            | Details                                                   |
| -------------------- | --------------------------------------------------------- |
| **Service Name**     | Analytics Service                                         |
| **Technology**       | Python FastAPI                                            |
| **Priority**         | P1 (High)                                                 |
| **Primary Database** | Cassandra                                                 |
| **Cache Database**   | Redis                                                     |
| **Message Queue**    | Kafka (Consumer)                                          |
| **Purpose**          | Collect and process viewing analytics, engagement metrics |


**Database Connections:**

- **Cassandra** (Primary)
  - Purpose: Time-series analytics data storage
  - Tables: Viewing history, engagement metrics, CDN performance, error logs
  - Operations: Write high-volume time-series data, read aggregated analytics
- **Redis** (Cache)
  - Purpose: Real-time aggregation and caching
  - Data: Active viewer counts, trending content, real-time metrics
- **Kafka** (Events - Consumer)
  - Topics Consumed: `stream.events`, `analytics.events`
  - Events: `stream.started`, `stream.ended`, `stream.heartbeat`

---

### Service Configuration

### Python Version

- Python 3.11

### Service Port

- Analytics Service: 8008

### Database Versions


| Database  | Version | Port |
| --------- | ------- | ---- |
| Cassandra | 4.1     | 9042 |
| Redis     | 7       | 6379 |
| Kafka     | 7.4.0   | 9092 |
| Zookeeper | 7.4.0   | 2181 |


### Local Development

- All services run via Docker Desktop
- Single service runs at a time on port 8008
- Data persisted via Docker volumes

## 5. Cross-Service Data Flow

### 5.1 Kafka Event Topics


| Topic               | Publishers              | Consumers                               | Purpose                       |
| ------------------- | ----------------------- | --------------------------------------- | ----------------------------- |
| user.events         | User Service            | Notification Service, Analytics Service | User lifecycle events         |
| payment.events      | Payment Service         | Notification Service, Analytics Service | Payment lifecycle events      |
| stream.events       | Streaming Service       | Analytics Service, Search Service       | Streaming events              |
| analytics.events    | Analytics Service       | -                                       | Analytics aggregation         |
| notification.events | Notification Service    | -                                       | Notification delivery         |
| content.events      | Content Service         | Search Service                          | Content lifecycle events      |
| subscription.events | Subscription Service    | Notification Service, Analytics Service | Subscription lifecycle events |
| device.events       | Device Service          | Notification Service, Analytics Service | Device lifecycle events       |
| activation.events   | Activation Service      | Notification Service, Analytics Service | Activation lifecycle events   |
| reseller.events     | Reseller Service        | Notification Service, Analytics Service | Reseller lifecycle events     |
| hardware.events     | Hardware Order Service  | Notification Service, Analytics Service | Hardware order events         |
| video-jobs          | Video Transcode Service | -                                       | Transcode job queue           |


**Total Kafka Topics: 11**

From the kafka events above following events are not consume by analytics:
**vedio-jobs**
**content.events**
**notification.events**

### 2.3 Analytics Domain ERD (Cassandra)

```mermaid
erDiagram
    STREAM_EVENTS {
        uuid event_id PK
        uuid user_id
        string content_id
        string content_type
        string event_type
        string device_type
        string device_os
        string country
        string city
        string quality
        integer bitrate
        integer buffer_count
        integer buffer_duration_ms
        timestamp event_time
    }

    USER_ANALYTICS_DAILY {
        uuid user_id PK
        date date PK
        integer total_watch_time_seconds
        integer session_count
        integer content_viewed_count
        integer live_watch_time_seconds
        integer vod_watch_time_seconds
        string most_watched_genre
        string preferred_device
    }

    CONTENT_ANALYTICS_DAILY {
        string content_id PK
        date date PK
        integer view_count
        integer unique_viewers
        integer total_watch_time_seconds
        integer completion_count
        decimal avg_watch_percentage
        string top_country
    }

    PLATFORM_METRICS_HOURLY {
        date date PK
        integer hour PK
        integer concurrent_streams
        integer active_users
        integer new_signups
        integer total_stream_starts
        integer total_errors
        decimal avg_stream_quality
        decimal avg_startup_time_ms
    }

    CDN_METRICS {
        string edge_location PK
        timestamp timestamp PK
        bigint bytes_transferred
        integer request_count
        integer cache_hits
        integer cache_misses
        decimal cache_hit_ratio
        decimal avg_latency_ms
    }
```

#### 3.2.3 Analytics Service
| Attribute | Details |
|----------|---------|
| **Service Name** | Analytics Service |
| **Technology** | Python FastAPI |
| **Priority** | P1 (High) |
| **Primary Database** | Cassandra |
| **Cache Database** | Redis |
| **Message Queue** | Kafka (Consumer) |
| **Purpose** | Collect and process viewing analytics, engagement metrics |

**Database Connections:**
- **Cassandra** (Primary)
  - Purpose: Time-series analytics data storage
  - Tables: Viewing history, engagement metrics, CDN performance, error logs
  - Operations: Write high-volume time-series data, read aggregated analytics
- **Redis** (Cache)
  - Purpose: Real-time aggregation and caching
  - Data: Active viewer counts, trending content, real-time metrics
- **Kafka** (Events - Consumer)
  - Topics Consumed: `stream.events`, `analytics.events`
  - Events: `stream.started`, `stream.ended`, `stream.heartbeat`

---
### 8.3 Cassandra

**Configuration:**
- Replication factor: 3
- Consistency level: QUORUM for writes, LOCAL_QUORUM for reads
- Compaction strategy: SizeTieredCompactionStrategy


### 5.10 Analytics Service

**Purpose:** Collect and process viewing analytics, engagement metrics

**API Endpoints:**
| Method | Endpoint | Description |
|--------|----------|-------------|
| POST | /api/v1/analytics/events | Ingest events |
| GET | /api/v1/analytics/users/{userId} | User analytics |
| GET | /api/v1/analytics/content/{contentId} | Content analytics |
| GET | /api/v1/analytics/dashboard | Admin dashboard |
| GET | /api/v1/analytics/reports | Generate reports |
| GET | /api/v1/analytics/real-time | Real-time metrics |

**Event Consumers:**
- `stream.started`
- `stream.ended`
- `stream.heartbeat`
- `content.viewed`
- `user.logged_in`

**Dependencies:**
- Cassandra (time-series data)
- Redis (real-time aggregation)
- Kafka (event consumption)

---