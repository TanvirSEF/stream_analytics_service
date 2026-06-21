

### omni Stream Analytics Service

**Service:** Analytics & Reporting for omni Stream Platform  
**Tech Stack:** Python 3.11, FastAPI, Cassandra 4.1, Redis 7, Kafka 7.4.0, Docker  
**Service Port:** 8008  

---

## Table of Contents

1. [Overview](#overview)  
2. [Features](#features)  
3. [Architecture](#architecture)  
4. [Kafka Topics & Event Flow](#kafka-topics--event-flow)  
5. [API Endpoints](#api-endpoints)  
6. [Database Design](#database-design)  
7. [Local Development & Docker Setup](#local-development--docker-setup)  
8. [Testing](#testing)  
9. [Environment Variables](#environment-variables)  


---

## Overview

The **omni Stream Analytics Service** ingests streaming and user events from multiple sources, aggregates metrics, and provides dashboards and reports for content, user, and platform analytics. The service uses **Cassandra** for high-volume time-series storage, **Redis** for caching, and **Kafka** for event-driven architecture.

---

## Features

- Real-time viewer statistics  
- Concurrent stream monitoring  
- Revenue reports (daily, weekly, monthly)  
- Content popularity analytics  
- User engagement metrics  
- Churn analysis  
- Geographic distribution of users  
- Device usage statistics  
- Error and issue reports  
- Export reports to CSV/PDF  

---

## Architecture

[Streaming Services] ---> Kafka Topics ---> [Analytics Service] ---> Cassandra / Redis ---> API Responses

- **FastAPI:** REST APIs for analytics data  
- **Cassandra:** Stores time-series data (viewing history, engagement, CDN, errors)  
- **Redis:** Real-time caching for dashboards and metrics  
- **Kafka:** Event ingestion and processing  

---

## Kafka Topics & Event Flow

| Topic               | Publisher                 | Consumer                 | Purpose                         |
|--------------------|---------------------------|-------------------------|---------------------------------|
| stream.events       | Streaming Service         | Analytics Service       | Stream started/ended/heartbeat  |
| analytics.events    | Analytics Service         | -                       | Aggregated analytics            |
| user.events         | User Service              | Analytics Service       | User lifecycle events           |
| payment.events      | Payment Service           | Analytics Service       | Payment lifecycle events        |
| subscription.events | Subscription Service      | Analytics Service       | Subscription lifecycle events   |
| device.events       | Device Service            | Analytics Service       | Device lifecycle events         |
| activation.events   | Activation Service        | Analytics Service       | Activation lifecycle events     |
| reseller.events     | Reseller Service          | Analytics Service       | Reseller lifecycle events       |
| hardware.events     | Hardware Order Service    | Analytics Service       | Hardware order events           |
| content.events      | Content Service           | Search Service          | Content lifecycle events        |
| notification.events | Notification Service      | -                       | Notification delivery           |

> Analytics Service does not consume `video-jobs`, `content.events`, or `notification.events`.

---

## API Endpoints

| Method | Endpoint                              | Description                     |
|--------|---------------------------------------|---------------------------------|
| POST   | /api/v1/analytics/events              | Ingest streaming events         |
| GET    | /api/v1/analytics/users/{userId}      | Fetch user analytics            |
| GET    | /api/v1/analytics/content/{contentId} | Fetch content analytics         |
| GET    | /api/v1/analytics/dashboard           | Admin dashboard metrics         |
| GET    | /api/v1/analytics/reports             | Generate reports                |
| GET    | /api/v1/analytics/real-time           | Real-time metrics               |

**Example Request to Ingest Event**

```bash
curl -X POST http://localhost:8008/api/v1/analytics/events \
-H "Content-Type: application/json" \
-H "Authorization: Bearer <ANALYTICS_API_KEY>" \
-d '{
  "event_type": "stream.started",
  "user_id": "uuid-example",
  "content_id": "content123",
  "device_type": "mobile",
  "country": "PK",
  "timestamp": "2026-03-15T14:30:00Z"
}'




###Database Design

Cassandra Tables

STREAM_EVENTS

Stores all streaming events

event_id UUID (PK)

user_id UUID

content_id STRING

event_type STRING

device_type STRING

device_os STRING

country STRING

city STRING

quality STRING

bitrate INTEGER

buffer_count INTEGER

buffer_duration_ms INTEGER

event_time TIMESTAMP


USER_ANALYTICS_DAILY

Aggregates per-user daily metrics

user_id UUID (PK)

date DATE (PK)

total_watch_time_seconds INTEGER

session_count INTEGER

content_viewed_count INTEGER

live_watch_time_seconds INTEGER

vod_watch_time_seconds INTEGER

most_watched_genre STRING

preferred_device STRING


CONTENT_ANALYTICS_DAILY

Aggregates per-content daily metrics

content_id STRING (PK)

date DATE (PK)

view_count INTEGER

unique_viewers INTEGER

total_watch_time_seconds INTEGER

completion_count INTEGER

avg_watch_percentage DECIMAL

top_country STRING


PLATFORM_METRICS_HOURLY

Stores platform hourly metrics

date DATE (PK)

hour INTEGER (PK)

concurrent_streams INTEGER

active_users INTEGER

new_signups INTEGER

total_stream_starts INTEGER

total_errors INTEGER

avg_stream_quality DECIMAL

avg_startup_time_ms DECIMAL


CDN_METRICS

Tracks CDN performance

edge_location STRING (PK)

timestamp TIMESTAMP (PK)

bytes_transferred BIGINT

request_count INTEGER

cache_hits INTEGER

cache_misses INTEGER

cache_hit_ratio DECIMAL

avg_latency_ms DECIMAL



---

Local Development & Docker Setup

Docker Compose Services

Cassandra: 9042

Redis: 6379

Zookeeper: 2181

Kafka: 9092

Analytics Service: 8008


Steps

1. Clone repo and configure .env:



git clone <repo-url>
cd omni-stream-analytics-service

2. Build Docker images:



docker compose build

3. Start services:



docker compose up

4. Verify Analytics Service:



http://localhost:8008/health


---



Environment Variables

Variable	Description

APP_NAME	Service name
APP_PORT	Service port
DEBUG	Enable debug mode
CASSANDRA_HOST/PORT/KEYSPACE	Cassandra connection details
REDIS_HOST/PORT	Redis connection details
KAFKA_BOOTSTRAP_SERVERS	Kafka broker connection
KAFKA_CONSUMER_GROUP	Kafka consumer group name
ANALYTICS_API_KEY	API key for analytics ingestion



---

Contributing

Fork the repo and create feature branches

Use Python 3.11


--------------
### file structure
omni-stream-analytics-service/
│
├── app/
│   ├── __init__.py
│   ├── main.py                     # FastAPI app entrypoint
│   ├── config.py                   # App configuration
│   ├── db/
│   │   ├── __init__.py
│   │   ├── cassandra.py            # Cassandra connection and helpers
│   │   ├── redis.py                # Redis connection and helpers
│   ├── api/
│   │   ├── __init__.py
│   │   ├── analytics_routes.py     # API endpoints for analytics
│   ├── services/
│   │   ├── __init__.py
│   │   ├── analytics_service.py    # Core logic for analytics
│   ├── models/
│   │   ├── __init__.py
│   │   ├── cassandra_models.py     # Cassandra table schemas
│   │   ├── kafka_models.py         # Kafka event models
│   └── utils/
│       ├── __init__.py
│       ├── kafka_producer.py
│       ├── helpers.py
│
├── tests/
│   ├── __init__.py
│   ├── full_pipeline_test.py       # End-to-end pipeline test
│   ├── test_analytics_service.py   # Unit tests for service
│
├── docker/
│   ├── Dockerfile                  # Docker build for analytics service
│   └── docker-compose.yml          # Compose file for local dev
│
├── .env                            # Environment variables
├── requirements.txt                # Python dependencies
├── README.md                        # Project README
└── .gitignore
