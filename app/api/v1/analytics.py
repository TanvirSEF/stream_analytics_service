import io
import csv
import json
from datetime import datetime, date, timedelta
from typing import Optional
from fastapi import APIRouter, HTTPException, Depends, Query
from fastapi.responses import StreamingResponse
from app.db.async_cassandra import async_execute
from app.db.redis import (
    get_active_streams,
    get_active_users,
    get_trending_content,
    get_cached_dashboard,
    cache_dashboard,
    get_total_revenue,
    get_churn_count,
    get_device_type_stats,
    get_fraud_attempts,
    get_geo_distribution,
    get_country_cities,
    get_genre_stats,
    get_error_type_stats,
    get_avg_stream_quality,
    get_avg_startup_time,
    get_redis_client,
)
from app.services.analytics_service import handle_event
from app.models.events import EventIngestRequest
from app.api.deps import verify_auth, AuthenticatedUser
from app.core.logging import get_logger
from uuid import UUID

logger = get_logger(__name__)

router = APIRouter()


def validate_uuid(value: str, field_name: str):
    try:
        return UUID(value)
    except ValueError:
        raise HTTPException(status_code=422, detail=f"Invalid {field_name} format")


def parse_date(date_str: Optional[str], field_name: str) -> Optional[date]:
    if not date_str:
        return None
    try:
        return datetime.strptime(date_str, "%Y-%m-%d").date()
    except ValueError:
        raise HTTPException(
            status_code=422, detail=f"Invalid {field_name} format. Use YYYY-MM-DD"
        )


@router.post("/events")
async def ingest_event(
    event: EventIngestRequest, auth: AuthenticatedUser = Depends(verify_auth)
):
    if not event.data.get("event_type"):
        raise HTTPException(
            status_code=400, detail="event_type is required in data field"
        )
    try:
        topic = event.data.get("topic", event.topic)
        await handle_event(topic, event.data)
        return {"status": "success", "message": "Event processed"}
    except Exception as e:
        logger.error("Event ingestion failed", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/users/{userId}")
async def get_user_analytics(
    userId: str,
    start_date: Optional[str] = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(None, description="End date (YYYY-MM-DD)"),
    auth: AuthenticatedUser = Depends(verify_auth),
):
    user_uuid = validate_uuid(userId, "userId")
    sd = parse_date(start_date, "start_date")
    ed = parse_date(end_date, "end_date")

    try:
        if sd and ed:
            rows = await async_execute(
                """
                SELECT user_id, date, total_watch_time_seconds,
                       session_count, content_viewed_count,
                       live_watch_time_seconds, vod_watch_time_seconds,
                       most_watched_genre, preferred_device
                FROM user_analytics_daily
                WHERE user_id = %s
                """,
                [user_uuid],
            )
            results = [row for row in rows if sd <= row.date <= ed]
        elif sd:
            rows = await async_execute(
                """
                SELECT user_id, date, total_watch_time_seconds,
                       session_count, content_viewed_count,
                       live_watch_time_seconds, vod_watch_time_seconds,
                       most_watched_genre, preferred_device
                FROM user_analytics_daily
                WHERE user_id = %s
                """,
                [user_uuid],
            )
            results = [row for row in rows if row.date >= sd]
        else:
            rows = await async_execute(
                """
                SELECT user_id, date, total_watch_time_seconds,
                       session_count, content_viewed_count,
                       live_watch_time_seconds, vod_watch_time_seconds,
                       most_watched_genre, preferred_device
                FROM user_analytics_daily
                WHERE user_id = %s
                """,
                [user_uuid],
            )
            results = list(rows)

        if not results:
            raise HTTPException(status_code=404, detail="User analytics not found")

        total_watch = sum(r.total_watch_time_seconds for r in results)
        total_sessions = sum(r.session_count for r in results)
        total_content = sum(r.content_viewed_count for r in results)
        total_live = sum(r.live_watch_time_seconds for r in results)
        total_vod = sum(r.vod_watch_time_seconds for r in results)

        genre_counts = {}
        preferred_devices = {}
        for r in results:
            if r.most_watched_genre:
                genre_counts[r.most_watched_genre] = (
                    genre_counts.get(r.most_watched_genre, 0) + 1
                )
            if r.preferred_device:
                preferred_devices[r.preferred_device] = (
                    preferred_devices.get(r.preferred_device, 0) + 1
                )

        top_genre = max(genre_counts, key=genre_counts.get) if genre_counts else None
        top_device = (
            max(preferred_devices, key=preferred_devices.get)
            if preferred_devices
            else None
        )

        daily_data = [
            {
                "user_id": str(row.user_id),
                "date": str(row.date),
                "total_watch_time_seconds": row.total_watch_time_seconds,
                "session_count": row.session_count,
                "content_viewed_count": row.content_viewed_count,
                "live_watch_time_seconds": row.live_watch_time_seconds,
                "vod_watch_time_seconds": row.vod_watch_time_seconds,
                "most_watched_genre": row.most_watched_genre,
                "preferred_device": row.preferred_device,
            }
            for row in results
        ]

        engagement = {
            "avg_daily_watch_time_seconds": total_watch // len(results)
            if results
            else 0,
            "avg_daily_sessions": round(total_sessions / len(results), 1)
            if results
            else 0,
            "total_days_active": len(results),
            "live_vs_vod_ratio": round(total_live / total_vod, 2)
            if total_vod > 0
            else None,
            "most_watched_genre": top_genre,
            "preferred_device": top_device,
        }

        return {
            "status": "success",
            "data": daily_data,
            "engagement_summary": engagement,
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(
            "Failed to get user analytics", extra={"error": str(e), "user_id": userId}
        )
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/content/{contentId}")
async def get_content_analytics(
    contentId: str,
    start_date: Optional[str] = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(None, description="End date (YYYY-MM-DD)"),
    auth: AuthenticatedUser = Depends(verify_auth),
):
    sd = parse_date(start_date, "start_date")
    ed = parse_date(end_date, "end_date")

    try:
        rows = await async_execute(
            """
            SELECT content_id, date, view_count,
                   unique_viewers, total_watch_time_seconds,
                   completion_count, avg_watch_percentage,
                   top_country
            FROM content_analytics_daily
            WHERE content_id = %s
            """,
            [contentId],
        )
        results = list(rows)

        if sd:
            results = [r for r in results if r.date >= sd]
        if ed:
            results = [r for r in results if r.date <= ed]

        if not results:
            raise HTTPException(status_code=404, detail="Content analytics not found")

        total_views = sum(r.view_count for r in results)
        total_watch = sum(r.total_watch_time_seconds for r in results)
        total_completions = sum(r.completion_count for r in results)
        avg_pct = sum(float(r.avg_watch_percentage) for r in results) / len(results)

        country_counts = {}
        for r in results:
            if r.top_country:
                country_counts[r.top_country] = (
                    country_counts.get(r.top_country, 0) + r.view_count
                )

        daily_data = [
            {
                "content_id": str(row.content_id),
                "date": str(row.date),
                "view_count": row.view_count,
                "unique_viewers": row.unique_viewers,
                "total_watch_time_seconds": row.total_watch_time_seconds,
                "completion_count": row.completion_count,
                "avg_watch_percentage": float(row.avg_watch_percentage)
                if row.avg_watch_percentage
                else 0.0,
                "top_country": row.top_country,
            }
            for row in results
        ]

        popularity = {
            "total_views": total_views,
            "total_watch_time_seconds": total_watch,
            "total_completions": total_completions,
            "avg_watch_percentage": round(avg_pct, 2),
            "completion_rate": round(total_completions / total_views, 4)
            if total_views > 0
            else 0.0,
            "top_countries": dict(
                sorted(country_counts.items(), key=lambda x: x[1], reverse=True)[:5]
            ),
        }

        return {
            "status": "success",
            "data": daily_data,
            "popularity_summary": popularity,
        }
    except HTTPException:
        raise
    except Exception as e:
        logger.error(
            "Failed to get content analytics",
            extra={"error": str(e), "content_id": contentId},
        )
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/dashboard")
async def get_dashboard(
    start_date: Optional[str] = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(None, description="End date (YYYY-MM-DD)"),
    auth: AuthenticatedUser = Depends(verify_auth),
):
    try:
        sd = parse_date(start_date, "start_date")
        ed = parse_date(end_date, "end_date")
        redis = get_redis_client()

        if redis and not sd and not ed:
            cached = get_cached_dashboard()
            if cached:
                data = json.loads(cached) if isinstance(cached, str) else cached
                return {"status": "success", "data": data, "source": "cache"}

        now = datetime.utcnow()
        today = now.date()

        query_date_start = sd or today
        query_date_end = ed or today

        rows = await async_execute(
            """
            SELECT date, hour, concurrent_streams, active_users,
                   new_signups, total_errors, total_revenue,
                   total_stream_starts, avg_stream_quality, avg_startup_time_ms
            FROM platform_metrics_hourly
            WHERE date = %s
            """,
            (today,),
        )
        hourly_rows = list(rows)

        total_revenue = sum(
            float(r.total_revenue) for r in hourly_rows if r.total_revenue
        )
        total_signups = sum(r.new_signups for r in hourly_rows)
        total_errors = sum(r.total_errors for r in hourly_rows)
        total_starts = sum(r.total_stream_starts for r in hourly_rows)

        dashboard = {
            "timestamp": now.isoformat(),
            "date_range": {"start": str(query_date_start), "end": str(query_date_end)},
            "real_time": {
                "active_streams": get_active_streams(),
                "active_users": get_active_users(),
                "trending_content": get_trending_content(limit=10),
            },
            "daily_summary": {
                "total_revenue": total_revenue,
                "new_signups": total_signups,
                "total_errors": total_errors,
                "total_stream_starts": total_starts,
                "avg_stream_quality": get_avg_stream_quality(),
                "avg_startup_time_ms": get_avg_startup_time(),
            },
            "device_stats": get_device_type_stats(),
            "geographic_summary": get_geo_distribution(),
            "genre_stats": get_genre_stats(limit=10),
        }

        if redis and not sd and not ed:
            cache_dashboard(json.dumps(dashboard, default=str), ttl=60)

        return {"status": "success", "data": dashboard, "source": "cassandra"}

    except Exception as e:
        logger.error("Failed to get dashboard", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/reports")
async def get_reports(
    start_date: Optional[str] = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(None, description="End date (YYYY-MM-DD)"),
    period: Optional[str] = Query(
        None, description="Aggregation period: daily, weekly, monthly"
    ),
    format: Optional[str] = Query(None, description="Export format: csv, pdf"),
    auth: AuthenticatedUser = Depends(verify_auth),
):
    try:
        now = datetime.utcnow()

        sd = parse_date(start_date, "start_date")
        ed = parse_date(end_date, "end_date")

        if not sd:
            sd = now.date() - timedelta(days=1)
        if not ed:
            ed = now.date()

        current = sd
        all_rows = []
        while current <= ed:
            try:
                rows = await async_execute(
                    """
                    SELECT date, hour, total_revenue, total_errors,
                           new_signups, total_stream_starts,
                           concurrent_streams, active_users
                    FROM platform_metrics_hourly
                    WHERE date = %s
                    """,
                    (current,),
                )
                all_rows.extend(list(rows))
            except Exception:
                pass
            current += timedelta(days=1)

        hourly_data = [
            {
                "date": str(row.date),
                "hour": row.hour,
                "total_revenue": float(row.total_revenue) if row.total_revenue else 0.0,
                "total_errors": row.total_errors,
                "new_signups": row.new_signups,
                "total_stream_starts": row.total_stream_starts,
                "concurrent_streams": row.concurrent_streams,
                "active_users": row.active_users,
            }
            for row in all_rows
        ]

        if period == "weekly":
            weekly_data = {}
            for row in hourly_data:
                row_date = datetime.strptime(row["date"], "%Y-%m-%d").date()
                week_start = row_date - timedelta(days=row_date.weekday())
                week_key = str(week_start)
                if week_key not in weekly_data:
                    weekly_data[week_key] = {
                        "revenue": 0,
                        "errors": 0,
                        "signups": 0,
                        "stream_starts": 0,
                        "hours": 0,
                    }
                weekly_data[week_key]["revenue"] += row["total_revenue"]
                weekly_data[week_key]["errors"] += row["total_errors"]
                weekly_data[week_key]["signups"] += row["new_signups"]
                weekly_data[week_key]["stream_starts"] += row["total_stream_starts"]
                weekly_data[week_key]["hours"] += 1
            aggregated = [
                {"week_starting": k, **v} for k, v in sorted(weekly_data.items())
            ]
        elif period == "monthly":
            monthly_data = {}
            for row in hourly_data:
                row_date = datetime.strptime(row["date"], "%Y-%m-%d").date()
                month_key = row_date.strftime("%Y-%m")
                if month_key not in monthly_data:
                    monthly_data[month_key] = {
                        "revenue": 0,
                        "errors": 0,
                        "signups": 0,
                        "stream_starts": 0,
                        "hours": 0,
                    }
                monthly_data[month_key]["revenue"] += row["total_revenue"]
                monthly_data[month_key]["errors"] += row["total_errors"]
                monthly_data[month_key]["signups"] += row["new_signups"]
                monthly_data[month_key]["stream_starts"] += row["total_stream_starts"]
                monthly_data[month_key]["hours"] += 1
            aggregated = [{"month": k, **v} for k, v in sorted(monthly_data.items())]
        else:
            aggregated = None

        report = {
            "date_range": {"start": str(sd), "end": str(ed)},
            "summary": {
                "total_revenue": get_total_revenue(),
                "churn_count": get_churn_count(),
                "fraud_attempts": get_fraud_attempts(),
                "device_stats": get_device_type_stats(),
                "active_streams": get_active_streams(),
                "active_users": get_active_users(),
                "avg_stream_quality": get_avg_stream_quality(),
                "avg_startup_time_ms": get_avg_startup_time(),
            },
            "hourly_breakdown": hourly_data,
        }

        if aggregated:
            report["aggregated_breakdown"] = aggregated
            report["aggregation_period"] = period

        if format == "csv":
            return _export_csv(report)
        elif format == "pdf":
            return _export_pdf(report)

        return {"status": "success", "data": report}

    except HTTPException:
        raise
    except Exception as e:
        logger.error("Failed to get reports", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=str(e))


def _export_csv(report: dict):
    output = io.StringIO()
    writer = csv.writer(output)

    writer.writerow(["Omni Stream Analytics Report"])
    writer.writerow(
        [
            "Date Range",
            report.get("date_range", {}).get("start", ""),
            "to",
            report.get("date_range", {}).get("end", ""),
        ]
    )
    writer.writerow([])

    summary = report.get("summary", {})
    writer.writerow(["Summary Metrics"])
    writer.writerow(["Metric", "Value"])
    writer.writerow(["Total Revenue", summary.get("total_revenue", 0)])
    writer.writerow(["Active Streams", summary.get("active_streams", 0)])
    writer.writerow(["Active Users", summary.get("active_users", 0)])
    writer.writerow(["Churn Count", summary.get("churn_count", 0)])
    writer.writerow(["Fraud Attempts", summary.get("fraud_attempts", 0)])
    writer.writerow(["Avg Stream Quality", summary.get("avg_stream_quality", 0)])
    writer.writerow(["Avg Startup Time (ms)", summary.get("avg_startup_time_ms", 0)])
    writer.writerow([])

    device_stats = summary.get("device_stats", {})
    if device_stats:
        writer.writerow(["Device Statistics"])
        writer.writerow(["Device Type", "Count"])
        for dtype, count in device_stats.items():
            writer.writerow([dtype, count])
        writer.writerow([])

    hourly = report.get("hourly_breakdown", [])
    if hourly:
        writer.writerow(["Hourly Breakdown"])
        writer.writerow(
            [
                "Date",
                "Hour",
                "Revenue",
                "Errors",
                "New Signups",
                "Stream Starts",
                "Concurrent Streams",
                "Active Users",
            ]
        )
        for row in hourly:
            writer.writerow(
                [
                    row.get("date", ""),
                    row.get("hour", ""),
                    row.get("total_revenue", 0),
                    row.get("total_errors", 0),
                    row.get("new_signups", 0),
                    row.get("total_stream_starts", 0),
                    row.get("concurrent_streams", 0),
                    row.get("active_users", 0),
                ]
            )

    output.seek(0)
    headers = {
        "Content-Disposition": f"attachment; filename=analytics_report_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.csv"
    }
    return StreamingResponse(
        io.BytesIO(output.getvalue().encode("utf-8")),
        media_type="text/csv",
        headers=headers,
    )


def _export_pdf(report: dict):
    from fpdf import FPDF, XPos, YPos

    pdf = FPDF()
    pdf.add_page()
    pdf.set_font("Helvetica", "B", 16)
    pdf.cell(0, 10, "Omni Stream Analytics Report", new_x=XPos.LMARGIN, new_y=YPos.NEXT, align="C")
    pdf.set_font("Helvetica", "", 10)

    dr = report.get("date_range", {})
    pdf.cell(
        0,
        8,
        f"Date Range: {dr.get('start', '')} to {dr.get('end', '')}",
        new_x=XPos.LMARGIN,
        new_y=YPos.NEXT,
        align="C",
    )
    pdf.ln(5)

    summary = report.get("summary", {})
    pdf.set_font("Helvetica", "B", 12)
    pdf.cell(0, 8, "Summary Metrics", new_x=XPos.LMARGIN, new_y=YPos.NEXT)
    pdf.set_font("Helvetica", "", 10)

    metrics = [
        ("Total Revenue", f"{summary.get('total_revenue', 0):.2f}"),
        ("Active Streams", str(summary.get("active_streams", 0))),
        ("Active Users", str(summary.get("active_users", 0))),
        ("Churn Count", str(summary.get("churn_count", 0))),
        ("Fraud Attempts", str(summary.get("fraud_attempts", 0))),
        ("Avg Stream Quality", f"{summary.get('avg_stream_quality', 0):.2f}"),
        ("Avg Startup Time (ms)", f"{summary.get('avg_startup_time_ms', 0):.1f}"),
    ]

    for label, value in metrics:
        pdf.cell(80, 6, label, border=1)
        pdf.cell(40, 6, value, border=1, new_x=XPos.LMARGIN, new_y=YPos.NEXT)

    pdf.ln(5)
    device_stats = summary.get("device_stats", {})
    if device_stats:
        pdf.set_font("Helvetica", "B", 12)
        pdf.cell(0, 8, "Device Statistics", new_x=XPos.LMARGIN, new_y=YPos.NEXT)
        pdf.set_font("Helvetica", "", 10)
        for dtype, count in device_stats.items():
            pdf.cell(80, 6, str(dtype), border=1)
            pdf.cell(40, 6, str(count), border=1, new_x=XPos.LMARGIN, new_y=YPos.NEXT)

    pdf.ln(5)
    hourly = report.get("hourly_breakdown", [])
    if hourly:
        pdf.set_font("Helvetica", "B", 12)
        pdf.cell(0, 8, "Hourly Breakdown (first 24 rows)", new_x=XPos.LMARGIN, new_y=YPos.NEXT)
        pdf.set_font("Helvetica", "", 8)

        col_widths = [25, 12, 25, 18, 22, 25, 30, 25]
        headers_list = [
            "Date",
            "Hr",
            "Revenue",
            "Errors",
            "Signups",
            "Starts",
            "Concurrent",
            "Users",
        ]
        for i, h in enumerate(headers_list):
            pdf.cell(col_widths[i], 6, h, border=1)
        pdf.ln()

        for row in hourly[:24]:
            vals = [
                str(row.get("date", ""))[:10],
                str(row.get("hour", "")),
                f"{row.get('total_revenue', 0):.2f}",
                str(row.get("total_errors", 0)),
                str(row.get("new_signups", 0)),
                str(row.get("total_stream_starts", 0)),
                str(row.get("concurrent_streams", 0)),
                str(row.get("active_users", 0)),
            ]
            for i, v in enumerate(vals):
                pdf.cell(col_widths[i], 6, v, border=1)
            pdf.ln()

    pdf_bytes = pdf.output()
    filename = f"analytics_report_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.pdf"
    return StreamingResponse(
        io.BytesIO(pdf_bytes),
        media_type="application/pdf",
        headers={"Content-Disposition": f"attachment; filename={filename}"},
    )


@router.get("/real-time")
async def get_real_time_metrics(auth: AuthenticatedUser = Depends(verify_auth)):
    try:
        real_time = {
            "timestamp": datetime.utcnow().isoformat(),
            "active_streams": get_active_streams(),
            "active_users": get_active_users(),
            "trending_content": get_trending_content(limit=10),
            "device_stats": get_device_type_stats(),
            "churn_count": get_churn_count(),
            "fraud_attempts": get_fraud_attempts(),
            "total_revenue": get_total_revenue(),
            "avg_stream_quality": get_avg_stream_quality(),
            "avg_startup_time_ms": get_avg_startup_time(),
            "geographic_summary": get_geo_distribution(),
            "genre_stats": get_genre_stats(limit=10),
            "error_type_stats": get_error_type_stats(),
        }
        return {"status": "success", "data": real_time}
    except Exception as e:
        logger.error("Failed to get real-time metrics", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/geographic")
async def get_geographic_distribution(
    start_date: Optional[str] = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(None, description="End date (YYYY-MM-DD)"),
    country: Optional[str] = Query(None, description="Filter by specific country"),
    auth: AuthenticatedUser = Depends(verify_auth),
):
    try:
        now = datetime.utcnow()
        sd = parse_date(start_date, "start_date") or (now.date() - timedelta(days=7))
        ed = parse_date(end_date, "end_date") or now.date()

        redis_geo = get_geo_distribution()

        result = {
            "date_range": {"start": str(sd), "end": str(ed)},
            "realtime_distribution": redis_geo,
        }

        if country:
            result["country_cities"] = get_country_cities(country)

            cassandra_data = []
            current = sd
            while current <= ed:
                try:
                    rows = await async_execute(
                        """
                        SELECT country, city, viewer_count, stream_count,
                               total_watch_time_seconds
                        FROM geographic_metrics_daily
                        WHERE date = %s AND country = %s
                        """,
                        (current, country),
                    )
                    for row in rows:
                        cassandra_data.append(
                            {
                                "date": str(current),
                                "country": row.country,
                                "city": row.city,
                                "viewer_count": row.viewer_count,
                                "stream_count": row.stream_count,
                                "total_watch_time_seconds": row.total_watch_time_seconds,
                            }
                        )
                except Exception:
                    pass
                current += timedelta(days=1)
            result["country_detail"] = cassandra_data
        else:
            all_geo = []
            current = sd
            while current <= ed:
                try:
                    rows = await async_execute(
                        """
                        SELECT country, city, viewer_count, stream_count,
                               total_watch_time_seconds
                        FROM geographic_metrics_daily
                        WHERE date = %s
                        """,
                        (current,),
                    )
                    for row in rows:
                        all_geo.append(
                            {
                                "date": str(current),
                                "country": row.country,
                                "city": row.city,
                                "viewer_count": row.viewer_count,
                                "stream_count": row.stream_count,
                                "total_watch_time_seconds": row.total_watch_time_seconds,
                            }
                        )
                except Exception:
                    pass
                current += timedelta(days=1)

            country_agg = {}
            for entry in all_geo:
                c = entry["country"]
                if c not in country_agg:
                    country_agg[c] = {"stream_count": 0, "total_watch_time_seconds": 0}
                country_agg[c]["stream_count"] += entry["stream_count"]
                country_agg[c]["total_watch_time_seconds"] += entry[
                    "total_watch_time_seconds"
                ]

            result["countries"] = dict(
                sorted(
                    country_agg.items(),
                    key=lambda x: x[1]["stream_count"],
                    reverse=True,
                )
            )
            result["daily_detail"] = all_geo

        return {"status": "success", "data": result}

    except Exception as e:
        logger.error("Failed to get geographic distribution", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/cdn")
async def get_cdn_metrics(
    start_date: Optional[str] = Query(None, description="Start date for CDN metrics"),
    auth: AuthenticatedUser = Depends(verify_auth),
):
    try:
        rows = await async_execute("""
            SELECT edge_location, timestamp, bytes_transferred,
                   request_count, cache_hits, cache_misses,
                   cache_hit_ratio, avg_latency_ms
            FROM cdn_metrics
            LIMIT 1000
        """)

        cdn_data = [
            {
                "edge_location": row.edge_location,
                "timestamp": str(row.timestamp),
                "bytes_transferred": row.bytes_transferred,
                "request_count": row.request_count,
                "cache_hits": row.cache_hits,
                "cache_misses": row.cache_misses,
                "cache_hit_ratio": float(row.cache_hit_ratio)
                if row.cache_hit_ratio
                else 0.0,
                "avg_latency_ms": float(row.avg_latency_ms)
                if row.avg_latency_ms
                else 0.0,
            }
            for row in rows
        ]

        total_requests = sum(d["request_count"] for d in cdn_data)
        total_bytes = sum(d["bytes_transferred"] for d in cdn_data)
        total_cache_hits = sum(d["cache_hits"] for d in cdn_data)
        avg_cache_ratio = (
            total_cache_hits / total_requests if total_requests > 0 else 0.0
        )
        avg_latency = (
            sum(d["avg_latency_ms"] for d in cdn_data) / len(cdn_data)
            if cdn_data
            else 0.0
        )

        edge_summary = {}
        for d in cdn_data:
            loc = d["edge_location"]
            if loc not in edge_summary:
                edge_summary[loc] = {
                    "requests": 0,
                    "bytes": 0,
                    "cache_hits": 0,
                    "latency_sum": 0.0,
                    "count": 0,
                }
            edge_summary[loc]["requests"] += d["request_count"]
            edge_summary[loc]["bytes"] += d["bytes_transferred"]
            edge_summary[loc]["cache_hits"] += d["cache_hits"]
            edge_summary[loc]["latency_sum"] += d["avg_latency_ms"]
            edge_summary[loc]["count"] += 1

        for loc in edge_summary:
            es = edge_summary[loc]
            es["avg_latency_ms"] = (
                round(es["latency_sum"] / es["count"], 2) if es["count"] > 0 else 0.0
            )
            es["cache_hit_ratio"] = (
                round(es["cache_hits"] / es["requests"], 4)
                if es["requests"] > 0
                else 0.0
            )
            del es["latency_sum"]
            del es["count"]

        return {
            "status": "success",
            "data": {
                "summary": {
                    "total_requests": total_requests,
                    "total_bytes_transferred": total_bytes,
                    "total_cache_hits": total_cache_hits,
                    "avg_cache_hit_ratio": round(avg_cache_ratio, 4),
                    "avg_latency_ms": round(avg_latency, 2),
                    "edge_locations": len(edge_summary),
                },
                "edge_summary": edge_summary,
                "recent_records": cdn_data[:100],
            },
        }
    except Exception as e:
        logger.error("Failed to get CDN metrics", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/churn")
async def get_churn_report(
    start_date: Optional[str] = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(None, description="End date (YYYY-MM-DD)"),
    auth: AuthenticatedUser = Depends(verify_auth),
):
    try:
        now = datetime.utcnow()
        sd = parse_date(start_date, "start_date")
        ed = parse_date(end_date, "end_date")

        churn_counter = get_churn_count()

        cancelled = await async_execute("""
            SELECT subscription_id, user_id, plan_name,
                   cancellation_reason, status, event_type, created_at
            FROM subscription_analytics
            WHERE status = 'cancelled'
            ALLOW FILTERING
        """)
        cancelled_list = [
            {
                "subscription_id": str(row.subscription_id),
                "user_id": str(row.user_id),
                "plan_name": row.plan_name,
                "cancellation_reason": row.cancellation_reason,
                "status": row.status,
                "event_type": row.event_type,
                "created_at": str(row.created_at),
            }
            for row in cancelled
        ]

        expired = await async_execute("""
            SELECT subscription_id, user_id, plan_name,
                   status, event_type, created_at
            FROM subscription_analytics
            WHERE status = 'expired'
            ALLOW FILTERING
        """)
        expired_list = [
            {
                "subscription_id": str(row.subscription_id),
                "user_id": str(row.user_id),
                "plan_name": row.plan_name,
                "status": row.status,
                "event_type": row.event_type,
                "created_at": str(row.created_at),
            }
            for row in expired
        ]

        if sd:
            cancelled_list = [c for c in cancelled_list if c["created_at"] >= str(sd)]
            expired_list = [e for e in expired_list if e["created_at"] >= str(sd)]
        if ed:
            cancelled_list = [
                c for c in cancelled_list if c["created_at"] <= str(ed) + " 23:59:59"
            ]
            expired_list = [
                e for e in expired_list if e["created_at"] <= str(ed) + " 23:59:59"
            ]

        reason_counts = {}
        plan_counts = {}
        for c in cancelled_list:
            reason = c.get("cancellation_reason") or "unspecified"
            reason_counts[reason] = reason_counts.get(reason, 0) + 1
            plan = c.get("plan_name") or "unknown"
            plan_counts[plan] = plan_counts.get(plan, 0) + 1

        return {
            "status": "success",
            "data": {
                "total_churn_count": churn_counter,
                "cancelled_subscriptions": len(cancelled_list),
                "expired_subscriptions": len(expired_list),
                "cancellation_by_reason": dict(
                    sorted(reason_counts.items(), key=lambda x: x[1], reverse=True)
                ),
                "cancellation_by_plan": dict(
                    sorted(plan_counts.items(), key=lambda x: x[1], reverse=True)
                ),
                "recent_cancellations": cancelled_list[:50],
                "recent_expirations": expired_list[:50],
            },
        }
    except Exception as e:
        logger.error("Failed to get churn report", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/errors")
async def get_error_report(
    start_date: Optional[str] = Query(None, description="Start date (YYYY-MM-DD)"),
    end_date: Optional[str] = Query(None, description="End date (YYYY-MM-DD)"),
    error_type: Optional[str] = Query(None, description="Filter by error type"),
    auth: AuthenticatedUser = Depends(verify_auth),
):
    try:
        now = datetime.utcnow()
        sd = parse_date(start_date, "start_date") or (now.date() - timedelta(days=7))
        ed = parse_date(end_date, "end_date") or now.date()

        redis_error_types = get_error_type_stats()
        fraud_count = get_fraud_attempts()

        error_records = await async_execute("""
            SELECT error_id, error_type, error_source, error_message,
                   user_id, content_id, device_type, country, created_at
            FROM error_reports
            LIMIT 500
        """)

        errors = [
            {
                "error_id": str(row.error_id),
                "error_type": row.error_type,
                "error_source": row.error_source,
                "error_message": row.error_message,
                "user_id": str(row.user_id) if row.user_id else None,
                "content_id": row.content_id,
                "device_type": row.device_type,
                "country": row.country,
                "created_at": str(row.created_at),
            }
            for row in error_records
        ]

        if error_type:
            errors = [e for e in errors if e["error_type"] == error_type]

        type_counts = {}
        source_counts = {}
        for e in errors:
            type_counts[e["error_type"]] = type_counts.get(e["error_type"], 0) + 1
            source_counts[e["error_source"]] = (
                source_counts.get(e["error_source"], 0) + 1
            )

        hourly_rows = []
        current = sd
        while current <= ed:
            try:
                rows = await async_execute(
                    """
                    SELECT date, hour, total_errors
                    FROM platform_metrics_hourly
                    WHERE date = %s
                    """,
                    (current,),
                )
                hourly_rows.extend(
                    [
                        {
                            "date": str(r.date),
                            "hour": r.hour,
                            "total_errors": r.total_errors,
                        }
                        for r in rows
                    ]
                )
            except Exception:
                pass
            current += timedelta(days=1)

        return {
            "status": "success",
            "data": {
                "date_range": {"start": str(sd), "end": str(ed)},
                "error_type_distribution": redis_error_types,
                "fraud_attempts": fraud_count,
                "errors_by_type": dict(
                    sorted(type_counts.items(), key=lambda x: x[1], reverse=True)
                ),
                "errors_by_source": dict(
                    sorted(source_counts.items(), key=lambda x: x[1], reverse=True)
                ),
                "hourly_error_trend": hourly_rows,
                "recent_errors": errors[:100],
            },
        }
    except Exception as e:
        logger.error("Failed to get error report", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/genres")
async def get_genre_analytics(
    limit: int = Query(20, description="Number of top genres to return"),
    auth: AuthenticatedUser = Depends(verify_auth),
):
    try:
        genre_data = get_genre_stats(limit=limit)
        genres = [{"genre": g, "count": int(s)} for g, s in genre_data]
        return {"status": "success", "data": genres}
    except Exception as e:
        logger.error("Failed to get genre analytics", extra={"error": str(e)})
        raise HTTPException(status_code=500, detail=str(e))
