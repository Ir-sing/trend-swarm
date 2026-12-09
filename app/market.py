import json
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import httpx
from sqlalchemy import func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.connectors import ConnectorFailure, ResourceConnectorEngine
from app.models import MarketOrderWatch
from app.usage import metered_stream


WB_ORDERS_URL = "https://seller-analytics-api.wildberries.ru/api/v2/search-report/product/orders"
ACCOUNT_REQUEST_INTERVAL = timedelta(hours=1)
REPORT_UPDATE_INTERVAL = timedelta(hours=2)
WB_REPORT_ZONE = ZoneInfo("Europe/Moscow")


async def fetch_wb_orders(client: httpx.AsyncClient, token: str, sku: int, query: str, first: date, last: date) -> list[dict]:
    payload = {"period": {"start": first.isoformat(), "end": last.isoformat()}, "nmId": sku, "searchTexts": [query]}
    async with metered_stream(client, "market", "POST", WB_ORDERS_URL, json=payload,
                              headers={"Authorization": token}, follow_redirects=False) as response:
        if response.status_code != 200:
            raise ConnectorFailure(f"WB Analytics: HTTP {response.status_code}")
        body = bytearray()
        async for part in response.aiter_bytes(chunk_size=16384):
            body.extend(part)
            if len(body) > 65536:
                raise ConnectorFailure("WB Analytics: ответ превысил лимит для одного товара и запроса")
    data = json.loads(body)
    rows = (data.get("data") or {}).get("items") if isinstance(data, dict) else None
    if not isinstance(rows, list):
        raise ConnectorFailure("WB Analytics: нет массива поисковых запросов")
    points = {}
    for row in rows:
        if not isinstance(row, dict) or row.get("text") != query:
            continue
        for day in row.get("dateItems") or ():
            measured = date.fromisoformat(day["dt"])
            orders = day.get("orders")
            if not first <= measured <= last or type(orders) is not int or orders < 0 or day["dt"] in points:
                raise ConnectorFailure("WB Analytics: неверная дата или число заказов")
            points[day["dt"]] = orders
    return [{"date": measured, "orders": orders} for measured, orders in sorted(points.items())]


async def refresh_market_orders(db: AsyncSession, now: datetime):
    watch = MarketOrderWatch
    latest = await db.scalar(select(func.max(watch.last_attempted_at)))
    if latest and now - latest < ACCOUNT_REQUEST_INTERVAL:
        return
    due = (await db.scalars(select(watch).where(or_(watch.last_attempted_at.is_(None),
        watch.last_attempted_at <= now - REPORT_UPDATE_INTERVAL,
    )).order_by(watch.last_attempted_at.asc().nullsfirst(), watch.phenomenon_id, watch.sku).limit(1))).first()
    if due is None:
        return
    credential = await ResourceConnectorEngine.get_credentials(db, "wb_analytics")
    token = (credential.api_key_or_token or "").strip() if credential else ""
    if not token:
        return
    # One seller quota is shared by all configured products and worker processes.
    await db.execute(text("SELECT pg_advisory_xact_lock(76393202)"))
    latest = await db.scalar(select(func.max(watch.last_attempted_at)))
    if latest and now - latest < ACCOUNT_REQUEST_INTERVAL:
        await db.rollback()
        return
    due.last_attempted_at = now
    await db.commit()
    last = now.astimezone(WB_REPORT_ZONE).date() - timedelta(days=1)
    try:
        async with httpx.AsyncClient(timeout=15) as client:
            observations = await fetch_wb_orders(client, token, due.sku, due.search_text, last - timedelta(days=6), last)
    except (ConnectorFailure, httpx.HTTPError, ValueError, TypeError, KeyError) as exc:
        due.last_error = str(exc) if isinstance(exc, ConnectorFailure) else f"WB Analytics: {type(exc).__name__}"
    else:
        history = {point["date"]: point for point in due.points or ()}
        # A new measured value can correct an earlier report. Omitted dates bring no new measurement.
        history.update((point["date"], point) for point in observations)
        due.points = [history[day] for day in sorted(history)]
        due.last_success_at, due.last_error = now, None
    await db.commit()
