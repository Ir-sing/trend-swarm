"""Measure trend quality on a reviewed corpus and crawl success in a fixed period."""
import argparse
import asyncio
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from sqlalchemy import DateTime, cast, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import AsyncSessionLocal, engine
from app.math_engine import TrendMathEngine, event_time, joined_coverage
from app.models import SCAN_COVERAGE_VERSION, BaselineObservation, PendingSourceScan, Resource, SourceScan

TARGET = 0.98
# One-sided 95% Wilson lower bound. Keep the point estimate and its denominator visible.
Z_95 = 1.6448536269514722


def metric(successes: int, total: int) -> dict:
    if total == 0:
        return {"successes": 0, "total": 0, "estimate": None, "lower_95": None, "target_supported": False}
    p = successes / total
    z2 = Z_95 ** 2
    radius = Z_95 * (p * (1 - p) / total + z2 / (4 * total ** 2)) ** 0.5
    lower = max(0.0, (p + z2 / (2 * total) - radius) / (1 + z2 / total))
    return {"successes": successes, "total": total, "estimate": p, "lower_95": lower,
            "target_supported": lower >= TARGET}


def labelled_quality(rows: list[dict]) -> dict:
    seen = set()
    published = expected = hits = 0
    for row in rows:
        key = row.get("case_id")
        if not isinstance(key, str) or not key or key in seen:
            raise ValueError("case_id должен быть уникальным и непустым")
        seen.add(key)
        emitted, true = row.get("published"), row.get("verified")
        if type(emitted) is not bool or type(true) is not bool:
            raise ValueError("published и verified должны быть bool")
        published += emitted
        expected += true
        hits += emitted and true
    return {"precision": metric(hits, published), "recall": metric(hits, expected)}


async def source_reliability(db: AsyncSession, start: datetime, end: datetime) -> dict:
    total, successes, comparable, sources = (await db.execute(select(
        func.count(), func.count().filter(SourceScan.succeeded.is_(True)),
        func.count().filter(SourceScan.comparable.is_(True), SourceScan.covered_from.is_not(None)),
        func.count(SourceScan.source_id.distinct()),
    ).where(
        SourceScan.scanned_at >= start, SourceScan.scanned_at < end,
        SourceScan.coverage_version == SCAN_COVERAGE_VERSION, SourceScan.succeeded.is_not(None),
    ))).one()
    diagnosis = func.coalesce(SourceScan.diagnosis, "Причина не записана")
    issues = (await db.execute(select(diagnosis, func.count()).where(
        SourceScan.scanned_at >= start, SourceScan.scanned_at < end,
        SourceScan.coverage_version == SCAN_COVERAGE_VERSION, SourceScan.comparable.is_(False),
    ).group_by(diagnosis).order_by(func.count().desc(), diagnosis))).all()
    pending = await db.scalar(select(func.count()).select_from(PendingSourceScan)
                              .join(SourceScan, SourceScan.id == PendingSourceScan.scan_id).where(
                                  SourceScan.scanned_at >= start, SourceScan.scanned_at < end,
                                  SourceScan.coverage_version == SCAN_COVERAGE_VERSION))
    active = select(Resource.id).where(Resource.is_active.is_(True))
    active_count = await db.scalar(select(func.count()).select_from(active.subquery()))
    obs = BaselineObservation
    measured_at = cast(obs.frequency_activity["measured_at"].as_string(), DateTime(timezone=True))
    assessed = await db.scalar(select(func.count()).select_from(obs).where(
        obs.id == obs.cluster_id, measured_at >= start, measured_at < end,
        obs.frequency_activity["coverage_version"].as_integer() == SCAN_COVERAGE_VERSION,
    ))
    step = timedelta(days=1)
    first = TrendMathEngine.day_start(start)
    if first < start:
        first += step
    windows = max(0, (TrendMathEngine.day_start(end).date() - first.date()).days)
    covered = 0
    sources_with_history = 0
    if active_count and windows:
        ranges = (await db.execute(select(SourceScan.source_id, SourceScan.covered_from, SourceScan.scanned_at)
                  .where(SourceScan.source_id.in_(active), SourceScan.scanned_at >= start, SourceScan.covered_from < end,
                         SourceScan.coverage_version == SCAN_COVERAGE_VERSION, SourceScan.succeeded.is_(True),
                         SourceScan.comparable.is_(True), SourceScan.covered_from.is_not(None))
                  .order_by(SourceScan.covered_from))).all()
        for periods in joined_coverage(ranges).values():
            consecutive = 0
            ready = False
            for i in range(windows):
                if any(left <= first + step * i and first + step * (i + 1) <= right for left, right in periods):
                    covered += 1
                    consecutive += 1
                    ready = ready or consecutive >= TrendMathEngine.MIN_OBSERVATION_DAYS
                else:
                    consecutive = 0
            sources_with_history += ready
    return {
        "scouts": metric(successes, total),
        "source_windows": metric(covered, int(active_count or 0) * windows),
        "comparable_source_checks": metric(comparable, total),
        "sources_attempted": sources,
        "pending_analysis": pending,
        "coverage_issues": dict(issues),
        "completed_calendar_days": windows,
        "sources_with_minimum_history": sources_with_history,
        "assessed_phenomena": assessed,
    }


def refresh_reliability(rows: list[dict]) -> dict:
    samples = {}
    for row in rows:
        identifier, success = row.get("sample_id"), row.get("succeeded")
        if not isinstance(identifier, str) or not identifier or identifier in samples or type(success) is not bool:
            raise ValueError("Для обновления нужны уникальный sample_id и succeeded типа bool")
        samples[identifier] = success
    return metric(sum(samples.values()), len(samples))


def read_rows(path: Path | None) -> list:
    if path is None:
        return []
    rows = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise ValueError("Входной файл должен содержать JSON-массив записей")
    return rows


async def report(start, end, labels, refreshes):
    async with AsyncSessionLocal() as db:
        coverage = await source_reliability(db, start, end)
    await engine.dispose()
    quality = labelled_quality(labels)
    freshness = refresh_reliability(refreshes)
    elapsed_days = (end.astimezone(timezone.utc) - start.astimezone(timezone.utc)) // TrendMathEngine.DAY
    history_ready = (elapsed_days >= TrendMathEngine.MIN_OBSERVATION_DAYS and coverage["assessed_phenomena"] > 0)
    stability_supported = (coverage["scouts"]["target_supported"]
                           and coverage["source_windows"]["target_supported"]
                           and coverage["comparable_source_checks"]["target_supported"]
                           and freshness["target_supported"])
    return {
        "period": {"from": start.isoformat(), "to": end.isoformat()},
        "target": TARGET,
        "measurement_parameters": {"frequency": "calendar_day", "time_zone": str(TrendMathEngine.DAY_ZONE),
                                   "growth_metric": "daily_cumulative_second_difference",
                                   "minimum_observation_days": TrendMathEngine.MIN_OBSERVATION_DAYS},
        **quality,
        **coverage,
        "feed_refresh": freshness,
        "elapsed_observation_days": elapsed_days,
        "observation_history_ready": history_ready,
        "stability_target_supported": stability_supported,
        "release_target_supported": history_ready and stability_supported and all(item["target_supported"] for item in quality.values()),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from", dest="since", required=True, help="Начало периода ISO 8601")
    parser.add_argument("--to", required=True, help="Конец периода ISO 8601")
    parser.add_argument("--labels", type=Path, help="Разметка явлений в том же периоде")
    parser.add_argument("--refreshes", type=Path, help="Независимые проверки обновления ленты")
    parser.add_argument("--require-target", action="store_true", help="Код выхода 1, если цель не подтверждена")
    parser.add_argument("--revision", help="Полный SHA проверявшейся сборки")
    args = parser.parse_args()
    start, end = event_time(args.since), event_time(args.to)
    if start is None or end is None or start >= end:
        parser.error("Нужен корректный период: from < to")
    if args.revision and not re.fullmatch(r"[0-9a-f]{40}", args.revision):
        parser.error("Нужен полный SHA из 40 символов")
    try:
        labels, refreshes = read_rows(args.labels), read_rows(args.refreshes)
        result = asyncio.run(report(start, end, labels, refreshes))
    except (OSError, ValueError) as exc:
        parser.error(str(exc))
    if args.revision:
        result["revision"] = args.revision
    print(json.dumps(result, ensure_ascii=False, indent=2))
    if args.require_target and not result["release_target_supported"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
