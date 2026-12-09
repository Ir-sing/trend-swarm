import os
from datetime import datetime, timedelta, timezone
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

from publicsuffix2 import get_sld


OBSERVATION_DAY = timedelta(days=1)
COVERAGE_GAP = "Разрыв наблюдений источника больше суток"


def event_time(value):
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    if not isinstance(value, datetime):
        return None
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def source_host(url: str, platform: str | None = None) -> str:
    if platform:
        return platform
    host = (urlsplit(url).hostname or "").lower().rstrip(".")
    return get_sld(host, strict=True) or host


def joined_coverage(rows) -> dict:
    spans = {}
    for source, start, end in rows:
        if not timedelta(0) < end - start <= OBSERVATION_DAY:
            continue
        periods = spans.setdefault(source, [])
        if periods and start <= periods[-1][1]:
            periods[-1] = (periods[-1][0], max(end, periods[-1][1]))
        else:
            periods.append((start, end))
    return spans


class TrendMathEngine:
    MATCH_DISTANCE = 0.35
    MIN_MENTIONS = 5
    MIN_OBSERVATION_DAYS = 3
    DAY = OBSERVATION_DAY
    DAY_ZONE = ZoneInfo(os.getenv("HIVE_ANALYSIS_TZ", "Europe/Moscow"))

    @classmethod
    def day_start(cls, stamp: datetime) -> datetime:
        return stamp.astimezone(cls.DAY_ZONE).replace(hour=0, minute=0, second=0, microsecond=0)

    @classmethod
    def published_day(cls, stamp: datetime, precise: bool = True):
        return cls.day_start(stamp).date() if precise else stamp.date()

    @classmethod
    def observation_start(cls, now: datetime) -> datetime:
        return cls.day_start(now) - timedelta(days=cls.MIN_OBSERVATION_DAYS)

    @classmethod
    def calculate_kpis_against_baseline(
        cls, events: list[dict], spans: dict, now: datetime, *, watch_started_at: datetime,
        uncertain: list[dict] | None = None,
    ) -> dict:
        """Measure completed 24-hour days from the first observed evidence of this phenomenon."""
        start = watch_started_at.astimezone(timezone.utc)
        completed = max(0, (now - start) // cls.DAY)
        ready_at = start + cls.MIN_OBSERVATION_DAYS * cls.DAY
        cutoff = start + completed * cls.DAY
        latest_three = cutoff - cls.MIN_OBSERVATION_DAYS * cls.DAY
        unresolved_until = {}
        for event in uncertain or ():
            stamp = event_time(event.get("timestamp"))
            if stamp is None:
                continue
            until = (event_time(event.get("until")) or stamp) + timedelta(microseconds=1)
            if stamp < cutoff and until > start:
                source_id = event.get("source_id")
                unresolved_until[source_id] = max(unresolved_until.get(source_id, start), until)

        source_starts = {}
        if completed >= cls.MIN_OBSERVATION_DAYS:
            for source, ranges in spans.items():
                for left, right in ranges:
                    earliest = max(left, unresolved_until.get(source, start), start)
                    if earliest <= latest_three and right >= cutoff:
                        offset, remainder = divmod(earliest - start, cls.DAY)
                        source_starts[source] = offset + bool(remainder)
                        break
        first = max(source_starts.values(), default=completed)
        buckets = [{} for _ in range(completed - first)]
        for event in events:
            stamp, key = event_time(event.get("timestamp")), event.get("mention_key")
            if stamp and key and event.get("source_id") in source_starts:
                index = (stamp - start) // cls.DAY - first
                if 0 <= index < len(buckets):
                    buckets[index].setdefault(key, event)
        counts = [len(bucket) for bucket in buckets]
        acceleration = counts[-1] - counts[-2] if counts else None
        directions = {(right > left) - (right < left) for left, right in zip(counts, counts[1:])} - {0}
        pattern = {frozenset(): "flat", frozenset({1}): "rising", frozenset({-1}): "falling"}.get(
            frozenset(directions), "fluctuating"
        ) if counts else ("collecting" if completed < cls.MIN_OBSERVATION_DAYS else "insufficient_coverage")
        authors = {event["author_key"] for event in buckets[-1].values() if event.get("author") and event.get("author_key")} if counts else set()
        boundaries = (latest_three + index * cls.DAY for index in range(cls.MIN_OBSERVATION_DAYS))
        days = [
            {"date": begin.astimezone(cls.DAY_ZONE).date().isoformat(), "started_at": begin.isoformat(),
             "ended_at": (begin + cls.DAY).isoformat(), "mentions": count}
            for begin, count in zip(boundaries, counts[-cls.MIN_OBSERVATION_DAYS:])
        ]
        activity = {
            "started_at": start.isoformat(), "ready_at": ready_at.isoformat(),
            "completed_days": completed, "comparable_days": len(counts), "pattern": pattern,
            "net_change": counts[-1] - counts[0] if counts else None,
            "acceleration_2nd": acceleration,
            "measured_at": cutoff.isoformat() if counts else None,
            "days": days,
        }
        growth_proof = {
            "measurement": "daily_cumulative_second_difference",
            "measured_at": cutoff.isoformat(),
            "observation_started_at": start.isoformat(),
            "time_zone": str(cls.DAY_ZONE),
            "days": days,
            "acceleration_2nd": acceleration,
            "comparable_sources": sorted(str(source) for source in source_starts),
        } if acceleration is not None and acceleration > 0 else None
        return {
            "growth_proof": growth_proof,
            "activity": activity,
            "velocity": counts[-1] if counts else None,
            "acceleration_2nd": acceleration,
            "unique_authors": len(authors),
            "has_growth": growth_proof is not None,
            "quiet_background": bool(counts) and not any(counts[-cls.MIN_OBSERVATION_DAYS:]),
            "comparable_sources": set(source_starts),
            "next_evaluation_at": ready_at if completed < cls.MIN_OBSERVATION_DAYS else (
                cutoff + cls.DAY if counts else now + timedelta(minutes=15)
            ),
        }
