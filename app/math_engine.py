import math
from datetime import datetime, timezone
from urllib.parse import urlsplit

from publicsuffix2 import get_sld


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


class TrendMathEngine:
    WINDOW_HOURS = 4
    BACKGROUND_WINDOWS = 5
    SPIKE_Z_SCORE = 2.5
    MATCH_DISTANCE = 0.35

    @classmethod
    def calculate_kpis_against_baseline(
        cls, events: list[dict], scans: dict[str, list[datetime]], now: datetime
    ) -> dict:
        """Сравнивает окна с одинаковым набором наблюдавшихся площадок."""
        size = cls.BACKGROUND_WINDOWS + 1
        counts = [set() for _ in range(size)]
        coverage = [set() for _ in range(size)]
        authors = set()

        def bucket(time):
            time = event_time(time)
            if time is None:
                return None
            age = (now - time).total_seconds() / 3600
            index = int(age // cls.WINDOW_HOURS)
            return index if 0 <= index < size else None

        for host, times in scans.items():
            for time in times:
                index = bucket(time)
                if index is not None:
                    coverage[index].add(host)

        valid_events = []
        for event in events:
            index = bucket(event.get("timestamp"))
            host = event.get("source_host")
            if index is None or not host or host not in coverage[index]:
                continue
            key = event.get("content_key") or event.get("event")
            if key:
                valid_events.append((index, host, key, event))
                if index == 0 and event.get("author"):
                    authors.add((event.get("platform", host), event["author"]))

        # Упоминания одной публикации на разных площадках дают один вклад.
        # Для сопоставления окон используем только площадки, проверенные и сейчас,
        # и в каждом из окон исторической выборки.
        common_hosts = set.intersection(*coverage)
        for index, host, key, _ in valid_events:
            if host in common_hosts:
                counts[index].add(key)

        baseline = [len(window) for window in counts[1:]]
        current = len(counts[0])
        mean = sum(baseline) / len(baseline)
        deviation = math.sqrt(sum((value - mean) ** 2 for value in baseline) / len(baseline))
        z_score = (current - mean) / max(deviation, 1.0) if common_hosts else None

        recent_counts = []
        comparable = set.intersection(*coverage[:3])
        for index in range(3):
            recent_counts.append(len({
                key for i, host, key, _ in valid_events if i == index and host in comparable
            }))
        c0, c1, c2 = recent_counts
        velocity = (c0 - c1) / cls.WINDOW_HOURS if comparable else None
        acceleration = (c0 - 2 * c1 + c2) / cls.WINDOW_HOURS ** 2 if comparable else None

        spike = False
        platforms = {
            event.get("platform", host) for _, host, _, event in valid_events if host in common_hosts
        }
        for platform in platforms:
            single = [
                len({
                    key for i, host, key, event in valid_events
                    if i == index and host in common_hosts and event.get("platform", host) == platform
                })
                for index in range(size)
            ]
            average = sum(single[1:]) / cls.BACKGROUND_WINDOWS
            std = math.sqrt(sum((c - average) ** 2 for c in single[1:]) / cls.BACKGROUND_WINDOWS)
            if (single[0] - average) / max(std, 1.0) >= cls.SPIKE_Z_SCORE:
                spike = True
                break
        latest_by_content = {}
        for _, _, key, event in valid_events:
            stamp = event_time(event.get("timestamp"))
            if key not in latest_by_content or stamp < latest_by_content[key]:
                latest_by_content[key] = stamp
        decayed = sum(0.5 ** ((now - stamp).total_seconds() / 86400) for stamp in latest_by_content.values())
        return {
            "velocity": velocity,
            "acceleration_2nd": acceleration,
            "z_score": z_score,
            "unique_authors": len(authors),
            "single_host_spike": spike,
            "decayed_mentions": decayed,
        }
