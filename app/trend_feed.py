from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from typing import Literal
from urllib.parse import urlsplit

from pydantic import BaseModel, Field
from sqlalchemy import and_, select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased, load_only

from app.math_engine import TrendMathEngine
from app.models import SCAN_COVERAGE_VERSION, BaselineObservation, MarketOrderWatch, ObservationContextReview, Resource, TrendMemory
from app.swarm_worker import (
    CONTEXT_REVIEW_VERSION, has_verified_growth, independent_observations, independent_origin, has_fact_excerpt, publication_title,
    mentioned_publications, observed_source_spans, resource_platform, verified_observation,
)


FrequencyPattern = Literal["collecting", "insufficient_coverage", "rising", "falling", "flat", "fluctuating"]


class DayMentions(BaseModel):
    date: date
    mentions: int


class ObservationDay(DayMentions):
    started_at: datetime
    ended_at: datetime


class FrequencyActivity(BaseModel):
    started_at: datetime
    ready_at: datetime
    completed_days: int
    comparable_days: int
    pattern: FrequencyPattern
    net_change: int | None
    acceleration_2nd: int | None
    measured_at: datetime | None
    days: list[ObservationDay] = Field(default_factory=list)


class PhenomenonFrequency(BaseModel):
    id: int
    title: str
    frequency: FrequencyActivity
    has_market_watch: bool = False


class TrendCard(BaseModel):
    code: str
    title: str
    status: Literal["early", "media"]
    mentions_count: int
    mentions_date: date
    mentions_total: int
    source_count: int
    last_seen: datetime
    frequency_pattern: FrequencyPattern


class TrendFeed(BaseModel):
    time_zone: str = str(TrendMathEngine.DAY_ZONE)
    is_running: bool
    observed_days: int
    required_observation_days: int = TrendMathEngine.MIN_OBSERVATION_DAYS
    has_assessed_phenomena: bool
    items: list[TrendCard]


class TrendSource(BaseModel):
    source: str
    source_id: int | None = None
    platform: str
    url: str | None = None
    observed_at: datetime
    published_at: datetime | None = None
    published_day: date | None = None
    detected_at: datetime | None = None
    quote: str | None = None
    origin_quote: str | None = None
    media_kind: str | None = None
    description: str | None = None


class GrowthProof(BaseModel):
    measurement: Literal["daily_cumulative_second_difference"]
    measured_at: datetime
    time_zone: str
    observation_started_at: datetime
    days: list[ObservationDay] = Field(min_length=TrendMathEngine.MIN_OBSERVATION_DAYS, max_length=TrendMathEngine.MIN_OBSERVATION_DAYS)
    acceleration_2nd: int
    comparable_sources: list[str]


class TrendContext(BaseModel):
    kind: str
    subject: str
    context_subject: str | None = None
    source: str
    url: str
    published_at: datetime | None = None
    quote: str | None = None


class TrendDetails(TrendCard):
    daily_mentions: list[DayMentions]
    sources: list[TrendSource]
    growth_proof: GrowthProof
    frequency: FrequencyActivity
    context: list[TrendContext] = Field(default_factory=list)


def publication_url(url: str | None) -> str | None:
    if url:
        try:
            parsed = urlsplit(url)
            if parsed.scheme in ("http", "https") and parsed.hostname and parsed.username is None:
                return url
        except ValueError:
            return None
    return None


async def observation_days(db: AsyncSession, now: datetime) -> int:
    cutoff = TrendMathEngine.day_start(now)
    first = TrendMathEngine.observation_start(now)
    active_sources = select(Resource.id).where(Resource.is_active.is_(True))
    spans = await observed_source_spans(db, active_sources, first, now)
    for days in range(TrendMathEngine.MIN_OBSERVATION_DAYS, 0, -1):
        left = cutoff - timedelta(days=days)
        if any(start <= left and cutoff <= end for ranges in spans.values() for start, end in ranges):
            return days
    return 0


async def monitored_phenomena(db: AsyncSession, limit: int, before_id: int | None) -> list[PhenomenonFrequency]:
    obs = BaselineObservation
    has_market_watch = select(MarketOrderWatch.sku).where(MarketOrderWatch.phenomenon_id == obs.id).exists()
    query = select(obs.id, obs.phenomenon_title, obs.frequency_activity, has_market_watch).where(
        obs.id == obs.cluster_id, obs.frequency_activity.is_not(None),
    )
    if before_id is not None:
        query = query.where(obs.id < before_id)
    rows = (await db.execute(query.order_by(obs.id.desc()).limit(limit))).all()
    now = datetime.now(timezone.utc)
    result = []
    for ident, title, frequency, has_watch in rows:
        entry = PhenomenonFrequency(id=ident, title=title, frequency=frequency, has_market_watch=has_watch)
        entry.frequency.completed_days = max(0, (now - entry.frequency.started_at) // TrendMathEngine.DAY)
        if frequency.get("coverage_version") != SCAN_COVERAGE_VERSION and entry.frequency.measured_at is not None:
            entry.frequency.pattern = "insufficient_coverage"
            entry.frequency.comparable_days = 0
            entry.frequency.net_change = entry.frequency.acceleration_2nd = entry.frequency.measured_at = None
            entry.frequency.days = []
        result.append(entry)
    return result


async def trend_feed(
    db: AsyncSession, now: datetime, *, code: str | None = None, details: bool = False,
    include_quotes: bool = False, codes: list[str] | None = None,
) -> list[TrendCard | TrendDetails]:
    obs = BaselineObservation
    caption = aliased(BaselineObservation)
    anchor = aliased(BaselineObservation)
    recent_start = TrendMathEngine.day_start(now) - timedelta(days=1)
    query = (
        select(TrendMemory, obs, Resource, caption.cluster_id, anchor.frequency_activity)
        .join(obs, obs.trend_id == TrendMemory.id)
        .join(anchor, anchor.id == obs.cluster_id)
        .outerjoin(Resource, Resource.id == obs.source_id)
        .outerjoin(caption, and_(caption.id == TrendMemory.reader_evidence_id, caption.trend_id == TrendMemory.id))
        .options(
            load_only(TrendMemory.code, TrendMemory.reader_title, TrendMemory.is_in_mainstream_media,
                      TrendMemory.growth_proof, TrendMemory.mentions_total, TrendMemory.daily_mentions, raiseload=True),
            load_only(
                obs.source_id, obs.source_host, obs.source_name, obs.document_key, obs.content_key, obs.author_id,
                obs.geo_region, obs.evidence_text, obs.evidence_url, obs.evidence_focus, obs.phenomenon_title,
                obs.is_mainstream, obs.observed_at, obs.published_at, obs.detected_at, obs.is_derived, obs.origin_quote, obs.origin_kind,
                obs.cluster_id, obs.media_kind, obs.published_day, raiseload=True,
            ),
            load_only(Resource.name, Resource.url_or_id, Resource.connector_config, Resource.connector_type, raiseload=True),
        )
        .where(
            verified_observation(), anchor.monitoring_status == "TREND", TrendMemory.lifecycle_status != "IGNORED_NOISE",
            TrendMemory.growth_proof.is_not(None),
            obs.observed_at >= recent_start, obs.observed_at <= now,
        )
        .order_by(obs.observed_at, obs.id)
    )
    if code is not None:
        query = query.where(TrendMemory.code == code)
    if codes is not None:
        if not codes:
            return []
        query = query.where(TrendMemory.code.in_(codes))
    rows = (await db.execute(query)).all()

    by_cluster = defaultdict(list)
    clusters_by_trend = defaultdict(set)
    trends, platforms = {}, {}
    for trend, observation, resource, caption_cluster, frequency in rows:
        if not has_fact_excerpt(observation.evidence_text):
            continue
        trends[trend.id, observation.cluster_id] = (trend, caption_cluster, frequency)
        by_cluster[trend.id, observation.cluster_id].append(observation)
        clusters_by_trend[trend.id].add(observation.cluster_id)
        if resource is not None and resource.id not in platforms:
            platforms[resource.id] = resource_platform(resource)

    cards, displayed_clusters = {}, {}
    for (trend_id, cluster), observations in by_cluster.items():
        evidence = independent_observations(observations, platforms)
        if sum(not item.is_mainstream for item, _ in evidence) < TrendMathEngine.MIN_MENTIONS:
            continue
        trend, caption_cluster, frequency = trends[trend_id, cluster]
        if not frequency or not has_verified_growth(trend.growth_proof, cluster, frequency["started_at"]):
            continue
        mentions = [(day, source) for item, source, _ in mentioned_publications(observations, platforms)
                    if (day := item.published_day or (TrendMathEngine.published_day(item.published_at) if item.published_at else None))]
        if not mentions:
            continue
        date_counted = max(day for day, _ in mentions)
        daily = [(day, source) for day, source in mentions if day == date_counted]
        first = evidence[0][0]
        title = trend.reader_title if caption_cluster == cluster and trend.reader_title else publication_title(
            first.phenomenon_title, first.evidence_text, first.evidence_focus,
        )
        media_sources = {source for item, source in evidence if item.is_mainstream}
        is_media = len(media_sources) >= 2 or (trend.is_in_mainstream_media and len(clusters_by_trend[trend_id]) == 1)
        card = TrendCard(
            code=trend.code, title=title, status="media" if is_media else "early",
            mentions_count=len(daily), mentions_date=date_counted, mentions_total=trend.mentions_total or len(mentions),
            source_count=len({source for _, source in daily}),
            last_seen=evidence[-1][0].observed_at,
            frequency_pattern=frequency["pattern"],
        )
        existing = cards.get(trend_id)
        if existing is not None and (card.last_seen, card.mentions_count) <= (existing.last_seen, existing.mentions_count):
            continue
        if code is not None or details:
            displayed_clusters[trend_id] = cluster
            cards[trend_id] = TrendDetails(**card.model_dump(), growth_proof=trend.growth_proof, frequency=frequency,
                                         daily_mentions=trend.daily_mentions or [], sources=[
                TrendSource(
                    source=item.source_name.split(":", 1)[0].strip() or source,
                    source_id=item.source_id, platform=source,
                    url=publication_url(item.evidence_url),
                    observed_at=item.observed_at,
                    published_at=item.published_at,
                    published_day=item.published_day,
                    detected_at=item.detected_at,
                    quote=item.evidence_text if include_quotes and not item.media_kind else None,
                    origin_quote=independent_origin(item) if include_quotes and not item.media_kind else None,
                    media_kind=item.media_kind,
                    description=item.evidence_text if include_quotes and item.media_kind else None,
                )
                for item, source in reversed(evidence)
            ])
        else:
            cards[trend_id] = card
    if displayed_clusters:
        trends_by_cluster = {cluster: trend_id for trend_id, cluster in displayed_clusters.items()}
        review = ObservationContextReview
        contexts = (await db.execute(select(review, obs).join(obs, obs.id == review.context_id).where(
            review.demand_id.in_(trends_by_cluster), review.review_version == CONTEXT_REVIEW_VERSION,
            review.subject.is_not(None), review.kind.is_not(None),
        ).order_by(obs.observed_at.desc(), obs.id.desc()))).all()
        for relation, entry in contexts:
            card = cards[trends_by_cluster[relation.demand_id]]
            url = publication_url(entry.evidence_url)
            if url and len(card.context) < 3 and all(item.url != url for item in card.context):
                card.context.append(TrendContext(
                    kind=relation.kind, subject=relation.subject, source=entry.source_name, url=url,
                    context_subject=relation.context_subject if include_quotes else None,
                    published_at=entry.published_at, quote=entry.evidence_text if include_quotes else None,
                ))
    return sorted(cards.values(), key=lambda card: (card.mentions_count, card.last_seen, card.code), reverse=True)
