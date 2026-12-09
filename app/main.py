from contextlib import asynccontextmanager
from hashlib import sha256
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit

from fastapi import FastAPI, Depends, HTTPException, Query, Request
from fastapi.responses import FileResponse, Response
from pydantic import AliasChoices, BaseModel, Field, StringConstraints, field_validator
from sqlalchemy import select, text, delete, null, func
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import defer

from app.access import require_ingest, require_operator
from app.database import engine, Base, AsyncSessionLocal, get_db
from app.math_engine import COVERAGE_GAP, OBSERVATION_DAY, TrendMathEngine
from app.models import (
    SemanticBlock, Resource, AgentRoleConfig, TrendMemory, BaselineObservation,
    ConnectorCredential, AgentTelemetry, SwarmBlackboard, MetaInsight, UserAuditLog, MarketOrderWatch,
    SCAN_COVERAGE_VERSION, SwarmSettings,
)
from app.seed import seed_initial_data
from app.connectors import ResourceConnectorEngine
from app.swarm_worker import swarm_controller, utcnow, next_trend_code
from app.llm_router import DynamicModelRouter, ModelUnavailable
from app.trend_feed import PhenomenonFrequency, TrendDetails, TrendFeed, monitored_phenomena, observation_days, trend_feed
from app.usage import usage_snapshot


async def log_user_action(db: AsyncSession, actor: str, action_type: str, target: str, details: str):
    db.add(UserAuditLog(actor=actor, action_type=action_type, target=target, details=details))
    await db.commit()


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with engine.begin() as conn:
        await conn.execute(text("CREATE EXTENSION IF NOT EXISTS vector"))
        await conn.run_sync(Base.metadata.create_all)
        await conn.execute(text("ALTER TABLE resources ADD COLUMN IF NOT EXISTS last_content_hash VARCHAR"))
        await conn.execute(text("ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS velocity FLOAT DEFAULT 0.0"))
        await conn.execute(text("ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS z_score FLOAT DEFAULT 0.0"))
        for ddl in (
            "ALTER TABLE resources ADD COLUMN IF NOT EXISTS last_success_at TIMESTAMPTZ",
            "ALTER TABLE resources ADD COLUMN IF NOT EXISTS connector_changed_at TIMESTAMPTZ",
            "ALTER TABLE resources ADD COLUMN IF NOT EXISTS original_name VARCHAR",
            "ALTER TABLE source_scans ADD COLUMN IF NOT EXISTS comparable BOOLEAN",
            "ALTER TABLE source_scans ADD COLUMN IF NOT EXISTS coverage_version INTEGER",
            "ALTER TABLE source_scans ADD COLUMN IF NOT EXISTS feed_head VARCHAR",
            "ALTER TABLE source_scans ADD COLUMN IF NOT EXISTS covered_from TIMESTAMPTZ",
            "ALTER TABLE source_scans ADD COLUMN IF NOT EXISTS succeeded BOOLEAN",
            "ALTER TABLE source_scans ADD COLUMN IF NOT EXISTS diagnosis VARCHAR",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS is_derived BOOLEAN",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS origin_quote TEXT",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS origin_kind VARCHAR",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS growth_proof JSON",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS provenance VARCHAR",
            "ALTER TABLE observation_context_reviews ADD COLUMN IF NOT EXISTS context_subject TEXT",
            "ALTER TABLE observation_context_reviews ADD COLUMN IF NOT EXISTS review_version INTEGER",
            "CREATE INDEX IF NOT EXISTS ix_pending_source_scans_source_id ON pending_source_scans (source_id)",
            """DO $$ BEGIN
                IF EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = 'pending_source_scans'::regclass
                           AND contype = 'p' AND pg_get_constraintdef(oid) = 'PRIMARY KEY (source_id)') THEN
                    ALTER TABLE pending_source_scans DROP CONSTRAINT pending_source_scans_pkey;
                    ALTER TABLE pending_source_scans ADD PRIMARY KEY (scan_id);
                    ALTER TABLE pending_source_scans DROP CONSTRAINT IF EXISTS pending_source_scans_scan_id_key;
                END IF;
            END $$""",
            """UPDATE trend_memory SET provenance = 'hermes' WHERE provenance IS NULL
                 AND delta_history::jsonb @> '[{"evidence_type":"hermes_import"}]'::jsonb""",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS published_at TIMESTAMPTZ",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS published_day DATE",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS detected_at TIMESTAMPTZ",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS monitoring_status VARCHAR",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS last_evaluated_at TIMESTAMPTZ",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS next_evaluation_at TIMESTAMPTZ",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS frequency_activity JSON",
            "ALTER TABLE agent_role_configs ADD COLUMN IF NOT EXISTS timeout_seconds FLOAT DEFAULT 90.0",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS embedding_model VARCHAR",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS acceleration_2nd FLOAT",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS synthesized_at TIMESTAMPTZ",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS reader_title VARCHAR",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS reader_summary TEXT",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS reader_checked_at TIMESTAMPTZ",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS reader_evidence_id INTEGER",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS decayed_mentions FLOAT",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS mentions_total INTEGER",
            "ALTER TABLE trend_memory ADD COLUMN IF NOT EXISTS daily_mentions JSON",
            "CREATE INDEX IF NOT EXISTS ix_trend_memory_embedding_model ON trend_memory (embedding_model)",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS source_id INTEGER REFERENCES resources(id) ON DELETE SET NULL",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS trend_id INTEGER REFERENCES trend_memory(id) ON DELETE SET NULL",
            "CREATE INDEX IF NOT EXISTS ix_baseline_observations_trend_id ON baseline_observations (trend_id)",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS document_key VARCHAR",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS content_key VARCHAR",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS source_host VARCHAR",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS evidence_text TEXT",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS evidence_focus TEXT",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS evidence_url VARCHAR",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS media_kind VARCHAR",
            "ALTER TABLE source_documents ADD COLUMN IF NOT EXISTS visual_complete BOOLEAN",
            "ALTER TABLE source_documents ADD COLUMN IF NOT EXISTS visual_attempted_at TIMESTAMPTZ",
            "ALTER TABLE source_documents ADD COLUMN IF NOT EXISTS visual_error VARCHAR",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS is_mainstream BOOLEAN",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS embedding_model VARCHAR",
            "ALTER TABLE baseline_observations ADD COLUMN IF NOT EXISTS cluster_id INTEGER",
            "CREATE INDEX IF NOT EXISTS ix_baseline_observations_embedding_model ON baseline_observations (embedding_model)",
            "CREATE INDEX IF NOT EXISTS ix_baseline_observations_cluster_id ON baseline_observations (cluster_id)",
            "CREATE INDEX IF NOT EXISTS ix_source_scans_source_time ON source_scans (source_id, scanned_at)",
            "CREATE INDEX IF NOT EXISTS ix_baseline_monitoring_queue ON baseline_observations (last_evaluated_at, id) WHERE id = cluster_id AND monitoring_status IS DISTINCT FROM 'QUIET'",
            "CREATE INDEX IF NOT EXISTS ix_baseline_next_evaluation ON baseline_observations (next_evaluation_at NULLS FIRST, id) WHERE id = cluster_id",
            "CREATE UNIQUE INDEX IF NOT EXISTS baseline_source_document_cluster ON baseline_observations (source_id, document_key, cluster_id)",
            "CREATE SEQUENCE IF NOT EXISTS hive_trend_code_seq",
            "ALTER TABLE swarm_blackboard ADD COLUMN IF NOT EXISTS cluster_id INTEGER",
            "ALTER TABLE swarm_blackboard ADD COLUMN IF NOT EXISTS last_checked_at TIMESTAMPTZ",
            "ALTER TABLE meta_insights ADD COLUMN IF NOT EXISTS provenance VARCHAR",
            "ALTER TABLE meta_insights ALTER COLUMN investment_or_product_thesis DROP NOT NULL",
            "ALTER TABLE meta_insights ALTER COLUMN confidence_score DROP DEFAULT",
        ):
            await conn.execute(text(ddl))
        await conn.execute(text("""
            UPDATE source_scans SET coverage_version = 6,
                comparable = CASE WHEN scanned_at - covered_from > :day THEN FALSE ELSE comparable END,
                diagnosis = CASE WHEN scanned_at - covered_from > :day THEN :gap ELSE diagnosis END,
                covered_from = CASE WHEN scanned_at - covered_from > :day THEN NULL ELSE covered_from END
            WHERE coverage_version = 5
        """), {"day": OBSERVATION_DAY, "gap": COVERAGE_GAP})
        await conn.execute(text("""
            UPDATE baseline_observations SET next_evaluation_at = NULL
            WHERE id = cluster_id AND next_evaluation_at IS NOT NULL AND frequency_activity->>'measured_at' IS NOT NULL
                AND (frequency_activity->>'coverage_version' IS DISTINCT FROM CAST(:version AS text)
                     OR frequency_activity->>'days' IS NULL)
        """), {"version": str(SCAN_COVERAGE_VERSION)})
        await conn.execute(insert(SwarmSettings).values(id=1).on_conflict_do_nothing())
        # Keep the sequence ahead of codes from older versions and of previously deleted codes.
        await conn.execute(text("""
            SELECT setval('hive_trend_code_seq', GREATEST(
                (SELECT CASE WHEN is_called THEN last_value + 1 ELSE last_value END FROM hive_trend_code_seq),
                COALESCE((SELECT max(substring(code FROM '^HIVE-([0-9]+)$')::bigint) + 1
                          FROM trend_memory WHERE code ~ '^HIVE-[0-9]+$'), 1)
            ), false)
        """))
    async with AsyncSessionLocal() as db:
        await seed_initial_data(db)
        settings = await db.get(SwarmSettings, 1)
        running, scout_count = settings.is_running, settings.scout_count
        await log_user_action(db, "SYSTEM", "SERVER_START", "Проект Улей", "Сервер запущен")
    if running:
        await swarm_controller.start(scout_count=scout_count)
    else:
        await swarm_controller.scale_scouts(scout_count)
    try:
        yield
    finally:
        await swarm_controller.stop()
        await ResourceConnectorEngine.close()
        await engine.dispose()


app = FastAPI(title="Проект «Улей». Поиск трендов и API Гермеса", lifespan=lifespan)


# =====================================================================
# СХЕМЫ ДАННЫХ (PYDANTIC)
# =====================================================================
class CredentialUpdateSchema(BaseModel):
    service_name: str
    title: str
    api_key_or_token: str


class RoleConfigSchema(BaseModel):
    role_name: str
    title: str
    provider: str
    model_name: str
    api_base: str | None = None
    credential_service: str = "llm_local"
    temperature: float = 0.2
    timeout_seconds: float = Field(default=90.0, ge=1, le=300)
    system_prompt: str


class BlockCreateSchema(BaseModel):
    name: str
    block_type: str
    description: str = ""


class ResourceCreateSchema(BaseModel):
    block_id: int
    name: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
    url_or_id: str
    connector_type: Literal["rss_feed", "html_scraper", "telegram_web", "youtube_comments",
                            "json_api", "hh_vacancies", "wb_mpstats"]
    connector_config: dict = {}
    geo_region: str = "RU"
    tags: list[str] = ["#Custom"]
    temperature: float = 75.0

    @field_validator("url_or_id")
    @classmethod
    def public_url(cls, value):
        value = value.strip()
        address = urlsplit(value)
        if address.scheme not in ("https", "http") or not address.hostname or address.username is not None:
            raise ValueError("Укажите URL HTTP(S) без имени пользователя и пароля")
        return value


# =====================================================================
# РАЗДЕЛ 1. ОТКРЫТЫЙ READ/WRITE API ДЛЯ ГЕРМЕСА (POST & GET)
# =====================================================================
NonBlank = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
Confidence = Annotated[float, Field(ge=0, le=1, allow_inf_nan=False)]
MeasuredAcceleration = Annotated[float, Field(allow_inf_nan=False)]


def comma_separated(value):
    return [part.strip() for part in value.split(",") if part.strip()] if isinstance(value, str) else value


class HermesInsightImport(BaseModel):
    title: NonBlank = Field(validation_alias=AliasChoices("title", "name", "topic", "heading"))
    consumer_pain_summary: NonBlank = Field(
        validation_alias=AliasChoices("consumer_pain_summary", "summary", "description", "essence", "content", "text")
    )
    investment_or_product_thesis: NonBlank | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "investment_or_product_thesis", "investment_thesis", "thesis", "insight", "recommendation", "conclusion"
        ),
    )
    linked_trend_codes: list[NonBlank] = Field(
        default_factory=list, validation_alias=AliasChoices("linked_trend_codes", "linked_codes", "trends", "codes")
    )
    pattern_type: NonBlank = "HERMES_INGEST"
    confidence_score: Confidence | None = Field(
        default=None, validation_alias=AliasChoices("confidence_score", "confidence", "score")
    )

    @field_validator("linked_trend_codes", mode="before")
    @classmethod
    def normalize_codes(cls, value):
        return comma_separated(value)

    @field_validator("confidence_score", mode="before")
    @classmethod
    def validate_score(cls, value):
        if isinstance(value, bool):
            raise ValueError("confidence_score должен быть числом от 0 до 1")
        return value


class HermesTrendImport(BaseModel):
    title: NonBlank = Field(validation_alias=AliasChoices("title", "name"))
    core_essence: NonBlank = Field(validation_alias=AliasChoices("core_essence", "essence", "summary", "text"))
    keywords_multilang: list[NonBlank] = Field(
        default_factory=list, validation_alias=AliasChoices("keywords_multilang", "keywords", "tags")
    )
    origin_geo: NonBlank | None = None
    geo_spread: list[NonBlank] = Field(default_factory=list)
    lifecycle_status: NonBlank = "CALIBRATING_BASELINE"
    acceleration_rate: MeasuredAcceleration | None = None

    @field_validator("keywords_multilang", "geo_spread", mode="before")
    @classmethod
    def normalize_list(cls, value):
        return comma_separated(value)

    @field_validator("acceleration_rate", mode="before")
    @classmethod
    def validate_acceleration(cls, value):
        if isinstance(value, bool):
            raise ValueError("acceleration_rate должен быть числом")
        return value


@app.post("/api/memory/meta-insights", tags=["1. Hermes Read/Write API"])
@app.post("/api/hermes/ingest-insight", tags=["1. Hermes Read/Write API"])
@app.post("/api/ingest-insight", tags=["1. Hermes Read/Write API"])
@app.post("/api/hermes/ingest", tags=["1. Hermes Read/Write API"])
@app.post("/api/ingest", tags=["1. Hermes Read/Write API"])
@app.post("/api/hermes/insights", tags=["1. Hermes Read/Write API"])
@app.post("/api/insights", tags=["1. Hermes Read/Write API"])
async def hermes_write_meta_insight(
    request: Request,
    payload: HermesInsightImport,
    db: AsyncSession = Depends(get_db),
    _access: None = Depends(require_ingest)
):
    """Сохраняет переданный Гермесом инсайт и его оценку, если она была передана."""
    new_insight = MetaInsight(**payload.model_dump(exclude={"title"}), title=payload.title[:200], provenance="hermes")
    db.add(new_insight)
    await db.commit()
    await db.refresh(new_insight)

    client_ip = request.client.host if request.client else "Hermes"
    await log_user_action(db, f"Hermes ({client_ip})", "HERMES_WRITE_INSIGHT", new_insight.title[:80], "Инсайт успешно записан в таблицу meta_insights")

    return {
        "status": "ok",
        "message": "Insight successfully saved to database",
        "id": new_insight.id,
        "title": new_insight.title,
        "read_url": f"/api/hermes/imports/insights/{new_insight.id}",
    }


@app.post("/api/memory/trends", tags=["1. Hermes Read/Write API"])
@app.post("/api/hermes/trends", tags=["1. Hermes Read/Write API"])
@app.post("/memory/trends", tags=["1. Hermes Read/Write API"])
async def hermes_write_trend(
    request: Request,
    payload: HermesTrendImport,
    db: AsyncSession = Depends(get_db),
    _access: None = Depends(require_ingest)
):
    """Сохраняет описание тренда, отправленное Гермесом."""
    title, essence = payload.title[:150], payload.core_essence
    try:
        embedding_model, vec = await DynamicModelRouter.get_semantic_embedding(db, f"{title}. {essence}")
    except ModelUnavailable:
        # У Гермеса можно принять факт при недоступном эмбеддере. Индексация повторится.
        embedding_model, vec = None, None
    now = utcnow()
    geo = payload.geo_spread or ([payload.origin_geo] if payload.origin_geo else [])
    new_tr = TrendMemory(
        code=await next_trend_code(db),
        title=title,
        core_essence=essence,
        provenance="hermes",
        keywords_multilang=payload.keywords_multilang,
        embedding=vec,
        embedding_model=embedding_model,
        origin_geo=payload.origin_geo if payload.origin_geo is not None else null(),
        geo_spread=geo,
        lifecycle_status=payload.lifecycle_status,
        acceleration_rate=payload.acceleration_rate if payload.acceleration_rate is not None else null(),
        velocity=null(),
        z_score=null(),
        unique_authors_count=0,
        delta_history=[{
            "timestamp": now.isoformat(), "date": now.strftime("%Y-%m-%d %H:%M"),
            "source": "Hermes", "event": essence[:500], "evidence_type": "hermes_import",
        }],
    )
    db.add(new_tr)
    await db.commit()
    await db.refresh(new_tr)

    client_ip = request.client.host if request.client else "Hermes"
    await log_user_action(db, f"Hermes ({client_ip})", "HERMES_WRITE_TREND", new_tr.code, f"Записан тренд: {title[:60]}")
    return {"status": "ok", "code": new_tr.code, "title": new_tr.title,
            "read_url": f"/api/hermes/imports/trends/{new_tr.code}"}


def imported_trend_payload(trend: TrendMemory) -> dict:
    return {"code": trend.code, "title": trend.title, "essence": trend.core_essence,
            "provenance": trend.provenance, "keywords": trend.keywords_multilang, "status": trend.lifecycle_status,
            "geo_spread": trend.geo_spread, "delta_history": trend.delta_history,
            "reported_acceleration": trend.acceleration_rate}


@app.get("/api/hermes/imports/trends", tags=["1. Hermes Read/Write API"])
async def list_hermes_trend_imports(limit: int = 20, db: AsyncSession = Depends(get_db),
                                    _access: None = Depends(require_ingest)):
    rows = (await db.scalars(select(TrendMemory).where(TrendMemory.provenance == "hermes")
                            .order_by(TrendMemory.id.desc()).limit(max(1, min(limit, 100))))).all()
    return [imported_trend_payload(row) for row in rows]


@app.get("/api/hermes/imports/trends/{code}", tags=["1. Hermes Read/Write API"])
async def read_hermes_trend_import(code: str, db: AsyncSession = Depends(get_db),
                                   _access: None = Depends(require_ingest)):
    row = await db.scalar(select(TrendMemory).where(TrendMemory.code == code, TrendMemory.provenance == "hermes"))
    if row is None:
        raise HTTPException(404, "Импорт Гермеса с таким кодом отсутствует")
    return imported_trend_payload(row)


@app.get("/api/hermes/imports/insights", tags=["1. Hermes Read/Write API"])
async def list_hermes_insight_imports(limit: int = 20, db: AsyncSession = Depends(get_db),
                                      _access: None = Depends(require_ingest)):
    return (await db.scalars(select(MetaInsight).where(MetaInsight.provenance == "hermes")
                             .order_by(MetaInsight.id.desc()).limit(max(1, min(limit, 100))))).all()


@app.get("/api/hermes/imports/insights/{insight_id}", tags=["1. Hermes Read/Write API"])
async def read_hermes_insight_import(insight_id: int, db: AsyncSession = Depends(get_db),
                                     _access: None = Depends(require_ingest)):
    row = await db.scalar(select(MetaInsight).where(MetaInsight.id == insight_id, MetaInsight.provenance == "hermes"))
    if row is None:
        raise HTTPException(404, "Инсайт Гермеса с таким номером отсутствует")
    return row


async def eligible_insights(db: AsyncSession, confirmed_codes: set[str], limit: int) -> list[MetaInsight]:
    if len(confirmed_codes) < 2:
        return []
    # The archive retains imports and old hypotheses. The confirmed export publishes only
    # analyst hypotheses linked to a pair of currently confirmed trends.
    candidates = (await db.scalars(select(MetaInsight).where(
        MetaInsight.pattern_type == "CROSS_CHANNEL_RAG", MetaInsight.provenance == "analyst",
    ).order_by(MetaInsight.created_at.desc()))).all()
    return [entry for entry in candidates if isinstance(entry.linked_trend_codes, list)
            and len(entry.linked_trend_codes) == 2 and all(
                isinstance(code, str) and code in confirmed_codes for code in entry.linked_trend_codes
            ) and entry.linked_trend_codes[0] != entry.linked_trend_codes[1]][:limit]


def hermes_payload(trend: TrendMemory, card: TrendDetails) -> dict:
    return {
        "code": card.code, "title": card.title,
        "essence": next((source.quote for source in card.sources if source.quote), card.title),
        "keywords": trend.keywords_multilang, "status": trend.lifecycle_status,
        "mentions_count": card.mentions_count, "mentions_date": card.mentions_date.isoformat(),
        "mentions_total": card.mentions_total, "daily_mentions": [day.model_dump(mode="json") for day in card.daily_mentions],
        "sources_count": card.source_count,
        "acceleration_rate": trend.acceleration_rate, "acceleration_2nd": trend.acceleration_2nd,
        "z_score": trend.z_score, "velocity": trend.velocity, "geo_spread": trend.geo_spread,
        "growth_proof": card.growth_proof.model_dump(mode="json", exclude_none=True),
        "frequency": card.frequency.model_dump(mode="json"),
        "context": [entry.model_dump(mode="json", exclude_none=True) for entry in card.context],
        "latest_events": [{
            "source": entry.source, "url": entry.url, "timestamp": entry.observed_at.isoformat(),
            "published_at": entry.published_at, "detected_at": entry.detected_at, "event": entry.quote,
            "published_day": entry.published_day,
            "origin_quote": entry.origin_quote,
            "media_kind": entry.media_kind, "description": entry.description,
        } for entry in card.sources[:3]],
    }


@app.get("/api/hermes/digest", tags=["1. Hermes Read/Write API"])
@app.get("/api/digest", tags=["1. Hermes Read/Write API"])
async def hermes_get_digest(request: Request, limit: int = 10, only_accelerating: bool = False, db: AsyncSession = Depends(get_db)):
    limit = min(100, max(1, limit))
    now = utcnow()
    confirmed_codes = {card.code for card in await trend_feed(db, now)}
    stmt = select(TrendMemory).options(defer(TrendMemory.embedding)).where(TrendMemory.code.in_(confirmed_codes))
    if only_accelerating:
        stmt = stmt.where(TrendMemory.lifecycle_status == "ACCELERATING")
    stmt = stmt.order_by(TrendMemory.acceleration_2nd.desc().nullslast(), TrendMemory.decayed_mentions.desc().nullslast(),
                         TrendMemory.last_updated_at.desc()).limit(limit)
    trends = (await db.scalars(stmt)).all() if confirmed_codes else []
    cards = {card.code: card for card in await trend_feed(db, now, details=True, include_quotes=True,
                                                        codes=[trend.code for trend in trends])}
    trends = [trend for trend in trends if trend.code in cards]
    metas = await eligible_insights(db, confirmed_codes, limit)

    client_ip = request.client.host if request.client else "Hermes"
    await log_user_action(db, f"Hermes ({client_ip})", "HERMES_DIGEST_PULL", f"limit={limit}",
                          f"Отдано {len(trends)} трендов и {len(metas)} гипотез")

    return {
        "project": "Проект Улей. Поиск трендов",
        "trends_count": len(trends),
        "dependencies_count": len(metas),
        "rag_context_for_hermes_prompt": "\n".join(f"[{t.code}] {cards[t.code].title}" for t in trends),
        "trends": [hermes_payload(t, cards[t.code]) for t in trends],
        "cross_dependencies": [{
            "id": m.id, "title": m.title, "linked_trends": m.linked_trend_codes,
            "summary": m.consumer_pain_summary, "investment_thesis": m.investment_or_product_thesis,
            "kind": "hypothesis",
        } for m in metas],
    }


@app.get("/api/hermes/search", tags=["1. Hermes Read/Write API"])
@app.get("/api/search", tags=["1. Hermes Read/Write API"])
async def hermes_semantic_rag_search(request: Request, q: str, limit: int = 7,
                                    scope: Literal["confirmed", "imports"] = "confirmed",
                                    db: AsyncSession = Depends(get_db)):
    if not q.strip():
        raise HTTPException(422, "Запрос должен содержать текст")
    now = utcnow()
    if scope == "imports":
        require_ingest(request)
        allowed = TrendMemory.provenance == "hermes"
    else:
        confirmed_codes = {card.code for card in await trend_feed(db, now)}
        if not confirmed_codes:
            return {"query": q, "rag_context_for_hermes_prompt": "", "matches": []}
        allowed = TrendMemory.code.in_(confirmed_codes)
    try:
        embedding_model, q_vec = await DynamicModelRouter.get_semantic_embedding(db, q)
    except ModelUnavailable as exc:
        raise HTTPException(503, str(exc)) from exc
    dist_col = TrendMemory.embedding.cosine_distance(q_vec).label("dist")
    stmt = (
        select(TrendMemory, dist_col).options(defer(TrendMemory.embedding))
        .where(allowed, TrendMemory.embedding_model == embedding_model,
               dist_col < TrendMathEngine.MATCH_DISTANCE)
        .order_by(dist_col)
        .limit(max(1, min(limit, 100)))
    )
    rows = (await db.execute(stmt)).all()
    if scope == "confirmed":
        cards = {card.code: card for card in await trend_feed(db, now, details=True, include_quotes=True,
                                                            codes=[trend.code for trend, _ in rows])}
        rows = [(trend, distance) for trend, distance in rows if trend.code in cards]
    client_ip = request.client.host if request.client else "Hermes"
    await log_user_action(db, f"Hermes ({client_ip})", "HERMES_RAG_SEARCH", f"q='{q}'", f"Найдено {len(rows)} совпадений")

    results = []
    for trend, distance in rows:
        result = imported_trend_payload(trend) if scope == "imports" else hermes_payload(trend, cards[trend.code])
        result["similarity_score"] = round(max(0.0, 1.0 - float(distance)), 3)
        if scope == "confirmed":
            result["delta_history"] = result["latest_events"]
        results.append(result)
    return {
        "query": q,
        "rag_context_for_hermes_prompt": "\n".join(f"[{item['code']}] {item['title']}" for item in results),
        "matches": results,
    }


# =====================================================================
# РАЗДЕЛ 2. УПРАВЛЕНИЕ РОЕМ, ТЕЛЕМЕТРИЯ И ДОСКА ТАНЦЕВ (BLACKBOARD)
# =====================================================================
@app.get("/api/swarm/status", tags=["2. Управление Роем"])
async def get_swarm_status(db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    agents = (await db.execute(select(AgentTelemetry).order_by(AgentTelemetry.agent_type, AgentTelemetry.agent_id))).scalars().all()
    blackboard = (await db.execute(select(SwarmBlackboard).where(SwarmBlackboard.status == "ACTIVE").order_by(SwarmBlackboard.created_at.desc()).limit(10))).scalars().all()
    return {
        "is_running": swarm_controller.is_running,
        "scout_count": swarm_controller.scout_count,
        "agents": agents,
        "blackboard": [{
            "id": b.id,
            "source_resource_name": b.source_resource_name,
            "signal_summary": b.signal_summary,
            "search_queries": b.search_queries,
            "target_block_types": b.target_block_types,
            "checked_by_blocks": b.checked_by_blocks,
            "priority_boost": b.priority_boost
        } for b in blackboard]
    }


@app.post("/api/swarm/toggle", tags=["2. Управление Роем"])
async def toggle_swarm(request: Request, run: bool, db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    settings = await db.get(SwarmSettings, 1, with_for_update=True)
    if run:
        await swarm_controller.start(scout_count=settings.scout_count)
    else:
        await swarm_controller.stop()
    settings.is_running = run
    await log_user_action(db, request.client.host, "SWARM_TOGGLE", "Рой Улья", f"Статус роя: {'ВЫЛЕТ' if run else 'ПАУЗА'}")
    return {"is_running": swarm_controller.is_running}


@app.post("/api/swarm/scale", tags=["2. Управление Роем"])
async def scale_swarm_scouts(request: Request, scout_count: int = Query(ge=1, le=100),
                             db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    settings = await db.get(SwarmSettings, 1, with_for_update=True)
    old_c = settings.scout_count
    await swarm_controller.scale_scouts(scout_count)
    settings.scout_count = scout_count
    await log_user_action(db, request.client.host, "SWARM_SCALE", "Штат Пчёл", f"Разведчиц: {old_c} -> {swarm_controller.scout_count}")
    return {"status": "scaled", "scout_count": swarm_controller.scout_count}


# =====================================================================
# РАЗДЕЛ 3. СОТЫ ПАМЯТИ И МЕТА-ИНСАЙТЫ
# =====================================================================
@app.get("/api/memory/trends", tags=["3. Соты Памяти"])
@app.get("/memory/trends", tags=["3. Соты Памяти"])
async def get_trends(status: str | None = None, db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    stmt = select(TrendMemory).order_by(TrendMemory.acceleration_2nd.desc().nullslast(), TrendMemory.decayed_mentions.desc().nullslast(), TrendMemory.last_updated_at.desc())
    if status:
        stmt = stmt.where(TrendMemory.lifecycle_status == status)
    else:
        stmt = stmt.where(TrendMemory.lifecycle_status != "IGNORED_NOISE")
    rows = (await db.execute(stmt)).scalars().all()
    return [{
        "code": r.code, "title": r.title, "core_essence": r.core_essence,
        "keywords_multilang": r.keywords_multilang, "lifecycle_status": r.lifecycle_status,
        "origin_geo": r.origin_geo, "geo_spread": r.geo_spread,
        "unique_authors_count": r.unique_authors_count, "velocity": r.velocity,
        "z_score": r.z_score, "acceleration_rate": r.acceleration_rate, "acceleration_2nd": r.acceleration_2nd,
        "is_in_mainstream_media": r.is_in_mainstream_media, "daily_mentions": r.daily_mentions,
        "mentions_total": r.mentions_total, "delta_history": r.delta_history
    } for r in rows]


@app.get("/api/memory/phenomena", response_model=list[PhenomenonFrequency], tags=["3. Соты Памяти"])
async def operator_phenomena(limit: int = Query(50, ge=1, le=100), before_id: int | None = None,
                            db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    return await monitored_phenomena(db, limit, before_id)


@app.get("/api/hermes/v1/phenomena", response_model=list[PhenomenonFrequency], tags=["1. Hermes Read/Write API"])
async def hermes_phenomena(limit: int = Query(50, ge=1, le=100), before_id: int | None = None,
                          db: AsyncSession = Depends(get_db), _access: None = Depends(require_ingest)):
    return await monitored_phenomena(db, limit, before_id)


class MarketWatchInput(BaseModel):
    sku: int = Field(gt=0, le=2**63 - 1)
    search_text: str = Field(min_length=1, max_length=120)


@app.post("/api/memory/phenomena/{phenomenon_id}/market", tags=["3. Соты Памяти"])
async def watch_wb_orders(phenomenon_id: int, payload: MarketWatchInput, db: AsyncSession = Depends(get_db),
                          _access: None = Depends(require_operator)):
    anchor = await db.get(BaselineObservation, phenomenon_id)
    if not anchor or anchor.id != anchor.cluster_id:
        raise HTTPException(404, "Явление отсутствует в памяти")
    query = " ".join(payload.search_text.casefold().split())
    if not query:
        raise HTTPException(422, "Поисковый запрос пуст")
    await db.execute(text("SELECT pg_advisory_xact_lock(76393202)"))
    if await db.get(MarketOrderWatch, (phenomenon_id, payload.sku, query)) is None:
        db.add(MarketOrderWatch(phenomenon_id=phenomenon_id, sku=payload.sku, search_text=query))
    await db.commit()
    credential = await ResourceConnectorEngine.get_credentials(db, "wb_analytics")
    return {"status": "scheduled" if credential and (credential.api_key_or_token or "").strip() else "requires_access"}


async def phenomenon_market(phenomenon_id: int, db: AsyncSession):
    rows = (await db.scalars(select(MarketOrderWatch).where(MarketOrderWatch.phenomenon_id == phenomenon_id)
                            .order_by(MarketOrderWatch.sku, MarketOrderWatch.search_text))).all()
    return [{"platform": "wildberries", "scope": "seller_sku_search_orders", "sku": watch.sku,
             "search_text": watch.search_text, "daily_orders": watch.points, "last_success_at": watch.last_success_at,
             "last_error": watch.last_error} for watch in rows]


@app.get("/api/memory/phenomena/{phenomenon_id}/market", tags=["3. Соты Памяти"])
async def operator_market(phenomenon_id: int, db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    return await phenomenon_market(phenomenon_id, db)


@app.get("/api/hermes/v1/phenomena/{phenomenon_id}/market", tags=["1. Hermes Read/Write API"])
async def hermes_market(phenomenon_id: int, db: AsyncSession = Depends(get_db), _access: None = Depends(require_ingest)):
    return await phenomenon_market(phenomenon_id, db)


@app.post("/api/memory/clear", tags=["3. Соты Памяти"])
async def clear_memory_comb(request: Request, db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    await db.execute(text("SELECT pg_advisory_xact_lock(76393160)"))
    await db.execute(delete(TrendMemory))
    await db.execute(delete(MetaInsight))
    await db.execute(delete(SwarmBlackboard))
    await log_user_action(db, request.client.host, "MEMORY_CLEAR", "Соты Памяти", "Очистка накопленных трендов и инсайтов")
    return {"status": "cleared"}


@app.get("/api/memory/meta-insights", tags=["3. Соты Памяти"])
async def get_meta_insights(db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    return (await db.execute(select(MetaInsight).order_by(MetaInsight.created_at.desc()))).scalars().all()


@app.get("/api/hermes/insights", tags=["1. Hermes Read/Write API"])
@app.get("/api/insights", tags=["1. Hermes Read/Write API"])
async def get_confirmed_hermes_insights(db: AsyncSession = Depends(get_db)):
    cards = await trend_feed(db, utcnow())
    return await eligible_insights(db, {card.code for card in cards}, 100)


@app.patch("/api/memory/trends/{code}", tags=["3. Соты Памяти"])
@app.patch("/memory/trends/{code}/status", tags=["3. Соты Памяти"])
async def change_trend_status(request: Request, code: str, status: str = "IGNORED_NOISE", db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    tr = (await db.execute(select(TrendMemory).where(TrendMemory.code == code))).scalars().first()
    if not tr:
        raise HTTPException(404)
    tr.lifecycle_status = status
    await log_user_action(db, request.client.host, "TREND_STATUS_CHANGE", code, f"Статус изменен на {status}")
    return {"status": "ok"}


# =====================================================================
# РАЗДЕЛ 4. СМЫСЛОВЫЕ БЛОКИ, 120+ РЕСУРСОВ И КЛЮЧИ КОННЕКТОРОВ
# =====================================================================
@app.get("/api/resources", tags=["4. Ресурсы и Коннекторы"])
@app.get("/admin/resources/heatmap", tags=["4. Ресурсы и Коннекторы"])
async def get_all_resources(db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    blocks = (await db.execute(select(SemanticBlock))).scalars().all()
    resources = (await db.execute(select(Resource).order_by(Resource.temperature.desc()))).scalars().all()
    creds = (await db.execute(select(ConnectorCredential).where(ConnectorCredential.service_name != "ozon_api"))).scalars().all()
    since = utcnow() - timedelta(hours=24)
    active = [resource for resource in resources if resource.is_active]
    coverage = {
        "active": len(active),
        "attempted_24h": sum(resource.last_crawled_at is not None and resource.last_crawled_at >= since for resource in active),
        "successful_24h": sum(resource.last_success_at is not None and resource.last_success_at >= since for resource in active),
    }
    monitoring = dict((await db.execute(
        select(BaselineObservation.monitoring_status, func.count()).where(
            BaselineObservation.id == BaselineObservation.cluster_id,
            BaselineObservation.monitoring_status.is_not(None),
        ).group_by(BaselineObservation.monitoring_status)
    )).all())
    masked_creds = []
    for c in creds:
        if c.service_name == "wb_mpstats":
            continue
        val = c.api_key_or_token or ""
        try:
            address = urlsplit(val)
            is_local_address = address.scheme in {"http", "https"} and address.hostname and address.username is None and not (
                address.query or address.fragment
            )
        except ValueError:
            is_local_address = False
        if val and not is_local_address:
            val = "***" + val[-4:] if len(val) > 4 else "***"
        masked_creds.append({"service_name": c.service_name, "title": c.title, "api_key_or_token": val})
    return {"blocks": blocks, "resources": resources, "credentials": masked_creds,
            "coverage": coverage, "monitoring": monitoring}


@app.post("/api/blocks", tags=["4. Ресурсы и Коннекторы"])
@app.post("/admin/blocks", tags=["4. Ресурсы и Коннекторы"])
async def create_semantic_block(request: Request, payload: BlockCreateSchema, db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    new_b = SemanticBlock(**payload.model_dump())
    db.add(new_b)
    await db.commit()
    await db.refresh(new_b)
    await log_user_action(db, request.client.host, "BLOCK_CREATE", new_b.name, f"Создан смысловой блок [{new_b.block_type}]")
    return new_b


@app.post("/api/resources", tags=["4. Ресурсы и Коннекторы"])
@app.post("/admin/resources", tags=["4. Ресурсы и Коннекторы"])
async def add_new_resource(request: Request, payload: ResourceCreateSchema, db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    if await db.get(SemanticBlock, payload.block_id) is None:
        raise HTTPException(422, "Смысловой блок отсутствует")
    new_r = Resource(**payload.model_dump())
    db.add(new_r)
    await db.commit()
    await db.refresh(new_r)
    await log_user_action(db, request.client.host, "RESOURCE_ADD", new_r.name, f"Добавлен ресурс {new_r.url_or_id} ({new_r.connector_type})")
    return {"status": "added", "id": new_r.id}


@app.put("/api/resources/{res_id}", tags=["4. Ресурсы и Коннекторы"])
async def update_resource(request: Request, res_id: int, payload: ResourceCreateSchema,
                          db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    resource = await db.get(Resource, res_id, with_for_update=True)
    if resource is None:
        raise HTTPException(404, "Источник отсутствует")
    if await db.get(SemanticBlock, payload.block_id) is None:
        raise HTTPException(422, "Смысловой блок отсутствует")
    fields = payload.model_dump(exclude_unset=True)
    capture_fields = {"block_id", "url_or_id", "connector_type", "connector_config", "geo_region", "tags"}
    if any(fields[key] != getattr(resource, key) for key in fields.keys() & capture_fields):
        resource.connector_changed_at = utcnow()
        resource.last_success_at = resource.last_crawled_at = resource.cooldown_until = None
        resource.last_error, resource.fail_count, resource.health_status = None, 0, "QUEUED"
    if resource.name != payload.name and not resource.original_name:
        resource.original_name = resource.name
    for key, value in fields.items():
        setattr(resource, key, value)
    await log_user_action(db, request.client.host, "RESOURCE_UPDATE", resource.name, "Изменены настройки источника")
    return {"status": "saved", "id": resource.id}


@app.patch("/api/resources/{res_id}/toggle", tags=["4. Ресурсы и Коннекторы"])
async def toggle_resource(request: Request, res_id: int, db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    r = (await db.execute(select(Resource).where(Resource.id == res_id))).scalars().first()
    if r:
        r.is_active = not r.is_active
        await log_user_action(db, request.client.host, "RESOURCE_TOGGLE", r.name, f"Ресурс {'включен' if r.is_active else 'выключен'}")
    return {"status": "ok"}


@app.delete("/api/resources/{res_id}", tags=["4. Ресурсы и Коннекторы"])
async def delete_resource(request: Request, res_id: int, db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    r = (await db.execute(select(Resource).where(Resource.id == res_id))).scalars().first()
    if r:
        name = r.name
        await db.delete(r)
        await log_user_action(db, request.client.host, "RESOURCE_DELETE", name, "Ресурс удален пользователем")
    return {"status": "deleted"}


@app.post("/api/credentials", tags=["4. Ресурсы и Коннекторы"])
async def save_credential(request: Request, payload: CredentialUpdateSchema, db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    if payload.api_key_or_token.startswith("***"):
        return {"status": "unchanged"}
    c = (await db.execute(select(ConnectorCredential).where(ConnectorCredential.service_name == payload.service_name))).scalars().first()
    if c:
        c.api_key_or_token = payload.api_key_or_token
    else:
        db.add(ConnectorCredential(**payload.model_dump()))
    await log_user_action(db, request.client.host, "CREDENTIAL_UPDATE", payload.service_name, f"Обновлен доступ: {payload.title}")
    return {"status": "saved"}


# =====================================================================
# РАЗДЕЛ 5. УПРАВЛЕНИЕ МОДЕЛЯМИ И ПРОМПТАМИ РОЛЕЙ
# =====================================================================
@app.get("/api/models", tags=["5. Модели и Промпты"])
@app.get("/admin/models", tags=["5. Модели и Промпты"])
async def get_models(db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    return (await db.execute(select(AgentRoleConfig))).scalars().all()


@app.post("/api/models", tags=["5. Модели и Промпты"])
@app.post("/admin/models", tags=["5. Модели и Промпты"])
async def save_model(request: Request, payload: RoleConfigSchema, db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    m = (await db.execute(select(AgentRoleConfig).where(AgentRoleConfig.role_name == payload.role_name))).scalars().first()
    if m:
        for k, v in payload.model_dump(exclude_unset=True).items():
            setattr(m, k, v)
    else:
        db.add(AgentRoleConfig(**payload.model_dump()))
    await log_user_action(db, request.client.host, "MODEL_PROMPT_UPDATE", payload.role_name, f"Обновлена модель/промпт ({payload.provider}/{payload.model_name})")
    return {"status": "saved"}


# =====================================================================
# РАЗДЕЛ 6. ЛОГИ ДЕЙСТВИЙ ПОЛЬЗОВАТЕЛЕЙ И ЗАПРОСОВ ГЕРМЕСА
# =====================================================================
@app.get("/api/audit-logs", tags=["6. Audit Log"])
async def get_audit_logs(db: AsyncSession = Depends(get_db), _access: None = Depends(require_operator)):
    return (await db.execute(select(UserAuditLog).order_by(UserAuditLog.created_at.desc()).limit(150))).scalars().all()


WEB_DIRECTORY = Path(__file__).resolve().parent


@app.get("/", include_in_schema=False)
async def dashboard():
    return FileResponse(WEB_DIRECTORY / "dashboard.html")


@app.get("/settings", include_in_schema=False)
async def admin_dashboard(_access: None = Depends(require_operator)):
    return FileResponse(WEB_DIRECTORY / "settings.html")


@app.get("/health/ready", include_in_schema=False)
async def readiness(db: AsyncSession = Depends(get_db)):
    await db.execute(select(1))
    return {"status": "ready"}


@app.get("/api/swarm/usage", tags=["2. Управление Ульем"])
async def get_usage(_access: None = Depends(require_operator)):
    return usage_snapshot()


@app.get("/api/dashboard/trends", response_model=TrendFeed)
@app.get("/api/hermes/v1/trends", response_model=TrendFeed, tags=["1. Hermes Read/Write API"])
async def public_trend_feed(request: Request, db: AsyncSession = Depends(get_db)):
    now = utcnow()
    obs = BaselineObservation
    assessed = await db.scalar(select(select(obs.id).where(
        obs.id == obs.cluster_id, obs.frequency_activity["pattern"].as_string().in_(("rising", "falling", "flat", "fluctuating")),
        obs.frequency_activity["coverage_version"].as_integer() == SCAN_COVERAGE_VERSION,
    ).exists()))
    feed = TrendFeed(items=await trend_feed(db, now), observed_days=await observation_days(db, now),
                     is_running=swarm_controller.is_running, has_assessed_phenomena=bool(assessed))
    body = feed.model_dump_json()
    tag = '"' + sha256(body.encode()).hexdigest() + '"'
    headers = {"ETag": tag, "Cache-Control": "private, no-cache"}
    received = request.headers.get("if-none-match", "")
    if any(value.strip().removeprefix("W/") in (tag, "*") for value in received.split(",")):
        return Response(status_code=304, headers=headers)
    return Response(content=body, media_type="application/json", headers=headers)


@app.get("/api/dashboard/trends/{code}", response_model=TrendDetails, response_model_exclude_none=True)
@app.get(
    "/api/hermes/v1/trends/{code}", response_model=TrendDetails, response_model_exclude_none=True,
    tags=["1. Hermes Read/Write API"],
)
async def public_trend_details(code: str, include_quotes: bool = False, db: AsyncSession = Depends(get_db)):
    cards = await trend_feed(db, utcnow(), code=code, include_quotes=include_quotes)
    if not cards:
        raise HTTPException(404, "Тренд отсутствует в текущей ленте")
    return cards[0]
