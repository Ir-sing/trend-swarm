from datetime import datetime, timezone
from sqlalchemy import BigInteger, Column, Integer, String, Float, Boolean, Date, DateTime, ForeignKey, Text, JSON
from sqlalchemy.orm import relationship
from pgvector.sqlalchemy import Vector
from app.database import Base


SCAN_COVERAGE_VERSION = 6


def utcnow():
    return datetime.now(timezone.utc)


class ConnectorCredential(Base):
    __tablename__ = "connector_credentials"
    service_name = Column(String, primary_key=True)
    title = Column(String, nullable=False)
    api_key_or_token = Column(Text, default="")
    extra_headers = Column(JSON, default={})
    updated_at = Column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class AgentTelemetry(Base):
    __tablename__ = "agent_telemetry"
    agent_id = Column(String, primary_key=True)
    agent_type = Column(String, default="РАЗВЕДЧИЦА")
    state = Column(String, default="STOPPED")
    current_resource = Column(String, default="-")
    current_action = Column(Text, default="Ожидание запуска")
    items_processed = Column(Integer, default=0)
    updated_at = Column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)


class AgentRoleConfig(Base):
    __tablename__ = "agent_role_configs"
    role_name = Column(String, primary_key=True)
    title = Column(String, nullable=False)
    provider = Column(String, nullable=False)
    model_name = Column(String, nullable=False)
    api_base = Column(String, nullable=True)
    credential_service = Column(String, default="llm_local")
    temperature = Column(Float, default=0.2)
    timeout_seconds = Column(Float, default=90.0)
    system_prompt = Column(Text, nullable=False)


class SemanticBlock(Base):
    __tablename__ = "semantic_blocks"
    id = Column(Integer, primary_key=True)
    name = Column(String, unique=True, nullable=False)
    block_type = Column(String, nullable=False)
    description = Column(Text)
    resources = relationship("Resource", back_populates="block")


class Resource(Base):
    __tablename__ = "resources"
    id = Column(Integer, primary_key=True)
    block_id = Column(Integer, ForeignKey("semantic_blocks.id"), nullable=False)
    name = Column(String, nullable=False)
    url_or_id = Column(String, nullable=False)
    connector_type = Column(String, nullable=False)
    connector_config = Column(JSON, default={})
    geo_region = Column(String, default="RU")
    tags = Column(JSON, default=[])
    is_active = Column(Boolean, default=True)
    temperature = Column(Float, default=60.0)
    locked_by_agent = Column(String, nullable=True)
    locked_at = Column(DateTime(timezone=True), nullable=True)
    last_crawled_at = Column(DateTime(timezone=True), nullable=True)
    last_success_at = Column(DateTime(timezone=True))
    connector_changed_at = Column(DateTime(timezone=True))
    original_name = Column(String)
    cooldown_until = Column(DateTime(timezone=True), nullable=True)
    last_content_hash = Column(String, nullable=True)
    health_status = Column(String, default="HEALTHY")
    fail_count = Column(Integer, default=0)
    last_error = Column(Text, nullable=True)
    block = relationship("SemanticBlock", back_populates="resources")


class SwarmSettings(Base):
    __tablename__ = "swarm_settings"
    id = Column(Integer, primary_key=True)
    is_running = Column(Boolean, nullable=False, default=True)
    scout_count = Column(Integer, nullable=False, default=4)


class SwarmBlackboard(Base):
    __tablename__ = "swarm_blackboard"
    id = Column(Integer, primary_key=True)
    created_at = Column(DateTime(timezone=True), default=utcnow)
    source_resource_name = Column(String)
    last_checked_at = Column(DateTime(timezone=True))
    signal_summary = Column(Text, nullable=False)
    search_queries = Column(JSON, nullable=False)
    embedding = Column(Vector(1024), nullable=True)
    target_block_types = Column(JSON, nullable=False)
    checked_by_blocks = Column(JSON, default=[])
    confirmations = Column(JSON, default=[])
    cluster_id = Column(Integer)
    priority_boost = Column(Float, default=1.0)
    status = Column(String, default="ACTIVE")


# СКРЫТАЯ БАЗА ФОНОВЫХ НАБЛЮДЕНИЙ И СОБЫТИЙ НУЛЕВОЙ ЧАСТОТЫ (Baseline)
class BaselineObservation(Base):
    __tablename__ = "baseline_observations"
    id = Column(Integer, primary_key=True)
    observed_at = Column(DateTime(timezone=True), default=utcnow, index=True)
    published_at = Column(DateTime(timezone=True))
    published_day = Column(Date)
    detected_at = Column(DateTime(timezone=True))
    monitoring_status = Column(String)
    last_evaluated_at = Column(DateTime(timezone=True))
    next_evaluation_at = Column(DateTime(timezone=True))
    frequency_activity = Column(JSON)
    phenomenon_title = Column(String, nullable=False)
    phenomenon_essence = Column(Text, nullable=False)
    key_phrases = Column(JSON, default=[])
    embedding = Column(Vector(1024), nullable=True)
    source_name = Column(String, nullable=False)
    author_id = Column(String, nullable=False)
    geo_region = Column(String, default="GLOBAL")
    source_id = Column(Integer, ForeignKey("resources.id", ondelete="SET NULL"), index=True)
    document_key = Column(String)
    content_key = Column(String)
    source_host = Column(String)
    evidence_text = Column(Text)
    evidence_focus = Column(Text)
    evidence_url = Column(String)
    media_kind = Column(String)
    is_derived = Column(Boolean)
    origin_quote = Column(Text)
    origin_kind = Column(String)
    is_mainstream = Column(Boolean, default=False)
    embedding_model = Column(String, index=True)
    cluster_id = Column(Integer, index=True)
    trend_id = Column(Integer, ForeignKey("trend_memory.id", ondelete="SET NULL"), index=True)
    is_promoted = Column(Boolean, default=False)


class MarketOrderWatch(Base):
    __tablename__ = "market_order_watches"
    phenomenon_id = Column(Integer, ForeignKey("baseline_observations.id", ondelete="CASCADE"), primary_key=True)
    sku = Column(BigInteger, primary_key=True)
    search_text = Column(String(120), primary_key=True)
    points = Column(JSON, default=list, nullable=False)
    last_attempted_at = Column(DateTime(timezone=True))
    last_success_at = Column(DateTime(timezone=True))
    last_error = Column(String)


class SourceScan(Base):
    __tablename__ = "source_scans"
    id = Column(Integer, primary_key=True)
    source_id = Column(Integer, ForeignKey("resources.id", ondelete="SET NULL"), index=True)
    scanned_at = Column(DateTime(timezone=True), nullable=False, default=utcnow, index=True)
    comparable = Column(Boolean, default=False)
    coverage_version = Column(Integer, default=SCAN_COVERAGE_VERSION)
    feed_head = Column(String)
    covered_from = Column(DateTime(timezone=True))
    succeeded = Column(Boolean, default=True)
    diagnosis = Column(String)


PENDING_SCAN_DIAGNOSIS = "Публикации получены и ждут разбора"


class PendingSourceScan(Base):
    __tablename__ = "pending_source_scans"
    source_id = Column(Integer, ForeignKey("resources.id", ondelete="CASCADE"), nullable=False, index=True)
    scan_id = Column(Integer, ForeignKey("source_scans.id", ondelete="CASCADE"), primary_key=True)
    ready_at = Column(DateTime(timezone=True), nullable=False, index=True)
    source_signature = Column(String, nullable=False)
    payload = Column(JSON, nullable=False)


class SourceDocument(Base):
    __tablename__ = "source_documents"
    source_id = Column(Integer, ForeignKey("resources.id", ondelete="CASCADE"), primary_key=True)
    document_key = Column(String, primary_key=True)
    visual_complete = Column(Boolean)
    visual_attempted_at = Column(DateTime(timezone=True))
    visual_error = Column(String)


class TrendMemory(Base):
    __tablename__ = "trend_memory"
    id = Column(Integer, primary_key=True)
    code = Column(String, unique=True, nullable=False)
    title = Column(String, nullable=False)
    core_essence = Column(Text, nullable=False)
    provenance = Column(String)
    keywords_multilang = Column(JSON, default=[])
    embedding = Column(Vector(1024), nullable=True)
    embedding_model = Column(String, index=True)
    acceleration_2nd = Column(Float)
    synthesized_at = Column(DateTime(timezone=True))
    growth_proof = Column(JSON)
    reader_title = Column(String)
    reader_summary = Column(Text)
    reader_checked_at = Column(DateTime(timezone=True))
    reader_evidence_id = Column(Integer)
    decayed_mentions = Column(Float)
    mentions_total = Column(Integer)
    daily_mentions = Column(JSON)
    lifecycle_status = Column(String, default="CALIBRATING_BASELINE")
    first_seen_at = Column(DateTime(timezone=True), default=utcnow)
    last_updated_at = Column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)
    last_analyzed_at = Column(DateTime(timezone=True), nullable=True)
    origin_geo = Column(String, default="GLOBAL")
    geo_spread = Column(JSON, default=[])
    unique_authors_count = Column(Integer, default=1)
    velocity = Column(Float, default=0.0)
    z_score = Column(Float, default=0.0)
    acceleration_rate = Column(Float, default=0.0)
    is_in_mainstream_media = Column(Boolean, default=False)
    delta_history = Column(JSON, default=[])


class MetaInsight(Base):
    __tablename__ = "meta_insights"
    id = Column(Integer, primary_key=True)
    created_at = Column(DateTime(timezone=True), default=utcnow)
    title = Column(String, nullable=False)
    linked_trend_codes = Column(JSON, nullable=False)
    pattern_type = Column(String, default="CROSS_INDUSTRY")
    provenance = Column(String)
    consumer_pain_summary = Column(Text, nullable=False)
    investment_or_product_thesis = Column(Text, nullable=True)
    confidence_score = Column(Float, nullable=True)


class UserAuditLog(Base):
    __tablename__ = "user_audit_logs"
    id = Column(Integer, primary_key=True)
    created_at = Column(DateTime(timezone=True), default=utcnow)
    actor = Column(String, nullable=False)
    action_type = Column(String, nullable=False)
    target = Column(String, nullable=False)
    details = Column(Text, nullable=False)


class MemoryPairReview(Base):
    __tablename__ = "memory_pair_reviews"
    first_id = Column(Integer, ForeignKey("trend_memory.id", ondelete="CASCADE"), primary_key=True)
    second_id = Column(Integer, ForeignKey("trend_memory.id", ondelete="CASCADE"), primary_key=True)


class PhenomenonReview(Base):
    __tablename__ = "phenomenon_reviews"
    evidence_pair_key = Column(String, primary_key=True)
    same_phenomenon = Column(Boolean, nullable=False)


class ObservationContextReview(Base):
    __tablename__ = "observation_context_reviews"
    demand_id = Column(Integer, ForeignKey("baseline_observations.id", ondelete="CASCADE"), primary_key=True)
    context_id = Column(Integer, ForeignKey("baseline_observations.id", ondelete="CASCADE"), primary_key=True)
    kind = Column(String)
    subject = Column(Text)
    context_subject = Column(Text)
    review_version = Column(Integer)
