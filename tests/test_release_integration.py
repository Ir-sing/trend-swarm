import asyncio
import json
import os
import unittest
from datetime import timedelta
from unittest.mock import AsyncMock, patch
from uuid import uuid4

import httpx
from sqlalchemy import delete, select

from app.database import AsyncSessionLocal, get_db
from app.connectors import ConnectorFailure, ResourceConnectorEngine, SourceBatch
from app.llm_router import DynamicModelRouter, ModelUnavailable
from app.main import app, lifespan
from app.math_engine import COVERAGE_GAP, TrendMathEngine, joined_coverage
from app.models import PENDING_SCAN_DIAGNOSIS, SCAN_COVERAGE_VERSION, BaselineObservation, MetaInsight, ObservationContextReview, PendingSourceScan, PhenomenonReview, Resource, SemanticBlock, SourceDocument, SourceScan, SwarmBlackboard, SwarmSettings, TrendMemory
from app.swarm_worker import ExtractionBatchError, ReceiverMathBeeAgent, ScoutAndForagerBee, captured_payload, digest, evidence_pair_key, source_document, source_document_namespace, source_signature, swarm_controller, utcnow
from app.trend_feed import observation_days, trend_feed


@unittest.skipUnless(os.getenv("SWARM_TEST_POSTGRES") == "1", "requires a disposable PostgreSQL with pgvector")
class ReleaseIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        startup = patch.object(swarm_controller, "start", new=AsyncMock())
        startup.start()
        self.addCleanup(startup.stop)
        self.server = lifespan(app)
        await self.server.__aenter__()
        self.addAsyncCleanup(self.server.__aexit__, None, None, None)
        self.scout = ScoutAndForagerBee("release-qa", swarm_controller)
        self.prefix = uuid4().hex[:12]
        self.now = utcnow()

    async def source(self, db, name, block_type="consumer"):
        block = await db.scalar(select(SemanticBlock.id).where(SemanticBlock.block_type == block_type))
        host = f"{self.prefix}-{name}.example"
        resource = Resource(name=host, url_or_id=f"https://{host}/", connector_type="rss_feed",
                            block_id=block, is_active=False)
        db.add(resource)
        await db.flush()
        return resource

    def occurrence(self, resource, number, quote, origin_kind="firsthand"):
        published = TrendMathEngine.day_start(self.now) - timedelta(minutes=15)
        return {
            "source_id": resource.id, "source_host": resource.name, "source_name": resource.name,
            "document_key": f"doc-{number}", "content_key": f"body-{number}", "author_id": f"author-{number}",
            "evidence_url": f"{resource.url_or_id}{number}", "evidence_text": quote, "evidence_focus": quote,
            "origin_kind": origin_kind, "origin_quote": quote if origin_kind else None,
            "phenomenon_title": quote, "phenomenon_essence": quote, "is_mainstream": False,
            "observed_at": published, "detected_at": self.now - timedelta(minutes=10),
            "published_at": published,
        }

    def measured_windows(self, resource):
        day = timedelta(days=1)
        end = TrendMathEngine.day_start(self.now)
        return [SourceScan(source_id=resource.id, scanned_at=end - i * day, comparable=True,
                           covered_from=end - (i + 1) * day) for i in range(TrendMathEngine.MIN_OBSERVATION_DAYS)]

    async def test_recent_feed_read_does_not_replace_a_targeted_search(self):
        async with AsyncSessionLocal() as db:
            block = SemanticBlock(name=self.prefix, block_type=self.prefix)
            db.add(block)
            origin = await self.source(db, "first-observation")
            source = Resource(name=f"target-{self.prefix}", url_or_id="https://t.me/s/example",
                              block_id=block.id, connector_type="telegram_web", is_active=True,
                              last_success_at=self.now)
            evidence = BaselineObservation(**self.occurrence(origin, 1, "Я пью газировку с клетчаткой."),
                                           monitoring_status="SIGNAL")
            db.add_all([source, evidence])
            await db.flush()
            cluster_id, source_id = evidence.id, source.id
            evidence.cluster_id = cluster_id
            signal = SwarmBlackboard(created_at=self.now - timedelta(days=1), source_resource_name=origin.name,
                                     signal_summary=evidence.evidence_text, search_queries=["газировка с клетчаткой"],
                                     target_block_types=[self.prefix], cluster_id=cluster_id,
                                     confirmations=[{"source_id": source_id, "status": "checked"}])
            db.add(signal)
            await db.flush()
            signal_id, origin_id, block_id = signal.id, origin.id, block.id
            try:
                fetch = AsyncMock(side_effect=[ConnectorFailure("test timeout"),
                                                SourceBatch([], complete=False, incomplete_reason="test partial"),
                                                SourceBatch([])])
                with patch.object(ResourceConnectorEngine, "fetch", new=fetch):
                    await self.scout.check_target_source(db)
                    self.assertEqual(fetch.call_args.kwargs["search_query"], "газировка с клетчаткой")
                    signal = await db.get(SwarmBlackboard, signal_id)
                    self.assertEqual(signal.status, "ACTIVE")
                    self.assertEqual(signal.confirmations[0]["status"], "unavailable")
                    await self.scout.check_target_source(db)
                    self.assertEqual(fetch.await_count, 1)
                    source = await db.get(Resource, source_id)
                    source.last_success_at = utcnow()
                    await db.commit()
                    await self.scout.check_target_source(db)
                    signal = await db.get(SwarmBlackboard, signal_id)
                    self.assertEqual(fetch.await_count, 2)
                    self.assertEqual(signal.status, "ACTIVE")
                    self.assertEqual(signal.confirmations[0]["reason"], "test partial")
                    source = await db.get(Resource, source_id)
                    source.last_success_at = utcnow()
                    await db.commit()
                    await self.scout.check_target_source(db)
                    signal = await db.get(SwarmBlackboard, signal_id)
                    self.assertEqual(fetch.await_count, 3)
                    self.assertEqual(signal.status, "CHECKS_COMPLETE")
                    self.assertEqual(signal.confirmations[0]["status"], "target_checked")
            finally:
                await db.rollback()
                for model, condition in (
                    (SwarmBlackboard, SwarmBlackboard.id == signal_id),
                    (BaselineObservation, BaselineObservation.id == cluster_id),
                    (Resource, Resource.id.in_([source_id, origin_id])),
                    (SemanticBlock, SemanticBlock.id == block_id),
                ):
                    await db.execute(delete(model).where(condition))
                await db.commit()

    async def test_hermes_can_read_and_search_its_imports_with_its_own_token(self):
        transport = httpx.ASGITransport(app=app)
        title = f"Import {self.prefix}"
        auth = {"Authorization": "Bearer qa-hermes"}
        embedding = (f"hermes-{self.prefix}", [1.0] + [0.0] * 1023)
        try:
            with patch.dict(os.environ, {"SWARM_HERMES_TOKEN": "qa-hermes"}), \
                    patch.object(DynamicModelRouter, "get_semantic_embedding", new=AsyncMock(return_value=embedding)):
                async with httpx.AsyncClient(transport=transport, base_url="http://qa.test") as client:
                    trend = (await client.post("/api/hermes/trends", headers=auth,
                                               json={"title": title, "essence": "Тестовая запись Гермеса"})).json()
                    insight = (await client.post("/api/hermes/ingest-insight", headers=auth,
                                                 json={"title": title, "summary": "Тестовая гипотеза"})).json()
                    self.assertEqual((await client.get(trend["read_url"], headers=auth)).json()["code"], trend["code"])
                    self.assertEqual((await client.get(insight["read_url"], headers=auth)).json()["id"], insight["id"])
                    self.assertEqual((await client.get(trend["read_url"])).status_code, 401)
                    query = {"q": title, "scope": "imports"}
                    self.assertEqual((await client.get("/api/hermes/search", params=query)).status_code, 401)
                    result = await client.get("/api/hermes/search", headers=auth, params=query)
                    self.assertEqual([row["code"] for row in result.json()["matches"]], [trend["code"]])
                    public = await client.get(f"/api/hermes/v1/trends/{trend['code']}")
                    self.assertEqual(public.status_code, 404)
        finally:
            async with AsyncSessionLocal() as db:
                await db.execute(delete(TrendMemory).where(TrendMemory.title == title))
                await db.execute(delete(MetaInsight).where(MetaInsight.title == title))
                await db.commit()

    async def test_source_can_be_edited_and_the_new_connector_requires_its_own_observation(self):
        async with AsyncSessionLocal() as db:
            source = await self.source(db, "operator-source")
            source_id, block_id = source.id, source.block_id
            items = SourceBatch([{"document_id": "shared-id", "text": "Я перешёл на зелёный чай.",
                                  "published_at": self.now - timedelta(minutes=10)}])
            old_key = source_document(items[0])[0]
            db.add(SourceDocument(source_id=source_id, document_key=old_key))
            db.add(SourceScan(source_id=source_id, scanned_at=self.now - timedelta(minutes=5), feed_head=old_key))
            await db.commit()
        try:
            transport = httpx.ASGITransport(app=app)
            payload = {"block_id": block_id, "name": f"{self.prefix} renamed", "url_or_id": "https://new-site.example/feed",
                       "connector_type": "rss_feed", "connector_config": {}}
            with patch.dict(os.environ, {"SWARM_ADMIN_TOKEN": "qa-operator"}):
                async with httpx.AsyncClient(transport=transport, base_url="http://qa.test", auth=("admin", "qa-operator")) as client:
                    reply = await client.put(f"/api/resources/{source_id}", json=payload)
                    self.assertEqual(reply.status_code, 200, reply.text)
            async with AsyncSessionLocal() as db:
                edited = await db.get(Resource, source_id)
                self.assertEqual(edited.url_or_id, payload["url_or_id"])
                self.assertTrue(edited.original_name.endswith("-operator-source.example"))
                docs, diagnosis, head, covered = await self.scout.unprocessed_documents(
                    db, edited, items, utcnow(), count_as_scan=True,
                )
                self.assertEqual((diagnosis, covered), ("Ещё нет контрольной публикации", None))
                self.assertIn(head, docs)
                self.assertNotEqual(head, old_key)
        finally:
            async with AsyncSessionLocal() as db:
                await db.execute(delete(SourceScan).where(SourceScan.source_id == source_id))
                await db.execute(delete(Resource).where(Resource.id == source_id))
                await db.commit()

    async def test_pause_and_scout_count_are_restored_from_persistent_settings(self):
        async with AsyncSessionLocal() as db:
            config = await db.get(SwarmSettings, 1)
            original = (config.is_running, config.scout_count)
        try:
            with patch.dict(os.environ, {"SWARM_ADMIN_TOKEN": "qa-operator"}):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://qa.test",
                                             auth=("admin", "qa-operator")) as client:
                    self.assertEqual((await client.post("/api/swarm/scale", params={"scout_count": 7})).status_code, 200)
                    self.assertEqual((await client.post("/api/swarm/toggle", params={"run": "false"})).status_code, 200)
                with patch.object(swarm_controller, "scale_scouts", new_callable=AsyncMock) as scale, \
                        patch.object(swarm_controller, "start", new_callable=AsyncMock) as start:
                    async with lifespan(app):
                        scale.assert_awaited_once_with(7)
                        start.assert_not_awaited()
        finally:
            async with AsyncSessionLocal() as db:
                config = await db.get(SwarmSettings, 1)
                config.is_running, config.scout_count = original
                await db.commit()

    async def test_targeted_hiring_is_linked_without_becoming_a_consumer_mention(self):
        async with AsyncSessionLocal() as db:
            consumer = await self.source(db, "consumer")
            employer = await self.source(db, "employer", "b2b_patents")
            anchor = BaselineObservation(**self.occurrence(consumer, 9, "Я покупаю обеды на два дня."))
            db.add(anchor)
            await db.flush()
            anchor.cluster_id = anchor.id
            anchor.embedding_model = self.prefix
            anchor.embedding = [1.0] + [0.0] * 1023
            doc = {"document_id": "j-1", "text": "Завод нанимает технолога для линии: обеды на два дня.",
                   "url": f"{employer.url_or_id}vacancy", "published_at": self.now - timedelta(minutes=1)}
            data = self.occurrence(employer, 10, doc["text"], origin_kind="unverified")
            data.update(document_key=source_document(doc, source_document_namespace(employer))[0],
                        is_derived=False, evidence_url=doc["url"], origin_quote=None,
                        embedding_model=self.prefix, embedding=[0.0, 1.0] + [0.0] * 1022)
            employer_id, anchor_id = employer.id, anchor.id
            await db.commit()
            try:
                match = {"llm_online": True, "related": True, "kind": "hiring",
                         "demand_subject": "обеды на два дня", "context_subject": "обеды на два дня"}
                with patch.object(self.scout, "extract_batch", new=AsyncMock(return_value=[data])), \
                        patch.object(DynamicModelRouter, "ask_agent",
                                     new=AsyncMock(side_effect=[match, {"llm_online": True, "same_subject": True}])):
                    await self.scout.process_items(db, employer, "b2b_patents", SourceBatch([doc]),
                                                  count_as_scan=False, target_cluster=anchor_id)
                candidate = await db.scalar(select(BaselineObservation).where(BaselineObservation.source_id == employer_id))
                self.assertEqual(candidate.cluster_id, candidate.id)
                review = await db.get(ObservationContextReview, (anchor_id, candidate.id))
                self.assertEqual((review.kind, review.context_subject), ("hiring", "обеды на два дня"))
                self.assertIsNone(candidate.origin_quote)
                self.assertEqual((await db.get(BaselineObservation, anchor_id)).monitoring_status, None)
            finally:
                await db.execute(delete(Resource).where(Resource.id.in_([employer_id, consumer.id])))
                await db.execute(delete(BaselineObservation).where(BaselineObservation.id == anchor_id))
                await db.execute(delete(BaselineObservation).where(BaselineObservation.document_key == data["document_key"],
                                                                   BaselineObservation.embedding_model == self.prefix))
                await db.commit()

    async def test_short_independent_burst_uses_existing_background(self):
        async with AsyncSessionLocal() as db:
            resources = [await self.source(db, f"witness-{i}") for i in range(5)]
            for resource in resources:
                resource.is_active = True
            start = TrendMathEngine.observation_start(self.now)
            first = self.occurrence(resources[0], 91, "Я впервые купил готовые обеды на два дня.")
            first.update(observed_at=start, published_at=start, detected_at=start)
            anchor = BaselineObservation(**first)
            db.add(anchor)
            await db.flush()
            anchor.cluster_id = anchor.id
            for i in range(10):
                resource = resources[i % 5]
                item = BaselineObservation(**self.occurrence(
                    resource, i, f"Я купил готовые обеды на два дня, самостоятельно наблюдение {i}.",
                ))
                db.add(item)
                await db.flush()
                item.cluster_id = anchor.id
            for resource in resources:
                db.add_all(
                    SourceScan(source_id=resource.id, scanned_at=self.now - timedelta(hours=4 * i + 1),
                               coverage_version=SCAN_COVERAGE_VERSION - 1) for i in range(6)
                )
            await db.flush()
            await self.scout.update_memory(db, anchor.id, self.now)
            self.assertEqual(anchor.monitoring_status, "SIGNAL")
            self.assertIsNone(anchor.trend_id)
            for resource in resources:
                db.add_all(self.measured_windows(resource)[:2])
            await db.flush()
            await self.scout.update_memory(db, anchor.id, self.now)
            self.assertEqual(anchor.monitoring_status, "SIGNAL")
            self.assertEqual(await observation_days(db, self.now), 2)
            self.assertEqual(anchor.frequency_activity["pattern"], "insufficient_coverage")

            investment = await self.source(db, "construction", "b2b_patents")
            project = BaselineObservation(**self.occurrence(
                investment, 20, "The factory announced a new line for two-day prepared meals.",
            ))
            investor = await self.source(db, "other-project", "investments")
            other_project = BaselineObservation(**self.occurrence(
                investor, 21, "Фонд профинансировал производство сладких газированных напитков.",
            ))
            anchor.embedding_model = project.embedding_model = other_project.embedding_model = f"context-{self.prefix}"
            anchor.embedding = project.embedding = [1.0, 0.0] + [0.0] * 1022
            other_project.embedding = [0.0, 1.0] + [0.0] * 1022
            db.add_all((project, other_project))
            await db.flush()
            project.cluster_id, other_project.cluster_id = project.id, other_project.id
            await db.flush()
            reviewer = ReceiverMathBeeAgent(swarm_controller)
            reviewer.context_cursor = anchor.id - 1
            with patch.object(DynamicModelRouter, "ask_agent", new=AsyncMock(side_effect=[
                {"llm_online": True, "related": True, "kind": "construction", "demand_subject": "готовые обеды на два дня",
                 "context_subject": "two-day prepared meals"},
                {"llm_online": True, "same_subject": True},
                {"llm_online": True, "related": True, "kind": "investment", "demand_subject": "готовые обеды на два дня",
                 "context_subject": "сладких газированных напитков"},
                {"llm_online": True, "same_subject": False},
            ])):
                self.assertEqual(await reviewer.review_demand_context(db), 1)
                reviewer.context_cursor = anchor.id - 1
                self.assertEqual(await reviewer.review_demand_context(db), 0)
            relation = await db.get(ObservationContextReview, (anchor.id, project.id))
            self.assertEqual(relation.subject, "готовые обеды на два дня")
            self.assertEqual(relation.context_subject, "two-day prepared meals")
            rejected = await db.get(ObservationContextReview, (anchor.id, other_project.id))
            self.assertIsNone(rejected.subject)
            self.assertIsNone(anchor.trend_id)
            self.assertIsNone(project.trend_id)

            for resource in resources:
                db.add(self.measured_windows(resource)[-1])
            await db.flush()
            await self.scout.update_memory(db, anchor.id, self.now)
            assert anchor.monitoring_status == "TREND"
            signal = await db.scalar(select(SwarmBlackboard).where(SwarmBlackboard.cluster_id == anchor.id))
            self.assertTrue({"investments", "b2b_patents", "niche_media", "mainstream_media"} <= set(signal.target_block_types))
            self.assertEqual(await observation_days(db, self.now), 3)
            cards = await trend_feed(db, self.now, details=True, include_quotes=True)
            card = next(card for card in cards if card.sources[0].source.startswith(self.prefix))
            self.assertEqual(card.mentions_count, 10)
            self.assertEqual([day.mentions for day in card.growth_proof.days], [1, 0, 10])
            self.assertEqual(card.growth_proof.acceleration_2nd, 10)
            self.assertEqual(card.frequency.pattern, "fluctuating")
            self.assertTrue(all(source.origin_quote for source in card.sources))
            self.assertEqual([(entry.kind, entry.url, entry.quote) for entry in card.context],
                             [("construction", project.evidence_url, project.evidence_text)])

            async def current_db():
                yield db

            with patch.dict(app.dependency_overrides, {get_db: current_db}), \
                    patch("app.main.log_user_action", new_callable=AsyncMock):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://qa.test") as client:
                    digest_response = await client.get("/api/hermes/digest", params={"limit": 1})
                    self.assertEqual(digest_response.status_code, 200, digest_response.text)
                    digest_card, = digest_response.json()["trends"]
                    self.assertEqual(digest_card["code"], card.code)
                    self.assertEqual(digest_card["context"][0]["kind"], "construction")

            first_outlet = await self.source(db, "media-1")
            other_outlet = await self.source(db, "media-2")
            original_media = "Редакция опросила покупателей, которые перешли на готовые обеды на два дня."
            for index, (resource, text) in enumerate(((first_outlet, original_media), (other_outlet, original_media)), 10):
                data = self.occurrence(resource, index, text, origin_kind="reporting")
                db.add(BaselineObservation(**{**data, "is_mainstream": True}, cluster_id=anchor.id))
            await db.flush()
            await self.scout.update_memory(db, anchor.id, self.now)
            card = (await trend_feed(db, self.now, code=card.code))[0]
            self.assertEqual((card.status, card.mentions_count), ("early", 10))

            own_report = "Другая редакция отдельно проверила, сколько покупателей вместо одной порции берут обеды на два дня."
            data = self.occurrence(other_outlet, 12, own_report, origin_kind="reporting")
            db.add(BaselineObservation(**{**data, "is_mainstream": True}, cluster_id=anchor.id))
            await db.flush()
            await self.scout.update_memory(db, anchor.id, self.now)
            card = (await trend_feed(db, self.now, code=card.code))[0]
            self.assertEqual((card.status, card.mentions_count), ("media", 10))
            await db.rollback()

    async def test_uncredited_press_rewrites_cannot_open_a_trend(self):
        quotes = (
            "Покупатели всё чаще заказывают в магазинах готовые обеды на два дня.",
            "В сети растёт спрос на наборы готовой еды, рассчитанные на двое суток.",
            "Клиенты магазина предпочитают сдвоенные наборы готовых обедов.",
            "Магазины отмечают увеличение продаж готовых комплектов еды на два дня.",
            "Готовые обеды сразу на два дня набирают популярность среди покупателей сети.",
        )
        async with AsyncSessionLocal() as db:
            anchor = None
            for i, quote in enumerate(quotes):
                resource = await self.source(db, f"reprint-{i}")
                item = BaselineObservation(**self.occurrence(resource, i, quote, origin_kind=None))
                db.add(item)
                await db.flush()
                if anchor is None:
                    anchor = item
                item.cluster_id = anchor.id
                db.add_all(self.measured_windows(resource))
            await db.flush()
            await self.scout.update_memory(db, anchor.id, self.now)
            self.assertIsNone(anchor.trend_id)
            self.assertEqual(anchor.monitoring_status, "WATCHING")
            await db.rollback()

    async def test_non_published_phenomena_keep_independent_clocks_and_remain_readable(self):
        day = timedelta(days=1)
        start = self.now - 4 * day
        async with AsyncSessionLocal() as db:
            source = await self.source(db, "independent-time")
            anchors = []
            for index, (seen, subject) in enumerate(((start, "обеды на два дня"), (start + day, "газировка с клетчаткой"))):
                anchor = None
                for offset in range(3):
                    stamp = seen + offset * day
                    data = self.occurrence(source, 10 * index + offset, f"Я купил {subject}, покупка {offset}.")
                    data.update(detected_at=stamp, published_at=stamp, observed_at=stamp)
                    item = BaselineObservation(**data)
                    db.add(item)
                    await db.flush()
                    if anchor is None:
                        anchor = item
                    item.cluster_id = anchor.id
                anchors.append(anchor)
            db.add_all(SourceScan(source_id=source.id, scanned_at=start + (i + 1) * day, comparable=True,
                                  covered_from=start + i * day) for i in range(4))
            await db.flush()
            for anchor in anchors:
                await self.scout.update_memory(db, anchor.id, start + 3 * day)
            self.assertEqual([anchor.frequency_activity["pattern"] for anchor in anchors], ["flat", "collecting"])
            self.assertEqual([anchor.next_evaluation_at for anchor in anchors], [self.now, self.now])
            for anchor in anchors:
                await self.scout.update_memory(db, anchor.id, self.now)
            self.assertEqual([anchor.frequency_activity["pattern"] for anchor in anchors], ["falling", "flat"])
            self.assertTrue(all(anchor.trend_id is None for anchor in anchors))

            async def current_db():
                yield db

            with patch.dict(app.dependency_overrides, {get_db: current_db}), patch.dict(os.environ, {"SWARM_HERMES_TOKEN": "qa-hermes"}):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://qa.test") as client:
                    self.assertEqual((await client.get("/api/hermes/v1/phenomena")).status_code, 401)
                    response = await client.get("/api/hermes/v1/phenomena", headers={"Authorization": "Bearer qa-hermes"})
                    rows = {item["id"]: item["frequency"] for item in response.json()}
                    self.assertEqual([rows[anchor.id]["pattern"] for anchor in anchors], ["falling", "flat"])
                    self.assertEqual([[day["mentions"] for day in rows[anchor.id]["days"]] for anchor in anchors],
                                     [[1, 1, 0], [1, 1, 1]])
            await db.rollback()

    async def test_unfinished_scan_retains_only_processed_documents_for_retry(self):
        texts = (
            "Я купил готовые обеды на два дня.",
            "Я перешёл на газировку с пребиотической клетчаткой.",
            "Я заменил обычную упаковку возвратной тарой.",
        )
        observed_batches = []

        async def extract(_db, _role, content, **kwargs):
            publications = json.loads(content.split("\nПубликации: ", 1)[1])
            observed_batches.append([item["segments"][0]["text"] for item in publications])
            if len(observed_batches) == 2:
                return {"llm_online": False, "error": "ReadTimeout"}
            return {"llm_online": True, "results": {
                str(item["id"]): {"classes": [2]}
                for item in publications
            }}

        async def embed(_db, excerpts):
            vectors = []
            for excerpt in excerpts:
                vec = [0.0] * 1024
                vec[texts.index(excerpt)] = 1.0
                vectors.append(vec)
            return f"partial-{self.prefix}", vectors

        async with AsyncSessionLocal() as db:
            source = await self.source(db, "partial")
            source_id = source.id
            await db.commit()
            items = [
                {"document_id": str(i), "text": text, "published_at": self.now - timedelta(minutes=i + 1)}
                for i, text in enumerate(texts)
            ]
            with patch("app.swarm_worker.EXTRACTION_BATCH_SIZE", 2), \
                    patch.object(DynamicModelRouter, "ask_agent", side_effect=extract), \
                    patch.object(DynamicModelRouter, "get_semantic_embeddings", side_effect=embed):
                result = await self.scout.process_items(db, source, "consumer", items, count_as_scan=True)
                self.assertIsInstance(result, ModelUnavailable)
                saved = (await db.scalars(select(SourceDocument).where(SourceDocument.source_id == source_id))).all()
                self.assertEqual(len(saved), 2)
                result = await self.scout.process_items(db, source, "consumer", items, count_as_scan=True)
                self.assertIsNone(result)

            self.assertEqual(observed_batches, [list(texts[:2]), [texts[2]], [texts[2]]])
            checks = (await db.scalars(select(SourceScan).where(SourceScan.source_id == source_id).order_by(SourceScan.id))).all()
            self.assertEqual([(check.succeeded, check.comparable) for check in checks], [(False, False), (True, False)])
            self.assertIn("ReadTimeout", checks[0].diagnosis)
            records = (await db.scalars(select(BaselineObservation).where(BaselineObservation.source_id == source_id))).all()
            self.assertEqual({record.evidence_text for record in records}, set(texts))

    async def test_feed_overlap_reuses_last_usable_head_after_a_failed_request(self):
        async with AsyncSessionLocal() as db:
            source = await self.source(db, "recovery")
            source_id = source.id
            db.add_all([
                SourceScan(source_id=source_id, scanned_at=self.now - timedelta(hours=2),
                           feed_head=digest("previous-head"), comparable=False),
                SourceScan(source_id=source_id, scanned_at=self.now - timedelta(hours=1),
                           comparable=False, succeeded=False),
            ])
            await db.commit()
            response = [
                {"document_id": "previous-head" if n == 10 else f"new-{n}",
                 "text": "Материал для проверки последовательности.", "published_at": self.now - timedelta(minutes=n+1)}
                for n in range(12)
            ]
            items = SourceBatch(response[:8], continuation=response[8:])
            with patch.object(self.scout, "extract_batch", new=AsyncMock(return_value=[])):
                self.assertIsNone(await self.scout.process_items(db, source, "consumer", items, count_as_scan=True))
            latest = await db.scalar(select(SourceScan).where(SourceScan.source_id == source_id).order_by(SourceScan.id.desc()).limit(1))
            self.assertTrue(latest.succeeded and latest.comparable)
            self.assertEqual(latest.feed_head, digest("new-0"))
            stored = (await db.scalars(select(SourceDocument.document_key).where(SourceDocument.source_id == source_id))).all()
            self.assertEqual(set(stored), {digest(item["document_id"]) for item in response[:11]})

    async def test_media_timeout_preserves_text_and_retries_only_the_media(self):
        async with AsyncSessionLocal() as db:
            source = await self.source(db, "media-retry")
            source_id = source.id
            url = source.url_or_id + "post"
            item = {"document_id": "with-image", "url": url, "text": "Я покупаю обеды на два дня.",
                    "published_at": self.now - timedelta(minutes=5),
                    "media": [{"url": source.url_or_id + "photo.jpg", "kind": "image"}]}
            key = digest("with-media:with-image")
            text = self.occurrence(source, 1, item["text"])
            text.update(document_key=key, evidence_url=url)
            await db.commit()
            with patch("app.swarm_worker.media_bytes", new=AsyncMock(return_value=b"image")), \
                    patch("app.swarm_worker.decode_visual", new=AsyncMock(return_value=b"decoded")), \
                    patch.object(self.scout, "extract_text_batch", new=AsyncMock(return_value=[text])) as extract_text, \
                    patch.object(DynamicModelRouter, "ask_agent", side_effect=[
                        {"llm_online": False, "error": "ReadTimeout"},
                        {"llm_online": True, "description": "A blue glass bottle is sitting on a shelf."},
                    ]) as vision, \
                    patch.object(DynamicModelRouter, "get_semantic_embeddings", side_effect=[
                        (self.prefix, [[1.0, 0.0] + [0.0] * 1022]),
                        (self.prefix, [[0.0, 1.0] + [0.0] * 1022]),
                    ]):
                self.assertIsNone(await self.scout.process_items(db, source, "consumer", [item], count_as_scan=True,
                                                                  received_at=self.now))
                first = await db.get(SourceDocument, (source_id, key), populate_existing=True)
                self.assertFalse(first.visual_complete)
                self.assertIn("ReadTimeout", first.visual_error)
                check = await db.scalar(select(SourceScan).where(SourceScan.source_id == source_id))
                self.assertFalse(check.comparable)
                self.assertIn("ReadTimeout", check.diagnosis)
                self.assertIsNone(await self.scout.process_items(db, source, "consumer", [item], count_as_scan=True,
                                                                  received_at=self.now + timedelta(minutes=40)))
                updated = await db.get(SourceDocument, (source_id, key), populate_existing=True)
                self.assertTrue(updated.visual_complete)
                self.assertEqual(extract_text.await_count, 1)
                self.assertEqual(vision.await_count, 2)
            records = (await db.scalars(select(BaselineObservation).where(BaselineObservation.source_id == source_id))).all()
            self.assertEqual({row.media_kind for row in records}, {None, "image"})

    async def test_identical_captures_are_settled_in_order_after_their_first_complete_analysis(self):
        async with AsyncSessionLocal() as db:
            source = await self.source(db, "identical-captures")
            source.is_active = True
            signature = source_signature(source, "consumer")
            dates = [self.now - timedelta(minutes=n) for n in (10, 5, 0)]
            scans = [SourceScan(source_id=source.id, scanned_at=stamp, succeeded=False) for stamp in dates]
            db.add_all(scans)
            await db.flush()
            payload = captured_payload([{"document_id": "live", "text": "Покупатель рассказал о новой упаковке.",
                                         "published_at": dates[0] - timedelta(minutes=5)}])
            for index, scan in enumerate(scans):
                db.add(PendingSourceScan(source_id=source.id, scan_id=scan.id, ready_at=scan.scanned_at,
                                         source_signature=signature, payload=payload if index < 2 else {**payload, "items": []}))
            await db.flush()
            self.assertTrue(await self.scout.finish_pending_scan(db, scans[0].id, "one-head", True,
                                                                  "Ещё нет контрольной публикации", None))
            await db.flush()
            self.assertFalse(scans[0].comparable)
            self.assertTrue(scans[1].succeeded and scans[1].comparable)
            self.assertEqual((scans[1].covered_from, scans[1].feed_head), (dates[0], "one-head"))
            self.assertIsNone(await db.get(PendingSourceScan, scans[1].id))
            self.assertIsNotNone(await db.get(PendingSourceScan, scans[2].id))
            await db.rollback()

    async def test_repeated_truncated_text_is_processed_without_inventing_coverage(self):
        async with AsyncSessionLocal() as db:
            source = await self.source(db, "truncated-print")
            source.is_active = True
            dates = [self.now - timedelta(minutes=5), self.now]
            scans = [SourceScan(source_id=source.id, scanned_at=stamp, succeeded=False) for stamp in dates]
            db.add_all(scans)
            await db.flush()
            payload = captured_payload(SourceBatch([{
                "document_id": "article-42", "text": "Розничная сеть опубликовала цены.",
                "published_at": dates[0] - timedelta(minutes=5),
            }], complete=False, incomplete_reason="Ответ источника достиг лимита чтения"))
            for scan in scans:
                db.add(PendingSourceScan(source_id=source.id, scan_id=scan.id, ready_at=scan.scanned_at,
                                         source_signature=source_signature(source, "consumer"), payload=payload))
            await db.flush()
            await self.scout.finish_pending_scan(db, scans[0].id, None, True, payload["incomplete_reason"], None)
            await db.flush()
            self.assertTrue(scans[1].succeeded)
            self.assertFalse(scans[1].comparable)
            self.assertIsNone(scans[1].covered_from)
            self.assertEqual(scans[1].diagnosis, payload["incomplete_reason"])
            self.assertIsNone(await db.get(PendingSourceScan, scans[1].id))
            await db.rollback()

    async def test_identical_feeds_cannot_fill_several_days_without_a_scan(self):
        async with AsyncSessionLocal() as db:
            source = await self.source(db, "five-day-gap")
            source.is_active = True
            dates = [self.now - timedelta(days=5), self.now - timedelta(minutes=5), self.now]
            head = digest("archived-head")
            scans = [SourceScan(source_id=source.id, scanned_at=stamp, succeeded=False) for stamp in dates]
            scans[0].succeeded, scans[0].feed_head = True, head
            db.add_all(scans)
            await db.flush()
            items = SourceBatch([{"document_id": "archived-head", "text": "Я перешёл на листовой чай.",
                                  "published_at": dates[0] - timedelta(minutes=4)}])
            _, diagnosis, last_head, start = await self.scout.unprocessed_documents(
                db, source, items, dates[1], count_as_scan=True,
            )
            self.assertEqual((diagnosis, last_head, start), (COVERAGE_GAP, head, None))
            for scan in scans:
                db.add(PendingSourceScan(source_id=source.id, scan_id=scan.id, ready_at=scan.scanned_at,
                                         source_signature=source_signature(source, "consumer"), payload=captured_payload(items)))
            await db.flush()
            await self.scout.finish_pending_scan(db, scans[0].id, head, True, "Ещё нет контрольной публикации", None)
            await db.flush()
            self.assertFalse(scans[1].comparable)
            self.assertEqual(scans[1].diagnosis, COVERAGE_GAP)
            self.assertIsNone(scans[1].covered_from)
            self.assertTrue(scans[2].comparable)
            self.assertEqual(scans[2].covered_from, dates[1])
            self.assertEqual(joined_coverage([(source.id, dates[0], dates[1]), (source.id, dates[1], dates[2])]),
                             {source.id: [(dates[1], dates[2])]})
            await db.rollback()

    async def test_collection_continues_while_analysis_is_busy_and_the_capture_survives_cancellation(self):
        async with AsyncSessionLocal() as db:
            sources = [await self.source(db, f"queued-{n}") for n in range(3)]
            source_ids = [source.id for source in sources]
            for source in sources:
                source.is_active = True
                source.temperature = 101
            db.add(SourceDocument(source_id=source_ids[2], document_key=digest("same-document")))
            db.add(SourceScan(source_id=source_ids[2], scanned_at=self.now - timedelta(hours=1),
                              feed_head=digest("same-document"), comparable=False))
            await db.commit()

        async def cleanup():
            async with AsyncSessionLocal() as db:
                await db.execute(delete(SourceScan).where(SourceScan.source_id.in_(source_ids)))
                await db.execute(delete(Resource).where(Resource.id.in_(source_ids)))
                await db.commit()

        self.addAsyncCleanup(cleanup)
        waiting = asyncio.Event()
        capture = SourceBatch([{"document_id": "same-document", "text": "Материал с точным временем публикации.",
                                "published_at": self.now - timedelta(minutes=5)}])

        async def run_analysis():
            async with AsyncSessionLocal() as lease, AsyncSessionLocal() as db:
                source_id = await self.scout.claim_pending_source(lease)
                return source_id is not None and await self.scout.analyze_pending_scan(db, source_id)

        async def blocked_extraction(db, resource, *args):
            if resource.id != source_ids[0]:
                return []
            waiting.set()
            await asyncio.Future()

        with patch.object(ResourceConnectorEngine, "fetch", new=AsyncMock(return_value=capture)):
            async with AsyncSessionLocal() as db:
                await self.scout.scout_flowers(db)
                job = await db.scalar(select(PendingSourceScan).where(PendingSourceScan.source_id == source_ids[0]))
                first_scan_id = job.scan_id
                scan = await db.get(SourceScan, first_scan_id)
                first_stamp = scan.scanned_at
                self.assertEqual(scan.diagnosis, PENDING_SCAN_DIAGNOSIS)
                self.assertFalse(scan.comparable or scan.succeeded)
                scan.coverage_version = SCAN_COVERAGE_VERSION - 1
                await db.commit()

            with patch.object(self.scout, "extract_batch", side_effect=blocked_extraction):
                analysis = asyncio.create_task(run_analysis())
                try:
                    await asyncio.wait_for(waiting.wait(), timeout=3)
                    async with AsyncSessionLocal() as db:
                        await asyncio.wait_for(self.scout.scout_flowers(db), timeout=3)
                        self.assertIsNotNone(await db.scalar(select(PendingSourceScan).where(PendingSourceScan.source_id == source_ids[1])))
                        self.assertIsNone((await db.get(Resource, source_ids[0])).locked_by_agent)
                        await asyncio.wait_for(self.scout.scout_flowers(db), timeout=3)
                        self.assertIsNone(await db.scalar(select(PendingSourceScan).where(PendingSourceScan.source_id == source_ids[2])))
                        unchanged = await db.scalar(select(SourceScan).where(SourceScan.source_id == source_ids[2])
                                                    .order_by(SourceScan.scanned_at.desc()).limit(1))
                        self.assertTrue(unchanged.succeeded and unchanged.comparable)
                        first = await db.get(Resource, source_ids[0])
                        first.cooldown_until = first.last_crawled_at = None
                        await db.commit()
                        await asyncio.wait_for(self.scout.scout_flowers(db), timeout=3)
                        later = (await db.scalars(select(PendingSourceScan).where(PendingSourceScan.source_id == source_ids[0]))).all()
                        self.assertEqual(len(later), 2)
                    self.assertTrue(await asyncio.wait_for(run_analysis(), timeout=3))
                    self.assertFalse(await asyncio.wait_for(run_analysis(), timeout=3))
                finally:
                    analysis.cancel()
                    await asyncio.gather(analysis, return_exceptions=True)

        with patch.object(self.scout, "extract_batch", new=AsyncMock(return_value=[])) as extract:
            self.assertTrue(await run_analysis())
            self.assertEqual(extract.await_args.args[3][0][1]["document_id"], "same-document")
        async with AsyncSessionLocal() as db:
            self.assertIsNone(await db.get(PendingSourceScan, first_scan_id))
            scan = await db.get(SourceScan, first_scan_id)
            self.assertEqual(scan.scanned_at, first_stamp)
            self.assertTrue(scan.succeeded)
            self.assertFalse(scan.comparable)
            self.assertEqual(scan.coverage_version, SCAN_COVERAGE_VERSION - 1)
            self.assertIsNone(await db.scalar(select(PendingSourceScan).where(PendingSourceScan.source_id == source_ids[1])))

    async def test_scan_retries_an_incomplete_model_response_in_smaller_groups(self):
        async with AsyncSessionLocal() as db:
            source = await self.source(db, "split")
            source_id = source.id
            await db.commit()
            items = [
                {"document_id": str(n), "text": "Материал для проверки обработки пакета.",
                 "published_at": self.now - timedelta(minutes=n+1)}
                for n in range(4)
            ]
            batches = []

            async def extract(_db, _resource, _block, batch, _now):
                identifiers = [document["document_id"] for _, document in batch]
                batches.append(identifiers)
                if len(batch) == 4:
                    raise ExtractionBatchError("Неполный ответ модели")
                return []

            with patch.object(self.scout, "extract_batch", side_effect=extract):
                self.assertIsNone(await self.scout.process_items(db, source, "consumer", items, count_as_scan=True))
            self.assertEqual(batches, [["0", "1", "2", "3"], ["0", "1"], ["2", "3"]])
            scans = (await db.scalars(select(SourceScan).where(SourceScan.source_id == source_id))).all()
            self.assertEqual([(scan.succeeded, scan.comparable) for scan in scans], [(True, False)])
            documents = (await db.scalars(select(SourceDocument).where(SourceDocument.source_id == source_id))).all()
            self.assertEqual({document.document_key for document in documents}, {digest(str(n)) for n in range(4)})

    async def test_existing_phenomena_are_compared_in_one_request(self):
        first = {"focus": "Я перешёл на газировку без сахара.", "quote": self.prefix}
        second = {"focus": "Я заменил обычную газировку напитками с клетчаткой.", "quote": self.prefix}
        watched = {"focus": "Я покупаю вместо газировки напитки с клетчаткой.", "quote": self.prefix}
        async with AsyncSessionLocal() as db:
            with patch.object(DynamicModelRouter, "ask_agent", new=AsyncMock(return_value={
                "llm_online": True, "results": {"1": True, "0": False},
            })) as ask:
                await self.scout.compare_evidence_candidates(db, [first, second], watched)
                await self.scout.compare_evidence_candidates(db, [first, second], watched)
            self.assertEqual(ask.await_count, 1)
            payload = json.loads(ask.await_args.args[2])
            self.assertEqual(len(payload["texts"]), 3)
            self.assertEqual(payload["pairs"], {"0": [0, 1], "1": [2, 1]})
            different = await db.get(PhenomenonReview, evidence_pair_key(first, watched))
            matched = await db.get(PhenomenonReview, evidence_pair_key(second, watched))
            self.assertIs(different.same_phenomenon, False)
            self.assertIs(matched.same_phenomenon, True)
            await db.execute(delete(PhenomenonReview).where(PhenomenonReview.evidence_pair_key.in_(
                [evidence_pair_key(first, watched), evidence_pair_key(second, watched)],
            )))
            await db.commit()
        async with AsyncSessionLocal() as db:
            with patch.object(DynamicModelRouter, "ask_agent", new=AsyncMock(return_value={
                "llm_online": False, "error": "ReadTimeout",
            })) as ask:
                with self.assertRaises(ModelUnavailable):
                    await self.scout.compare_evidence_candidates(db, [first, second], watched)
            self.assertEqual(ask.await_count, 1)
            self.assertIsNone(await db.get(PhenomenonReview, evidence_pair_key(first, watched)))
            await db.rollback()

    async def test_waiting_for_model_does_not_lock_unrelated_source_write(self):
        vector = [1.0] + [0.0] * 1023
        identity = f"model-{self.prefix}"
        async with AsyncSessionLocal() as db:
            original, pending, parallel = [await self.source(db, name) for name in ("origin", "pending", "parallel")]
            first = BaselineObservation(**self.occurrence(original, 1, f"Я купил готовый обед на два дня, наблюдение {self.prefix}."),
                                        embedding=vector, embedding_model=identity)
            db.add(first)
            await db.flush()
            first.cluster_id = first.id
            pending_id, parallel_id = pending.id, parallel.id
            data = self.occurrence(pending, 2, f"Я заказал набор готовых обедов сразу на два дня, наблюдение {self.prefix}.")
            data.update(embedding=vector, embedding_model=identity)
            await db.commit()

        started, release = asyncio.Event(), asyncio.Event()

        async def review(*args, **kwargs):
            self.assertFalse(swarm_controller.merge_lock.locked())
            started.set()
            await release.wait()
            return {"llm_online": True, "same_phenomenon": True}

        async def store(source_id, prepared):
            async with AsyncSessionLocal() as db:
                await self.scout.store_observations(db, source_id, self.now, {}, prepared, True, None)

        with patch.object(DynamicModelRouter, "ask_agent", side_effect=review):
            task = asyncio.create_task(store(pending_id, [data]))
            try:
                await asyncio.wait_for(started.wait(), timeout=20)
                await asyncio.wait_for(store(parallel_id, []), timeout=20)
            finally:
                release.set()
                await asyncio.wait_for(task, timeout=20)

        async with AsyncSessionLocal() as db:
            observed = await db.scalar(select(BaselineObservation).where(BaselineObservation.source_id == pending_id))
            self.assertEqual(observed.cluster_id, first.id)
            scans = (await db.scalars(select(SourceScan).where(SourceScan.source_id.in_([pending_id, parallel_id])))).all()
            self.assertEqual(len(scans), 2)
