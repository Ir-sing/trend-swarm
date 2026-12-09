import asyncio
import json
import unittest
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
from bs4 import BeautifulSoup
from pydantic import ValidationError

from app.llm_router import DynamicModelRouter, ModelUnavailable
from app.main import HermesInsightImport, HermesTrendImport
from app.acceptance import labelled_quality, metric, refresh_reliability, report
from app.connectors import ConnectorFailure, ResourceConnectorEngine, SourceBatch, connector_error, post_text
from app.math_engine import TrendMathEngine, source_host
from app.market import fetch_wb_orders
from app.media import decode_speech, decode_visual, feed_media, media_ref, telegram_media
from app.swarm_worker import (
    ReceiverMathBeeAgent, ScoutAndForagerBee, different_drink_specifications, extraction_batches, grounded_origin, grounded_title, independent_observations, is_scannable_excerpt,
    publication_title, scan_continuity, shared_context_subject, source_excerpt,
    unique_platforms, validated_extractions,
)


class HermesImportTests(unittest.TestCase):
    def test_optional_insight_fields_are_not_filled_in(self):
        omitted = HermesInsightImport.model_validate({"heading": "Тема", "summary": "Факт"})
        self.assertIsNone(omitted.confidence_score)
        self.assertIsNone(omitted.investment_or_product_thesis)
        explicit = HermesInsightImport.model_validate({"title": "Тема", "summary": "Факт", "score": 0})
        self.assertEqual(explicit.confidence_score, 0)

    def test_missing_descriptions_are_rejected(self):
        for schema in (HermesInsightImport, HermesTrendImport):
            with self.subTest(schema=schema.__name__), self.assertRaises(ValidationError):
                schema.model_validate({"title": "Тема"})


class PhenomenonEvidenceTests(unittest.TestCase):
    def test_title_uses_the_observation_instead_of_context(self):
        fact = "Покупатели стали заменять обычную газировку напитками с клетчаткой."
        self.assertEqual(publication_title("На фото витрина", f"На фото витрина магазина. {fact}", fact), fact)

    def test_title_stops_even_when_the_selected_quote_spans_sentences(self):
        fact = "Покупатели стали заменять обычную газировку напитками с клетчаткой."
        quote = fact + " Продавцы рассказали о поставках и назвали условия сотрудничества."
        self.assertEqual(publication_title("", quote, quote), fact)

    def test_tracking_links_do_not_add_mentions_but_discussion_replies_do(self):
        observations = [
            SimpleNamespace(source_id=1, source_host="forum.example", content_key=str(i),
                            evidence_text=f"Я купил разные напитки в магазине {i}.", evidence_url=url)
            for i, url in enumerate((
                "https://forum.example/item?utm_source=feed#comment-1",
                "http://forum.example/item?fbclid=1#comment-1",
                "https://forum.example/item#comment-2",
            ))
        ]
        for i, observation in enumerate(observations):
            observation.author_id = f"author-{i}"
            observation.evidence_focus = observation.origin_quote = observation.evidence_text
            observation.origin_kind = "firsthand"
        self.assertEqual(independent_observations(observations, {}), [(observations[0], "forum.example"),
                                                                    (observations[2], "forum.example")])

    def test_press_release_and_structured_crosspost_do_not_become_independent(self):
        observations = [
            SimpleNamespace(source_id=1, source_host="a.example", content_key="a",
                            evidence_text="По пресс-релизу сети спрос на обеды вырос."),
            SimpleNamespace(source_id=2, source_host="b.example", content_key="b", is_derived=True,
                            evidence_text="Я купил готовые обеды на два дня."),
            SimpleNamespace(source_id=3, source_host="c.example", content_key="c",
                            evidence_text="Я купил готовые обеды на два дня в местном магазине."),
        ]
        for observation in observations:
            observation.evidence_focus = observation.origin_quote = observation.evidence_text
            observation.origin_kind, observation.author_id = "firsthand", "poster"
        self.assertEqual(independent_observations(observations, {}), [(observations[2], "c.example")])

    def test_excerpt_resolves_reference_to_the_previous_sentence(self):
        fact = "Газировка с пребиотической клетчаткой вытесняет обычную газировку."
        focus = "Покупатели объяснили нашему изданию, почему меняют привычный напиток."
        self.assertEqual(source_excerpt(f"{fact} {focus}", focus), (focus, f"{fact} {focus}"))
        self.assertEqual(grounded_title("Пробиотическая газировка", f"{fact} {focus}"), fact)
        self.assertIsNone(source_excerpt(fact, "Домысел модели"))

    def test_incomplete_batch_cannot_create_a_zero_observation(self):
        with self.assertRaises(ModelUnavailable):
            validated_extractions(
                {"llm_online": True, "results": {"0": {"classes": []}}}, [[], []], "scout"
            )

    def test_model_connection_error_explains_the_failed_scan(self):
        with self.assertRaisesRegex(ModelUnavailable, "модель недоступна.*HTTP 403"):
            validated_extractions({"llm_online": False, "error": "HTTP 403"}, [], "scout")

    def test_copy_and_subdomain_do_not_count_as_independent_sources(self):
        focus = "Я купил напитки с пребиотической клетчаткой."
        first = SimpleNamespace(source_id=1, source_host=None, content_key="article-1",
                                evidence_text=focus, evidence_focus=focus)
        copy = SimpleNamespace(source_id=2, source_host=None, content_key="article-2",
                               evidence_text=f"Новости рынка. {focus}", evidence_focus=focus)
        for observation in (first, copy):
            observation.origin_quote = focus
            observation.origin_kind, observation.author_id = "firsthand", "poster"
        platforms = {1: source_host("https://rss.rbc.ru/feed"), 2: source_host("https://another.example.org/")}
        self.assertEqual(unique_platforms([first, copy], platforms), 1)
        self.assertEqual(platforms[1], source_host("https://www.rbc.ru/news"))

    def test_origin_quote_cannot_borrow_first_person_from_unrelated_context(self):
        direct = "Я купил кофе."
        claim = "На другом рынке вырос спрос на двухдневные наборы."
        self.assertIsNone(grounded_origin(f"{direct} {claim}", claim, None))
        self.assertEqual(grounded_origin(direct, direct, "firsthand"), direct)
        comment = "Уже неделю беру готовые обеды на два дня."
        self.assertEqual(grounded_origin(comment, comment, "firsthand"), comment)

    def test_explicit_self_report_does_not_require_a_purchase_verb(self):
        report = "I restored my backup after manual downloads stopped working."
        self.assertEqual(grounded_origin(report, report, "firsthand"), report)
        quote = f'Someone wrote: "{report}"'
        self.assertIsNone(grounded_origin(quote, report, "firsthand"))
        hypothetical = "If I restored the backup, I would still be unable to transfer the funds."
        self.assertIsNone(grounded_origin(hypothetical, hypothetical, "firsthand"))
        summary = "По данным издания вырос спрос на газировку с клетчаткой."
        self.assertIsNone(grounded_origin(summary, summary, "reporting"))
        behavior = "I can sleep on caffeine, and do if I am afraid a migraine is coming on."
        self.assertEqual(grounded_origin(behavior, behavior, "firsthand"), behavior)
        for primary, kind in (
            ("Tomo refrescos con fibra desde hace dos semanas.", "firsthand"),
            ("Газета опросила покупателей и обнаружила рост спроса на напитки с клетчаткой.", "reporting"),
        ):
            self.assertEqual(grounded_origin(primary, primary, kind), primary)

    def test_navigation_phrases_do_not_discard_real_project_facts(self):
        self.assertFalse(is_scannable_excerpt("Вопросы и ответы для вакансии «Повар» 1."))
        self.assertFalse(is_scannable_excerpt("# Fermentation # Microbiology # FoodScience"))
        self.assertFalse(is_scannable_excerpt("https:// example.com/report # Company # Retail"))
        self.assertTrue(is_scannable_excerpt("Завод ищет технологов для новой линии напитков с инулином."))
        self.assertTrue(is_scannable_excerpt("В новую линию напитков с инулином инвестируют 200 млн рублей."))

    def test_context_needs_a_specific_product_in_both_publications(self):
        demand = "Я заказываю напиток с пребиотической клетчаткой."
        context = "Компания начала строительство линии для напитков с пребиотической клетчаткой."
        self.assertEqual(shared_context_subject(context, demand, context), "с пребиотической клетчаткой")
        different = "Я заказываю газировку без сахара."
        self.assertTrue(different_drink_specifications(different, context))
        self.assertIsNone(shared_context_subject(context, different, context))
        self.assertIsNone(shared_context_subject("Три месяца", "Уже три месяца покупаю сыр.", "Три месяца строят завод."))


class TrendCaptionTests(unittest.IsolatedAsyncioTestCase):
    async def test_complete_russian_title_needs_no_model(self):
        fact = "Покупатели стали заменять обычную газировку напитками с клетчаткой."
        observation = SimpleNamespace(phenomenon_title="Витрина", evidence_text=f"На фото витрина. {fact}",
                                      evidence_focus=fact, origin_kind="reporting")
        trend = SimpleNamespace(reader_title=None)
        with patch("app.swarm_worker.DynamicModelRouter.ask_agent", new_callable=AsyncMock) as ask:
            self.assertTrue(await ReceiverMathBeeAgent(None).enrich_caption(None, trend, observation))
            ask.assert_not_awaited()
        self.assertEqual(trend.reader_title, fact)

    async def test_shorter_caption_must_still_preserve_the_distinctive_details(self):
        fact = "Мы перешли на готовые обеды на два дня."
        router = "app.swarm_worker.DynamicModelRouter"
        with patch(router + ".get_semantic_embedding", new_callable=AsyncMock) as embed, \
                patch(router + ".ask_agent", new_callable=AsyncMock) as ask:
            embed.return_value = ("test", [1.0, 0.0])
            ask.return_value = {"llm_online": True, "supported": False}
            result = await ReceiverMathBeeAgent.caption_is_grounded(None, fact, fact, "готовые обеды")
            self.assertFalse(result)
            ask.assert_awaited_once()


class LocalModelTests(unittest.IsolatedAsyncioTestCase):
    def test_short_posts_share_a_request_without_truncating_longer_posts(self):
        documents = {str(i): {"text": "а" * length} for i, length in enumerate([20, 20, 20, 500, 500, 500, 500])}
        batches = list(extraction_batches(documents))
        self.assertEqual([[key for key, _ in batch] for batch in batches], [["0", "1", "2", "3", "4", "5"], ["6"]])
        self.assertEqual([item for batch in batches for item in batch], list(documents.items()))

    async def test_embeddings_are_batched_and_ollama_requests_do_not_overlap(self):
        requests = []
        in_flight = peak = 0

        async def handler(request):
            nonlocal in_flight, peak
            texts = json.loads(request.content)["input"]
            requests.append(texts)
            in_flight += 1
            peak = max(peak, in_flight)
            await asyncio.sleep(0.01)
            in_flight -= 1
            return httpx.Response(200, json={"embeddings": [[1.0] + [0.0] * 1023 for _ in texts]})

        transport = httpx.MockTransport(handler)
        client_factory = httpx.AsyncClient
        cfg = SimpleNamespace(provider="ollama", model_name="bge-m3", timeout_seconds=5)
        db = SimpleNamespace(get=AsyncMock(return_value=cfg))
        with patch.object(DynamicModelRouter, "_resolve_connection", new_callable=AsyncMock) as connection, \
                patch("app.llm_router.httpx.AsyncClient", side_effect=lambda **kw: client_factory(transport=transport, **kw)):
            connection.return_value = ("http://model.test:11434", None)
            (_, first), (_, second) = await asyncio.gather(
                DynamicModelRouter.get_semantic_embeddings(db, ["Первое наблюдение", "Второе наблюдение"]),
                DynamicModelRouter.get_semantic_embedding(db, "Третье наблюдение"),
            )
            _, reused = await DynamicModelRouter.get_semantic_embeddings(
                db, ["Первое наблюдение", "Первое наблюдение", "Третье наблюдение"],
            )
        self.assertEqual(requests, [["Первое наблюдение", "Второе наблюдение"], ["Третье наблюдение"]])
        self.assertEqual(peak, 1)
        self.assertEqual((len(first), len(second)), (2, 1024))
        self.assertEqual(reused, [first[0], first[0], second])
        self.assertIsNot(reused[0], reused[1])

    async def test_source_fragment_number_selects_original_text_and_rejects_bad_indices(self):
        body = "Здесь есть магазин. Уже неделю беру готовые обеды на два дня."
        resource = SimpleNamespace(id=1, tags=[], name="Форум", geo_region="RU",
                                   connector_config={}, connector_type="rss_feed", url_or_id="https://forum.example/")
        scout = ScoutAndForagerBee("test", None)
        batch = [("doc", {"text": body})]
        with patch.object(DynamicModelRouter, "ask_agent", new_callable=AsyncMock) as ask, \
                patch.object(DynamicModelRouter, "get_semantic_embeddings", new_callable=AsyncMock) as embed:
            model_result = {"classes": [0, 2], "keywords": {"1": ["обеды на два дня"]}}
            ask.return_value = {"llm_online": True, "results": {"0": model_result}}
            embed.return_value = ("test", [[1.0] + [0.0] * 1023])
            now = datetime.now(timezone.utc)
            observation, = await scout.extract_batch(None, resource, "consumer", batch, now)
            self.assertEqual(observation["evidence_focus"], "Уже неделю беру готовые обеды на два дня.")
            self.assertEqual(observation["evidence_text"], body)
            self.assertEqual(observation["key_phrases"], ["обеды на два дня"])
            self.assertEqual(observation["origin_kind"], "firsthand")
            model_result["classes"] = [2]
            with self.assertRaisesRegex(ModelUnavailable, "для каждого фрагмента"):
                await scout.extract_batch(None, resource, "consumer", batch, now)


class BaselineTests(unittest.TestCase):
    def test_daily_growth_tracks_a_rising_frequency_without_a_spike_threshold(self):
        now = datetime(2026, 12, 1, tzinfo=timezone.utc)
        cutoff = TrendMathEngine.day_start(now)
        started = cutoff - timedelta(days=3)
        covered = {1: [(started, cutoff)]}

        def result(counts, spans=covered):
            events = [{"source_id": 1, "timestamp": cutoff - timedelta(days=i, minutes=n + 1),
                       "mention_key": f"{i}/{n}", "author_key": ("site", "name"), "author": "name"}
                      for i, count in zip((2, 1, 0), counts) for n in range(count)]
            return TrendMathEngine.calculate_kpis_against_baseline(events, spans, now, watch_started_at=started)

        self.assertEqual(result([20, 40, 60])["acceleration_2nd"], 20)
        self.assertEqual(result([20, 40, 80])["acceleration_2nd"], 40)
        self.assertTrue(result([20, 40, 60])["has_growth"])
        self.assertEqual([day["mentions"] for day in result([20, 40, 60])["growth_proof"]["days"]], [20, 40, 60])
        self.assertEqual(result([20, 40, 60])["unique_authors"], 1)
        self.assertFalse(result([50, 50, 50])["has_growth"])
        self.assertEqual(result([50, 50, 50])["activity"]["pattern"], "flat")
        self.assertEqual(result([60, 40, 20])["activity"]["pattern"], "falling")
        self.assertEqual(result([20, 40, 20])["activity"]["pattern"], "fluctuating")
        self.assertEqual(result([20, 40, 20])["activity"]["net_change"], 0)
        self.assertTrue(result([0, 0, 0])["quiet_background"])
        two_days = {1: [(cutoff - timedelta(days=2), cutoff)]}
        self.assertIsNone(result([20, 40, 60], two_days)["acceleration_2nd"])
        self.assertFalse(result([20, 40, 60], two_days)["has_growth"])
        gap = {1: [(cutoff - timedelta(days=3), cutoff - timedelta(days=2, minutes=1)),
                   (cutoff - timedelta(days=2), cutoff)]}
        self.assertIsNone(result([20, 40, 60], gap)["acceleration_2nd"])
        self.assertFalse(result([0, 0, 0], gap)["quiet_background"])

    def test_two_phenomena_start_independently_and_continue_after_their_third_day(self):
        day = timedelta(days=1)
        start = datetime(2026, 12, 1, 11, 37, tzinfo=timezone.utc)
        later = start + timedelta(hours=12)
        events = [{"source_id": 1, "timestamp": start + day * index + timedelta(minutes=n), "mention_key": f"{index}/{n}"}
                  for index, count in enumerate([1, 2, 3, 0]) for n in range(count)]

        def result(started, now):
            return TrendMathEngine.calculate_kpis_against_baseline(events, {1: [(start, now)]}, now, watch_started_at=started)

        first_due = start + day * 3
        early = result(later, first_due)
        self.assertEqual(early["activity"]["ready_at"], (later + 3 * day).isoformat())
        self.assertEqual((early["activity"]["pattern"], early["activity"]["completed_days"]), ("collecting", 2))
        first = result(start, first_due)
        self.assertEqual(first["activity"]["pattern"], "rising")
        self.assertEqual(first["growth_proof"]["days"][0]["started_at"], start.isoformat())
        fourth = result(start, first_due + day)
        self.assertEqual((fourth["activity"]["pattern"], fourth["activity"]["comparable_days"]), ("fluctuating", 4))
        self.assertEqual(fourth["acceleration_2nd"], -3)
        gap = [{"source_id": 1, "timestamp": start + day - timedelta(minutes=3), "until": start + day}]
        uncertain = TrendMathEngine.calculate_kpis_against_baseline(
            events, {1: [(start, first_due)]}, first_due, watch_started_at=start, uncertain=gap,
        )
        self.assertEqual(uncertain["activity"]["pattern"], "insufficient_coverage")
        self.assertIsNone(uncertain["acceleration_2nd"])


class VisualEvidenceTests(unittest.IsolatedAsyncioTestCase):
    async def test_video_preview_is_reused_only_when_the_actual_video_cannot_be_inspected(self):
        source = SimpleNamespace(id=4, name="Канал", connector_config={}, geo_region="RU",
                                 url_or_id="https://forum.example/feed", connector_type="rss_feed")
        clip = {"url": "https://forum.example/video.mp4", "kind": "video"}
        preview = {"url": "https://forum.example/preview.jpg", "kind": "video_preview"}
        scout = ScoutAndForagerBee("test", None)
        now = datetime.now(timezone.utc)
        with patch.object(ResourceConnectorEngine, "get_credentials", new=AsyncMock(return_value=None)), \
                patch.object(ResourceConnectorEngine, "get_client", return_value=None), \
                patch("app.swarm_worker.media_bytes", new=AsyncMock(return_value=b"asset")) as fetch, \
                patch("app.swarm_worker.decode_visual", new=AsyncMock(return_value=b"image")) as decode, \
                patch("app.swarm_worker.decode_speech", new=AsyncMock(return_value=None)), \
                patch.object(DynamicModelRouter, "ask_agent", new=AsyncMock(return_value={
                    "llm_online": True, "description": "A customer carries groceries in a reusable insulated bag.",
                })) as inspect:
            batch = [("clip", {"media": [preview, clip], "url": "https://forum.example/post"})]
            facts = await scout.extract_visual_batch(None, source, "underground", batch, now)
            self.assertEqual(fetch.await_count, 1)
            self.assertEqual(inspect.await_count, 1)
            self.assertEqual((facts[0]["media_kind"], facts[0]["origin_kind"]), ("video", "visual"))
            fetch.reset_mock()
            decode.side_effect = [b"", b"image"]
            facts = await scout.extract_visual_batch(None, source, "underground", batch, now)
            self.assertEqual(fetch.await_count, 2)
            self.assertEqual((facts[0]["media_kind"], facts[0]["origin_kind"]), ("video_preview", "unverified"))
            self.assertFalse(batch[0][1]["visual_complete"])

    def test_only_known_media_hosts_and_types_are_used(self):
        markup = '<div><a class="tgme_widget_message_photo_wrap" style="background-image:url(\'https://cdn4.telegram-cdn.org/photo.jpg\')"></a></div>'
        message = BeautifulSoup(markup, "html.parser")
        self.assertEqual(telegram_media("https://t.me/s/channel", message), [
            {"url": "https://cdn4.telegram-cdn.org/photo.jpg", "kind": "image"},
        ])
        self.assertIsNotNone(media_ref("https://t.me/s/channel", "https://cdn4.telesco.pe/file/asset", "image"))
        self.assertEqual(feed_media("https://www.youtube.com/feeds/videos.xml", {"yt_videoid": "abcdefghijk"}), [
            {"url": "https://i.ytimg.com/vi/abcdefghijk/hqdefault.jpg", "kind": "video_preview"},
        ])
        self.assertIsNone(media_ref("https://t.me/s/channel", "https://unrelated.example/photo.jpg", "image"))

    async def test_video_frames_are_decoded_from_bytes_in_memory(self):
        encoder = await asyncio.create_subprocess_exec(
            "ffmpeg", "-v", "error", "-filter_threads", "1", "-f", "lavfi", "-i", "color=red:s=64x64:d=3",
            "-c:v", "libx264", "-threads", "1", "-movflags", "frag_keyframe+empty_moov", "-f", "mp4", "pipe:1",
            stdout=asyncio.subprocess.PIPE,
        )
        video, _ = await encoder.communicate()
        self.assertEqual(encoder.returncode, 0)
        self.assertTrue((await decode_visual(video, "video")).startswith(b"\xff\xd8"))
        self.assertIsNone(await decode_speech(video))

    async def test_sound_is_decoded_without_writing_the_attachment(self):
        encoder = await asyncio.create_subprocess_exec(
            "ffmpeg", "-v", "error", "-f", "lavfi", "-i", "sine=frequency=500:duration=1",
            "-f", "wav", "pipe:1", stdout=asyncio.subprocess.PIPE,
        )
        audio, _ = await encoder.communicate()
        sample = await decode_speech(audio)
        self.assertTrue(sample.startswith(b"RIFF"))
        self.assertIn(b"data", sample[:80])

    async def test_transcription_is_requested_only_from_the_configured_endpoint(self):
        cfg = SimpleNamespace(provider="openai_compatible", timeout_seconds=5, model_name="tiny")
        db = SimpleNamespace(get=AsyncMock(return_value=cfg))

        def handler(request):
            self.assertEqual(request.url.path, "/v1/audio/transcriptions")
            self.assertIn(b"sample.wav", request.content)
            return httpx.Response(200, json={"text": " Покупаю чай с жасмином. "})

        make_client = httpx.AsyncClient
        transport = httpx.MockTransport(handler)
        with patch.object(DynamicModelRouter, "_resolve_connection", new_callable=AsyncMock) as connection, \
                patch("app.llm_router.httpx.AsyncClient", side_effect=lambda **kw: make_client(transport=transport, **kw)):
            connection.return_value = ("http://speech.test/v1", None)
            self.assertEqual(await DynamicModelRouter.transcribe(db, b"wave"), "Покупаю чай с жасмином.")
            connection.return_value = (None, None)
            with self.assertRaises(ModelUnavailable):
                await DynamicModelRouter.transcribe(db, b"wave")


class MarketOrderTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_exact_search_orders_are_saved_and_zero_differs_from_missing_day(self):
        def handler(request):
            self.assertEqual(request.headers["Authorization"], "test-seller")
            self.assertEqual(json.loads(request.content), {
                "nmId": 123, "period": {"start": "2026-12-01", "end": "2026-12-03"}, "searchTexts": ["чай"],
            })
            return httpx.Response(200, json={"data": {"items": [
                {"text": "чай", "dateItems": [{"dt": "2026-12-03", "orders": 8}, {"dt": "2026-12-01", "orders": 0}]},
                {"text": "какао", "dateItems": [{"dt": "2026-12-02", "orders": 32}]},
            ]}})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            samples = await fetch_wb_orders(client, "test-seller", 123, "чай", date(2026, 12, 1), date(2026, 12, 3))
        self.assertEqual(samples, [{"date": "2026-12-01", "orders": 0}, {"date": "2026-12-03", "orders": 8}])


class ConnectorDiagnosticsTests(unittest.TestCase):
    def test_youtube_replies_keep_links_and_incomplete_threads_do_not_imply_zero(self):
        def comment(key, time):
            return {"id": key, "snippet": {"textDisplay": f"Comment {key}", "publishedAt": time,
                                           "authorChannelId": {"value": "owner-" + key}}}
        source = [{"snippet": {"videoId": "abcdefghijk", "totalReplyCount": 2,
                               "topLevelComment": comment("first", "2026-12-01T10:00:00Z")},
                   "replies": {"comments": [comment("reply", "2026-12-01T11:00:00Z")]}}]
        rows, complete = ResourceConnectorEngine.youtube_comments(source)
        self.assertFalse(complete)
        self.assertEqual([row["document_id"] for row in rows], ["reply", "first"])
        self.assertEqual(rows[0]["url"], "https://www.youtube.com/watch?v=abcdefghijk&lc=reply")
        self.assertEqual(rows[0]["author_id"], "owner-reply")

    def test_title_and_summary_preserve_the_publication_punctuation(self):
        self.assertEqual(post_text("Новый формат покупок.", ""), "Новый формат покупок.")
        self.assertEqual(post_text("Новый формат покупок.", "Новый формат покупок"), "Новый формат покупок.")
        self.assertEqual(post_text("Почему меняют привычку?", "Покупатели объясняют."), "Почему меняют привычку? Покупатели объясняют.")
        self.assertEqual(post_text("Новый формат покупок", "Покупатели объясняют."), "Новый формат покупок. Покупатели объясняют.")

    def test_customer_review_keeps_authored_text_link_and_precise_time(self):
        body = """<div class="item"><a class="product-name">Готовый обед</a>
        <div class="review-title">Беру на два дня</div><div class="review-plus">Удобно заказывать заранее</div>
        <span class="review-postdate" data-ts="1796200279">сегодня</span>
        <a class="review-read-link" href="/review_1.html">Читать отзыв</a></div>"""
        config = {
            "item_selector": ".item",
            "link_selector": "a.review-read-link",
            "text_selectors": ["a.product-name", ".review-title", ".review-plus"],
            "epoch_selector": ".review-postdate[data-ts]",
        }
        review, = ResourceConnectorEngine.parse_html_items(body.encode(), "https://otzovik.com/lastreviews/", config)
        self.assertEqual(review["text"], "Готовый обед. Беру на два дня. Удобно заказывать заранее")
        self.assertEqual(review["url"], "https://otzovik.com/review_1.html")
        self.assertEqual(review["published_at"], datetime.fromtimestamp(1796200279, timezone.utc).isoformat())
        self.assertTrue(review["published_time_known"])

    def test_customer_review_preserves_machine_readable_publication_time(self):
        body = """<div class="item"><h3 class="review-title">Беру готовые обеды</h3>
        <div class="review-teaser">С прошлой недели заказываю сразу на два дня.</div>
        <div itemprop="datePublished" content="2026-12-02T11:43:13+03:00">2 дек 2026</div>
        <a class="review-read-link" href="/review_1.html">Читать отзыв</a></div>"""
        config = {"item_selector": ".item", "link_selector": "a.review-read-link",
                  "text_selectors": [".review-title", ".review-teaser"]}
        review, = ResourceConnectorEngine.parse_html_items(body.encode(), "https://otzovik.com/reviews/", config)
        self.assertEqual(review["text"], "Беру готовые обеды. С прошлой недели заказываю сразу на два дня.")
        self.assertEqual(review["url"], "https://otzovik.com/review_1.html")
        self.assertEqual(review["published_at"], "2026-12-02T11:43:13+03:00")
        self.assertTrue(review["published_time_known"])

    def test_browser_challenge_has_specific_diagnostic(self):
        self.assertIn("проверки браузера", connector_error(403, b"<title>DDoS-Guard</title>"))
        check = '<title>Проверяем соединение с сайтом <span class="site-title">www.woman.ru</span></title>'
        self.assertIn("проверки браузера", connector_error(428, check.encode()))

    def test_date_only_rss_is_distinguished_from_publication_time(self):
        stamp = (2026, 11, 30, 0, 0, 0)
        fields = ResourceConnectorEngine.feed_fields({"published_parsed": stamp, "published": "2026-11-30"})
        self.assertIsNotNone(fields["published_at"])
        self.assertFalse(fields["published_time_known"])

    def test_saturated_feed_requires_the_previous_head_and_chronological_order(self):
        now = datetime(2026, 12, 1, tzinfo=timezone.utc)
        current = {f"doc-{i}": {"published_at": now - timedelta(minutes=i)} for i in range(8)}
        batch = SourceBatch(current.values())
        self.assertEqual(scan_continuity(batch, current, "doc-2", 8, now), (True, "doc-0"))
        self.assertEqual(scan_continuity(batch, current, "old-pin", 8, now), (False, "doc-0"))
        batch.chronological = False
        self.assertEqual(scan_continuity(batch, current, "doc-2", 8, now), (False, None))
        self.assertEqual(scan_continuity(SourceBatch([], complete=False), {}, None, 8, now), (False, None))

    def test_date_only_can_verify_continuity_if_the_previous_publication_is_present(self):
        now = datetime(2026, 12, 1, tzinfo=timezone.utc)
        document = {"published_at": None, "published_time_known": False}
        batch = SourceBatch([document])
        self.assertEqual(scan_continuity(batch, {"doc": document}, None, 8, now), (False, None))
        self.assertEqual(scan_continuity(batch, {}, None, 8, now), (False, None))
        self.assertEqual(scan_continuity(SourceBatch([]), {}, None, 8, now), (False, None))
        document["published_at"] = now - timedelta(days=1)
        self.assertEqual(scan_continuity(batch, {"doc": document}, None, 8, now), (False, "doc"))
        self.assertEqual(scan_continuity(batch, {"doc": document}, "not-present", 8, now), (False, "doc"))
        self.assertEqual(scan_continuity(batch, {"doc": document}, "doc", 8, now), (True, "doc"))


class AcceptanceMetricTests(unittest.TestCase):
    def test_precision_and_recall_have_separate_denominators(self):
        result = labelled_quality([
            {"case_id": "a", "published": True, "verified": True},
            {"case_id": "b", "published": True, "verified": False},
            {"case_id": "c", "published": False, "verified": True},
            {"case_id": "d", "published": False, "verified": True},
        ])
        self.assertEqual(result["precision"]["estimate"], 0.5)
        self.assertAlmostEqual(result["recall"]["estimate"], 1 / 3)
        self.assertFalse(metric(0, 0)["target_supported"])
        self.assertFalse(metric(1, 1)["target_supported"])

    def test_refresh_success_uses_all_samples(self):
        result = refresh_reliability([{"sample_id": "a", "succeeded": True}, {"sample_id": "b", "succeeded": False}])
        self.assertEqual(result["estimate"], 0.5)


class TelegramConnectorTests(unittest.IsolatedAsyncioTestCase):
    async def test_recent_messages_are_newest_first_and_skipped_media_is_not_a_zero(self):
        async def fetch(body, ident, maximum=180_000):
            resource = SimpleNamespace(
                id=ident, connector_type="telegram_web", connector_config={"max_response_bytes": maximum},
                url_or_id="https://t.me/s/release_qa",
            )
            with patch.object(ResourceConnectorEngine, "get_credentials", new_callable=AsyncMock) as credential, \
                    patch.object(ResourceConnectorEngine, "fetch_raw_capped", new_callable=AsyncMock) as download:
                credential.return_value = None
                download.return_value = (200, body.encode())
                result = await ResourceConnectorEngine.fetch(None, resource)
                self.assertEqual(download.await_args.kwargs["max_bytes"], maximum)
                return result

        messages = [
            f'<div class="tgme_widget_message" data-post="release_qa/{number}">'
            f'<time datetime="2026-12-01T10:{number:02d}:00+00:00"></time>'
            f'<div class="tgme_widget_message_text">Message {number}</div></div>' for number in range(10)
        ]
        result = await fetch("".join(messages), -901)
        self.assertTrue(result.complete)
        self.assertEqual([item["document_id"] for item in result], [f"release_qa/{i}" for i in range(9, 1, -1)])
        service = ('<div class="tgme_widget_message service_message" data-post="release_qa/11">'
                   '<div class="tgme_widget_message_text">Channel pinned a photo</div></div>')
        with_service = await fetch("".join(messages) + service, -912, 220_000)
        self.assertEqual(with_service, result)
        self.assertTrue(with_service.complete)
        media = '<div class="tgme_widget_message" data-post="release_qa/10"></div>'
        self.assertFalse((await fetch("".join(messages) + media, -902)).complete)
        reply_preview = ('<div class="tgme_widget_message" data-post="release_qa/12">'
                         '<div class="tgme_widget_message_text js-message_reply_text">Earlier post</div>'
                         '<div class="message_media_not_supported"></div></div>')
        unavailable = await fetch("".join(messages) + reply_preview, -9053)
        self.assertNotIn("release_qa/12", [item["document_id"] for item in unavailable])
        self.assertFalse(unavailable.complete)
        self.assertIn("Telegram", unavailable.incomplete_reason)


class CommunityConnectorTests(unittest.IsolatedAsyncioTestCase):
    async def test_targeted_query_never_downloads_an_unfiltered_rss_result(self):
        source = SimpleNamespace(id=-9774, connector_type="rss_feed", connector_config={}, url_or_id="https://qa.example/feed")
        with patch.object(ResourceConnectorEngine, "fetch_raw_capped", new=AsyncMock()) as fetch:
            with self.assertRaises(ConnectorFailure):
                await ResourceConnectorEngine.fetch(None, source, search_query="зелёный чай")
            fetch.assert_not_awaited()
        cached_at = datetime.now(timezone.utc).timestamp()
        with patch.dict(ResourceConnectorEngine._items_cache, {ResourceConnectorEngine.cache_scope(source): (
            cached_at, SourceBatch([{"text": "Расширяется выпуск молочной продукции."}]),
        )}):
            cached = await ResourceConnectorEngine.fetch(None, source, search_query="зелёный чай")
        self.assertEqual(cached, [])
        self.assertFalse(cached.complete)

    async def fetch(self, resource, body, access=None):
        with patch.object(ResourceConnectorEngine, "get_credentials", new_callable=AsyncMock) as credential, \
                patch.object(ResourceConnectorEngine, "fetch_raw_capped", new_callable=AsyncMock) as download:
            credential.return_value = access
            download.return_value = (200, body.encode())
            result = await ResourceConnectorEngine.fetch(None, resource)
            download.assert_awaited_once()
            return result

    async def test_regular_crawl_checks_the_source_even_with_a_fresh_local_cache(self):
        source = SimpleNamespace(id=-9771, connector_type="rss_feed", connector_config={}, url_or_id="https://qa.example/feed")
        def feed(title):
            return (f'<rss version="2.0"><channel><title>QA</title><link>https://qa.example</link>'
                    f'<item><guid>{title}</guid><title>{title}</title><link>https://qa.example/{title}</link>'
                    '<pubDate>Tue, 01 Dec 2026 10:00:00 GMT</pubDate></item></channel></rss>')

        first, = await self.fetch(source, feed("first"))
        second, = await self.fetch(source, feed("second"))
        self.assertEqual((first["text"], second["text"]), ("first", "second"))

    async def test_http_validators_stay_with_their_validated_source_response(self):
        requests = []
        rss = ('<rss version="2.0"><channel><title>QA</title><link>https://qa.example</link>'
               '<item><guid>typed-row</guid><title>Покупатели выбирают зелёный чай.</title>'
               '<link>https://qa.example/tea</link><pubDate>Tue, 01 Dec 2026 10:00:00 GMT</pubDate>'
               '</item></channel></rss>')
        results = iter([
            httpx.Response(200, headers={"ETag": '"good"'}, text=rss),
            httpx.Response(200, headers={"ETag": '"other"'}, text=rss),
            httpx.Response(200, headers={"ETag": '"broken"'}, text="invalid feed"),
            httpx.Response(304),
            httpx.Response(200, text=rss),
        ])

        def handler(request):
            requests.append(request.headers.get("If-None-Match"))
            return next(results)

        source = SimpleNamespace(id=-9772, connector_type="rss_feed", connector_config={}, url_or_id="https://qa.example/feed")
        other = SimpleNamespace(**{**vars(source), "id": -9773})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            with patch.object(ResourceConnectorEngine, "get_client", return_value=client), \
                    patch.object(ResourceConnectorEngine, "get_credentials", new=AsyncMock(return_value=None)):
                baseline = await ResourceConnectorEngine.fetch(None, source)
                await ResourceConnectorEngine.fetch(None, other)
                with self.assertRaises(ConnectorFailure):
                    await ResourceConnectorEngine.fetch(None, source)
                self.assertEqual(await ResourceConnectorEngine.fetch(None, source), baseline)
                source.connector_config = {"max_response_bytes": 230000}
                await ResourceConnectorEngine.fetch(None, source)
        self.assertEqual(requests, [None, None, '"good"', '"good"', None])

    async def test_wildberries_search_url_opens_the_requested_catalog(self):
        source = SimpleNamespace(id=-9775, connector_type="wb_mpstats", connector_config={},
                                 url_or_id="https://www.wildberries.ru/catalog/0/search.aspx?search=tea")
        with patch.object(ResourceConnectorEngine, "get_credentials", new=AsyncMock(return_value=None)), \
                patch.object(ResourceConnectorEngine, "fetch_raw_capped", new=AsyncMock(
                    return_value=(200, json.dumps({"products": [{"id": 14, "name": "Чай", "brand": "Пример"}]}).encode()),
                )) as fetch:
            result = await ResourceConnectorEngine.fetch(None, source)
        self.assertEqual(fetch.await_args.kwargs["params"]["query"], "tea")
        self.assertTrue(result[0]["context_only"])
        self.assertEqual(result[0]["url"], "https://www.wildberries.ru/catalog/14/detail.aspx")

    async def test_vacancy_preserves_the_description_of_the_project(self):
        source = SimpleNamespace(id=-915, connector_type="hh_vacancies", connector_config={},
                                 url_or_id="https://api.hh.ru/vacancies")
        data = {"items": [{"id": "10", "name": "Технолог", "employer": {"name": "Завод"},
                           "published_at": "2026-12-03T08:00:00+03:00", "alternate_url": "https://hh.ru/vacancy/10",
                           "snippet": {"responsibility": "Запуск линии <highlighttext>готовых обедов на два дня</highlighttext>",
                                       "requirement": "Опыт работы от трёх лет"}}]}
        item, = await self.fetch(source, json.dumps(data))
        self.assertIn("Запуск линии готовых обедов на два дня", item["text"])
        self.assertIn("Опыт работы от трёх лет", item["text"])

    async def test_lemmy_reads_the_reply_without_the_cited_text(self):
        canonical = "https://lemmy.world/comment/42"
        data = {"comments": [{
            "community": {"name": "coffee"},
            "creator": {"actor_id": "https://lemmy.world/u/reader"},
            "comment": {"ap_id": canonical, "published": "2026-12-01T10:00:00Z",
                        "content": "> Someone else's claim\n\nI bought a hand grinder and stopped buying ground coffee."},
        }, {"community": {"name": "food"}, "comment": {"content": "Unrelated comment"}}]}
        source = SimpleNamespace(id=-913, connector_type="json_api",
                                 connector_config={"format": "lemmy_comments", "community": "coffee"},
                                 url_or_id="https://lemmy.world/api/v3/comment/list?community_name=coffee&sort=New&limit=8")
        result = await self.fetch(source, json.dumps(data))
        item, = result
        self.assertEqual(item["document_id"], canonical)
        self.assertEqual(item["url"], canonical)
        self.assertEqual(item["author_id"], "https://lemmy.world/u/reader")
        self.assertEqual(item["published_at"], "2026-12-01T10:00:00Z")
        self.assertEqual(item["text"], "I bought a hand grinder and stopped buying ground coffee.")
        self.assertFalse(result.complete)

    async def test_imageboard_reads_reply_text_and_keeps_a_link_to_the_reply(self):
        data = {"pages": [0, 1], "threads": [{
            "thread_num": 10, "posts_count": 8, "posts": [
                {"num": 10, "timestamp": 1760000000, "comment": "Обсуждаем покупки."},
                {"num": 11, "timestamp": 1760000060, "comment": "Беру <b>готовые обеды</b> на два дня.",
                 "files": [{"fullname": "example.jpg"}]},
            ],
        }]}
        source = SimpleNamespace(id=-903, connector_type="json_api", connector_config={}, url_or_id="https://2ch.su/di/index.json")
        result = await self.fetch(source, json.dumps(data))
        self.assertEqual(result[0]["text"], "Беру готовые обеды на два дня.")
        self.assertEqual(result[0]["url"], "https://2ch.su/di/res/10.html#11")
        self.assertTrue(result[0]["has_media"])
        self.assertFalse(result.complete)

        data["threads"][0]["posts"].extend(
            {"num": number, "timestamp": 1760000060 + number, "comment": f"Ответ {number}"} for number in range(12, 21)
        )
        posts, _ = ResourceConnectorEngine.imageboard_posts(data, source.url_or_id)
        self.assertEqual(len(posts), 8)
        self.assertIn("10", {post["document_id"] for post in posts})

    async def test_reddit_comment_uses_its_body_and_permalink(self):
        path = "/r/foodscience/comments/demo/example/reply/"
        data = {"data": {"children": [{"kind": "t1", "data": {
            "id": "reply", "author": "sample", "created_utc": 1760000060,
            "permalink": path, "body": "I switched to drinks with prebiotic fiber.",
        }}]}}
        source = SimpleNamespace(
            id=-904, connector_type="json_api", connector_config={"user_agent": "linux:swarm.test:1 (by /u/test)"},
            url_or_id="https://www.reddit.com/r/foodscience/comments.json",
        )
        item, = await self.fetch(source, json.dumps(data), access=SimpleNamespace(api_key_or_token="test"))
        self.assertEqual(item["text"], "I switched to drinks with prebiotic fiber.")
        self.assertEqual(item["url"], "https://www.reddit.com" + path)

    async def test_reddit_without_oauth_makes_no_anonymous_request(self):
        source = SimpleNamespace(id=-906, connector_type="json_api", connector_config={},
                                 url_or_id="https://www.reddit.com/r/foodscience/new.json")
        with patch.object(ResourceConnectorEngine, "get_credentials", new_callable=AsyncMock) as credential, \
                patch.object(ResourceConnectorEngine, "fetch_raw_capped", new_callable=AsyncMock) as download:
            credential.return_value = None
            with self.assertRaisesRegex(ConnectorFailure, "одобренный OAuth-доступ"):
                await ResourceConnectorEngine.fetch(None, source)
            download.assert_not_awaited()

    async def test_reddit_reuses_approved_application_token_until_renewal(self):
        response = httpx.Response(200, json={"access_token": "local-test-token", "expires_in": 3600},
                                  request=httpx.Request("POST", "https://www.reddit.com/api/v1/access_token"))
        client = SimpleNamespace(post=AsyncMock(return_value=response))
        with patch.dict("os.environ", {"REDDIT_CLIENT_ID": "local-client", "REDDIT_CLIENT_SECRET": "local-secret"}), \
                patch.object(ResourceConnectorEngine, "_reddit_lock", None), \
                patch.object(ResourceConnectorEngine, "_reddit_token", None), \
                patch.object(ResourceConnectorEngine, "get_credentials", new_callable=AsyncMock) as credential, \
                patch.object(ResourceConnectorEngine, "get_client", return_value=client):
            credential.return_value = None
            tokens = await asyncio.gather(*[
                ResourceConnectorEngine.reddit_token(None, "local test agent", "") for _ in range(2)
            ])
        self.assertEqual(tokens, ["local-test-token", "local-test-token"])
        client.post.assert_awaited_once()
        self.assertEqual(client.post.await_args.kwargs["data"], {"grant_type": "client_credentials"})

    async def test_video_atom_reads_the_description_in_the_feed(self):
        body = """<feed xmlns="http://www.w3.org/2005/Atom" xmlns:media="http://search.yahoo.com/mrss/">
            <title>Видео</title><entry><id>demo</id><title>Мои покупки</title>
            <link href="https://example.org/video/demo"/><published>2026-12-01T10:11:12Z</published>
            <media:group><media:content url="https://example.org/media/demo.mp4"/>
            <media:description>Показываю, как собираю обеды на два дня.</media:description>
            </media:group></entry></feed>"""
        source = SimpleNamespace(id=-905, connector_type="rss_feed", connector_config={}, url_or_id="https://example.org/feed")
        item, = await self.fetch(source, body)
        self.assertIn("Показываю, как собираю обеды на два дня.", item["text"])
        self.assertEqual(item["url"], "https://example.org/video/demo")
        self.assertTrue(item["has_media"])

    async def test_mastodon_feed_keeps_the_author_domain_and_post_body(self):
        source = SimpleNamespace(id=-914, connector_type="rss_feed", connector_config={"independent_source": "mastodon"},
                                 url_or_id="https://mastodon.social/tags/fermentation.rss")
        body = """<rss version="2.0"><channel><title>#fermentation</title><link>https://mastodon.social/tags/fermentation</link>
            <item><link>https://mastodon.example/@maker/123</link><pubDate>Tue, 01 Dec 2026 10:00:00 GMT</pubDate>
            <description>I replaced the jar valve and the ferment started bubbling.</description></item></channel></rss>"""
        item, = await self.fetch(source, body)
        self.assertEqual(item["author_id"], "maker@mastodon.example")
        self.assertEqual(item["text"], "I replaced the jar valve and the ferment started bubbling.")

    async def test_rss_keeps_a_bounded_chronological_continuation_from_one_request(self):
        published = datetime(2026, 12, 1, 10, tzinfo=timezone.utc)
        entries = []
        for index in range(35):
            stamp = (published - timedelta(minutes=index)).strftime("%a, %d %b %Y %H:%M:%S GMT")
            entries.append(
                f'<item><guid isPermaLink="false">doc-{index}</guid><title>Публикация {index}</title>'
                f'<link>https://example.org/post/{index}</link><pubDate>{stamp}</pubDate></item>'
            )
        start = '<rss version="2.0"><channel><title>Пример</title><link>https://example.org/</link>'
        body = start + "".join(entries) + "</channel></rss>"
        source = SimpleNamespace(id=-910, connector_type="rss_feed", connector_config={}, url_or_id="https://example.org/feed")
        result = await self.fetch(source, body)
        self.assertTrue(result.complete)
        self.assertTrue(result.chronological)
        self.assertEqual([item["document_id"] for item in result], [f"doc-{i}" for i in range(8)])
        self.assertEqual([item["document_id"] for item in result.continuation], [f"doc-{i}" for i in range(8, 32)])

        source.id = -911
        incomplete = await self.fetch(source, start + "".join(entries))
        self.assertFalse(incomplete.complete)
        self.assertEqual(incomplete.continuation, ())


class ReleaseGateTests(unittest.IsolatedAsyncioTestCase):
    async def test_unusable_scans_keep_the_release_gate_closed(self):
        known = metric(150, 150)
        coverage = {"scouts": known, "source_windows": known,
                    "comparable_source_checks": metric(0, 150), "sources_attempted": 150,
                    "completed_calendar_days": 3, "sources_with_minimum_history": 1, "assessed_phenomena": 1}
        labels = [{"case_id": str(i), "published": True, "verified": True} for i in range(150)]
        refreshes = [{"sample_id": str(i), "succeeded": True} for i in range(150)]
        now = datetime.now(timezone.utc)
        with patch("app.acceptance.source_reliability", new=AsyncMock(return_value=coverage)):
            actual = await report(now - timedelta(hours=4), now, labels, refreshes)
        self.assertFalse(actual["stability_target_supported"])
        self.assertFalse(actual["release_target_supported"])

        coverage.update(comparable_source_checks=known, completed_calendar_days=2, sources_with_minimum_history=0,
                        assessed_phenomena=0)
        with patch("app.acceptance.source_reliability", new=AsyncMock(return_value=coverage)):
            actual = await report(now - timedelta(days=2), now, labels, refreshes)
        self.assertTrue(actual["stability_target_supported"])
        self.assertFalse(actual["observation_history_ready"])
        self.assertFalse(actual["release_target_supported"])
