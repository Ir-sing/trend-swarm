import asyncio
from hashlib import sha256
import time
import json
import os
import re
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import parse_qs, urljoin, urlsplit, urlunsplit

import httpx
import feedparser
from bs4 import BeautifulSoup
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from app.models import Resource, ConnectorCredential
from app.math_engine import source_host
from app.media import feed_media, first_media_candidates, media_ref, telegram_media
from app.usage import metered_stream


TARGETED_CONNECTORS = frozenset({"hh_vacancies", "wb_mpstats", "telegram_web", "youtube_comments"})


def connector_error(status: int | None, body: bytes) -> str:
    sample = body[:2048].lower()
    browser_checks = (b"ddos-guard", b"cf-chl-", b"<title>captcha", b"servicepipe.tech",
                      "<title>Проверяем соединение с сайтом".encode())
    if any(marker in sample for marker in browser_checks) or status == 498:
        reason = "страница проверки браузера"
    elif status in (401, 403):
        reason = "сервер отклонил запрос"
    elif status == 429:
        reason = "ограничение частоты запросов"
    elif status == 428:
        reason = "сервер требует предварительное условие запроса"
    elif b"upstream connect error" in sample:
        reason = "шлюз не смог соединиться с источником"
    elif status in (404, 410):
        reason = "адрес не найден"
    elif status is not None and status >= 500:
        reason = "сбой сервера или шлюза"
    else:
        reason = "нет данных ожидаемого формата"
    return f"HTTP {status or '—'} · {reason}"


def post_text(title: str, summary: str) -> str:
    title, summary = title.strip(), summary.strip()
    if not title or not summary:
        return title or summary
    punctuation = " .!?。！？…"
    if title.rstrip(punctuation).casefold() == summary.rstrip(punctuation).casefold():
        return title
    separator = " " if title.endswith((".", "!", "?", "。", "！", "？", "…")) else ". "
    return f"{title}{separator}{summary}"


class SourceBatch(list):
    def __init__(self, items, *, complete=True, chronological=True, continuation=(), incomplete_reason=None):
        super().__init__(items)
        self.complete = complete
        self.chronological = chronological
        self.continuation = tuple(continuation)
        self.incomplete_reason = incomplete_reason


class ResourceConnectorEngine:
    _client: httpx.AsyncClient | None = None
    _current_proxy: str = ""
    _http_validators: dict[str, dict] = {}
    _items_cache: dict[str, tuple[float, SourceBatch]] = {}
    _retry_at: dict[str, float] = {}
    _reddit_lock: asyncio.Lock | None = None
    _reddit_token: tuple[str, str, float] | None = None

    MAX_RESPONSE_BYTES = 180_000
    MAX_RSS_RECOVERY_ITEMS = 32
    CACHE_TTL_SECONDS = 1500
    MAX_CACHE_KEYS = 250

    @classmethod
    def response_limit(cls, config: dict) -> int:
        return min(900_000, max(cls.MAX_RESPONSE_BYTES, int(config.get("max_response_bytes", cls.MAX_RESPONSE_BYTES))))

    @staticmethod
    def sample_limit(resource: Resource) -> int:
        host = urlsplit(resource.url_or_id).hostname
        if resource.connector_type == "hh_vacancies" or (
            resource.connector_type == "json_api" and host in {"reddit.com", "www.reddit.com", "oauth.reddit.com"}
        ):
            return 6
        return 8

    @classmethod
    def delayed_hosts(cls) -> set[str]:
        now = time.monotonic()
        hosts = {host for host, until in cls._retry_at.items() if until > now}
        if hosts & {"reddit.com", "www.reddit.com", "oauth.reddit.com"}:
            hosts.update({"reddit.com", "www.reddit.com", "oauth.reddit.com"})
        return hosts

    @classmethod
    def get_client(cls, proxy_url: str = "") -> httpx.AsyncClient:
        if cls._client is None or cls._client.is_closed or cls._current_proxy != proxy_url:
            cls._current_proxy = proxy_url
            kwargs = {
                "timeout": 15.0,
                "follow_redirects": True,
                "limits": httpx.Limits(max_keepalive_connections=20, max_connections=40, keepalive_expiry=60.0),
                "headers": {
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
                    "Accept-Encoding": "gzip, deflate"
                }
            }
            if proxy_url:
                kwargs["proxy"] = proxy_url.split(",")[0].strip()
            cls._client = httpx.AsyncClient(**kwargs)
        return cls._client

    @classmethod
    async def close(cls):
        if cls._client is not None:
            await cls._client.aclose()
            cls._client = None
        cls._http_validators.clear()
        cls._items_cache.clear()
        cls._retry_at.clear()
        cls._reddit_lock = None
        cls._reddit_token = None

    @staticmethod
    def cache_scope(resource: Resource) -> str:
        identity = [resource.id, resource.connector_type, resource.url_or_id, resource.connector_config or {}]
        return sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()

    @classmethod
    def search_block_cache(cls, resources: list[Resource], keywords: list[str]) -> list[tuple[Resource, list[dict]]]:
        matches = []
        for resource in resources:
            cached_at, items = cls._items_cache.get(cls.cache_scope(resource), (0, []))
            if time.time() - cached_at < cls.CACHE_TTL_SECONDS:
                selected = [item for item in items if cls.matches_phrase(item["text"], keywords)]
                if selected:
                    matches.append((resource, selected))
        return matches

    @staticmethod
    def matches_phrase(text: str, phrases: list[str]) -> bool:
        normalized = " ".join(text.casefold().split())
        return any(
            re.search(r"(?<!\w)" + re.escape(phrase) + r"(?!\w)", normalized)
            for value in phrases if isinstance(value, str)
            if len((phrase := " ".join(value.casefold().split())).split()) >= 2
        )

    @classmethod
    async def fetch_raw_capped(
        cls, url: str, params: dict = None, extra_headers: dict = None, use_304: bool = True,
        proxy_url: str = "", max_bytes: int | None = None, cache_scope: str | None = None,
        validators: dict | None = None,
    ) -> tuple[int, bytes]:
        host = urlsplit(url).hostname or ""
        body_limit = max_bytes or cls.MAX_RESPONSE_BYTES
        if cls._retry_at.get(host, 0) > time.monotonic():
            return 429, b""
        cls._retry_at.pop(host, None)
        if len(cls._http_validators) > cls.MAX_CACHE_KEYS:
            cls._http_validators.clear()

        client = cls.get_client(proxy_url)
        req_headers = dict(extra_headers or {})
        if host in {"reddit.com", "www.reddit.com", "oauth.reddit.com"}:
            req_headers.setdefault("User-Agent", "TrendSwarm/1.0 (https://github.com/Ir-sing/trend-swarm)")

        cache_key = None
        if use_304 and cache_scope is not None:
            identity = [cache_scope, url, params, req_headers, proxy_url, body_limit]
            cache_key = sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
            if cache_scope in cls._items_cache:
                req_headers.update(cls._http_validators.get(cache_key, {}))

        async with metered_stream(client, "feed", "GET", url, params=params, headers=req_headers) as resp:
            if resp.status_code == 304:
                return 304, b""
            if resp.status_code == 429:
                retry_after = resp.headers.get("Retry-After")
                delay = 60.0
                if retry_after and retry_after.isdigit():
                    delay = float(retry_after)
                elif retry_after:
                    try:
                        until = parsedate_to_datetime(retry_after)
                        delay = (until - datetime.now(timezone.utc)).total_seconds()
                    except (TypeError, ValueError):
                        pass
                cls._retry_at[host] = time.monotonic() + max(delay, 1.0)
            if resp.status_code >= 400:
                preview = await anext(resp.aiter_bytes(chunk_size=2048), b"")
                return resp.status_code, preview

            if cache_key is not None and validators is not None:
                validators[cache_key] = {
                    target: resp.headers[source] for source, target in
                    (("ETag", "If-None-Match"), ("Last-Modified", "If-Modified-Since"))
                    if source in resp.headers
                }

            chunks = []
            downloaded = 0
            async for chunk in resp.aiter_bytes(chunk_size=16384):
                room = body_limit - downloaded
                chunks.append(chunk[:room])
                downloaded += len(chunk[:room])
                if downloaded == body_limit:
                    break
            return resp.status_code, b"".join(chunks)

    @staticmethod
    async def get_credentials(db: AsyncSession, service_name: str) -> ConnectorCredential | None:
        res = await db.execute(select(ConnectorCredential).where(ConnectorCredential.service_name == service_name))
        return res.scalars().first()

    @classmethod
    async def reddit_token(cls, db: AsyncSession, user_agent: str, proxy_url: str) -> str:
        credential = await cls.get_credentials(db, "reddit_api")
        manual = (credential.api_key_or_token or "").strip() if credential else ""
        if manual:
            return manual
        client_id = os.getenv("REDDIT_CLIENT_ID", "").strip()
        client_secret = os.getenv("REDDIT_CLIENT_SECRET", "")
        if not client_id or not client_secret:
            raise ConnectorFailure("Reddit: требуется одобренный OAuth-доступ")
        identity = sha256(f"{client_id}\0{client_secret}".encode()).hexdigest()
        if cls._reddit_lock is None:
            cls._reddit_lock = asyncio.Lock()
        async with cls._reddit_lock:
            cached = cls._reddit_token
            if cached and cached[0] == identity and cached[2] > time.monotonic():
                return cached[1]
            try:
                response = await cls.get_client(proxy_url).post(
                    "https://www.reddit.com/api/v1/access_token",
                    auth=(client_id, client_secret), headers={"User-Agent": user_agent},
                    data={"grant_type": "client_credentials"},
                )
                response.raise_for_status()
                data = response.json()
                token, lifetime = data.get("access_token"), data.get("expires_in")
                if not isinstance(token, str) or not token or type(lifetime) is not int or lifetime < 1:
                    raise ValueError("invalid token response")
            except httpx.HTTPStatusError as exc:
                raise ConnectorFailure(f"Reddit OAuth: HTTP {exc.response.status_code}") from exc
            except (httpx.HTTPError, ValueError, AttributeError) as exc:
                raise ConnectorFailure(f"Reddit OAuth: не удалось получить токен ({type(exc).__name__})") from exc
            cls._reddit_token = (identity, token, time.monotonic() + max(lifetime - 30, 0))
            return token

    @classmethod
    async def fetch(cls, db: AsyncSession, resource: Resource, search_query: str = None) -> list[dict]:
        now = time.time()
        if len(cls._items_cache) > cls.MAX_CACHE_KEYS:
            cls._items_cache = {k: v for k, v in cls._items_cache.items() if (now - v[0]) < cls.CACHE_TTL_SECONDS}
            cls._http_validators.clear()

        ctype = resource.connector_type
        scope = cls.cache_scope(resource)
        # A regular observation needs a response from the source. HTTP 304 can reuse its last response.
        if search_query and ctype not in TARGETED_CONNECTORS:
            cached_time, cached_items = cls._items_cache.get(scope, (0, ()))
            if (now - cached_time) < cls.CACHE_TTL_SECONDS:
                return SourceBatch(
                    [item for item in cached_items if cls.matches_phrase(item["text"], [search_query])],
                    complete=False, incomplete_reason="Целевой поиск доступен только в локальном срезе",
                )
            raise ConnectorFailure("У источника нет целевого поиска или свежего локального среза")

        proxy_cred = await cls.get_credentials(db, "proxies")
        proxy_url = proxy_cred.api_key_or_token.strip() if (proxy_cred and proxy_cred.api_key_or_token) else ""
        cfg = resource.connector_config or {}
        items = []
        status = None
        raw_bytes = b""
        parsed = False
        validators = {}
        complete = True
        chronological = True
        continuation = ()
        incomplete_reason = None

        async def download(url, **kwargs):
            nonlocal complete, incomplete_reason
            try:
                code, payload = await cls.fetch_raw_capped(url, cache_scope=scope, validators=validators, **kwargs)
                if code == 200 and len(payload) >= (kwargs.get("max_bytes") or cls.MAX_RESPONSE_BYTES):
                    complete = False
                    incomplete_reason = "Ответ источника достиг лимита чтения"
                return code, payload
            except httpx.ConnectTimeout as exc:
                raise ConnectorFailure("Не удалось установить сетевое соединение с источником вовремя (ConnectTimeout)") from exc
            except httpx.TimeoutException as exc:
                raise ConnectorFailure(f"Истёк срок ожидания ответа источника ({type(exc).__name__})") from exc
            except httpx.ProxyError as exc:
                raise ConnectorFailure("Прокси не смог соединиться с источником") from exc
            except httpx.HTTPError as exc:
                raise ConnectorFailure(f"Ошибка HTTP-соединения ({type(exc).__name__})") from exc

        if ctype == "hh_vacancies":
            text_filter = search_query or cfg.get("search_text", "технолог пищевого производства OR FMCG")
            headers = {}
            if urlsplit(resource.url_or_id).hostname == "api.hh.ru":
                credential = await cls.get_credentials(db, "hh_api")
                if credential and credential.api_key_or_token:
                    headers["Authorization"] = f"Bearer {credential.api_key_or_token.strip()}"
                headers["HH-User-Agent"] = cfg.get(
                    "user_agent", "TrendSwarm/1.0 (https://github.com/Ir-sing/trend-swarm)"
                )
            status, raw_bytes = await download(
                resource.url_or_id,
                params={"text": text_filter, "per_page": 6, "order_by": "publication_time"},
                extra_headers=headers,
                use_304=(search_query is None),
                proxy_url=proxy_url
            )
            if status == 200 and raw_bytes:
                data = json.loads(raw_bytes.decode("utf-8", errors="ignore"))
                parsed = isinstance(data.get("items"), list)
                if parsed:
                    if search_query and (data.get("pages", 0) > 1 or len(data["items"]) > 6):
                        complete = False
                        incomplete_reason = "HeadHunter вернул первую страницу поиска вакансий"
                    for vacancy in data["items"][:6]:
                        employer = (vacancy.get("employer") or {}).get("name") or ""
                        snippet = vacancy.get("snippet") or {}
                        duties = BeautifulSoup(snippet.get("responsibility") or "", "html.parser").get_text(" ", strip=True)
                        requirements = BeautifulSoup(snippet.get("requirement") or "", "html.parser").get_text(" ", strip=True)
                        items.append({
                            "document_id": vacancy.get("id"), "url": vacancy.get("alternate_url"),
                            "published_at": vacancy.get("published_at"), "author_id": employer,
                            "text": post_text(post_text(vacancy.get("name") or "", employer), post_text(duties, requirements)),
                        })

            if status in (401, 403) and "Authorization" not in headers and urlsplit(resource.url_or_id).hostname == "api.hh.ru":
                # Публичные карточки вакансий — отдельный допустимый источник при отклонении анонимного API.
                api_status = status
                page_status, page_body = await download(
                    "https://hh.ru/search/vacancy", params={"text": text_filter, "order_by": "publication_time"},
                    use_304=False, proxy_url=proxy_url, max_bytes=300_000,
                )
                if page_status == 200 and page_body:
                    items = cls.parse_html_items(page_body, "https://hh.ru", {
                        "item_selector": 'a[data-qa="serp-item__title"][href*="/vacancy/"]', "min_text_length": 8,
                    })[:6]
                    if items:
                        if not complete or any(not item.get("published_at") for item in items):
                            complete = False
                            incomplete_reason = f"API HeadHunter: HTTP {api_status}. Публичный список не подтверждает полноту обхода"
                        status, raw_bytes, parsed = page_status, page_body, True

        elif ctype == "wb_mpstats":
            q = search_query or cfg.get("default_query")
            address = urlsplit(resource.url_or_id)
            if not q and address.hostname in {"www.wildberries.ru", "wildberries.ru"}:
                q = next(iter(parse_qs(address.query).get("search", ())), None)
            if not isinstance(q, str) or not q.strip():
                raise ConnectorFailure("Публичный каталог WB: укажите поисковый запрос источника")
            wb_url = "https://search.wb.ru/exactmatch/ru/common/v7/search"
            status, raw_bytes = await download(
                wb_url,
                params={"ab_testing": "false", "appType": 1, "curr": "rub", "dest": -1257786,
                        "query": q, "resultset": "catalog", "sort": "Newly"},
                use_304=(search_query is None), proxy_url=proxy_url,
            )
            if status == 200 and raw_bytes:
                data = json.loads(raw_bytes)
                products = data.get("products", (data.get("data") or {}).get("products"))
                parsed = isinstance(products, list)
                if parsed:
                    if search_query and (len(products) > 8 or (data.get("total") or 0) > len(products)):
                        complete = False
                        incomplete_reason = "Wildberries: проверена только часть результатов каталога"
                    items = [{
                        "document_id": p["id"], "author_id": p.get("brand"),
                        "url": f"https://www.wildberries.ru/catalog/{p['id']}/detail.aspx",
                        "text": post_text(p["name"], p.get("brand") or ""),
                        "context_only": True,
                    } for p in products[:8] if isinstance(p, dict) and p.get("id") and p.get("name")]

        elif ctype == "youtube_comments":
            credential = await cls.get_credentials(db, "youtube_api")
            api_key = (credential.api_key_or_token if credential else "") or os.getenv("YOUTUBE_API_KEY", "")
            if not api_key.strip():
                raise ConnectorFailure("YouTube: нужен ключ Data API для чтения публичных комментариев")
            address = urlsplit(resource.url_or_id)
            channel = re.fullmatch(r"/channel/(UC[\w-]{22})/?", address.path, flags=re.ASCII)
            if address.hostname not in ("youtube.com", "www.youtube.com") or not channel:
                raise ConnectorFailure("YouTube: укажите публичный URL /channel/UC…")
            params = {"part": "snippet,replies", "allThreadsRelatedToChannelId": channel[1], "order": "time",
                      "textFormat": "plainText", "maxResults": 16}
            # Request only the fields used for evidence. Embedded replies may be incomplete.
            params["fields"] = "items(snippet(videoId,totalReplyCount,topLevelComment(id,snippet(textDisplay,publishedAt,authorChannelId))),replies(comments(id,snippet(textDisplay,publishedAt,authorChannelId))))"
            if search_query:
                params["searchTerms"] = search_query
            status, raw_bytes = await download("https://youtube.googleapis.com/youtube/v3/commentThreads", params=params,
                                               extra_headers={"X-Goog-Api-Key": api_key.strip()}, use_304=not search_query,
                                               proxy_url=proxy_url, max_bytes=cls.response_limit(cfg))
            if status == 200 and raw_bytes:
                rows = json.loads(raw_bytes).get("items")
                if isinstance(rows, list):
                    parsed = True
                    comments, complete_comments = cls.youtube_comments(rows)
                    items, continuation = comments[:8], comments[8:32]
                    # Ordered by parent thread creation. New replies to older threads can be missing
                    # even when every embedded reply for the returned threads was included.
                    complete = False
                    if not complete_comments:
                        incomplete_reason = "YouTube вернул только часть ответов на комментарии"
                    else:
                        incomplete_reason = "YouTube: срез свежих обсуждений не подтверждает охват новых ответов в старых ветках"

        elif ctype == "telegram_web":
            status, raw_bytes = await download(
                resource.url_or_id, params={"q": search_query} if search_query else None,
                use_304=(search_query is None), proxy_url=proxy_url, max_bytes=cls.response_limit(cfg),
            )
            if status == 200 and raw_bytes:
                soup = BeautifulSoup(raw_bytes.decode("utf-8", errors="ignore"), "html.parser")
                messages = soup.select(".tgme_widget_message")
                parsed = bool(messages or (search_query and soup.select_one(".tgme_channel_history")))
                posts = [message for message in messages if "service_message" not in message.get("class", ())]
                latest = posts[-8:]
                if search_query and (len(posts) > len(latest) or soup.select_one(".tme_messages_more")):
                    complete = False
                    incomplete_reason = "Telegram: проверена только часть результатов поиска"
                for msg in reversed(latest):
                    text_element = msg.select_one(".tgme_widget_message_text:not(.js-message_reply_text)")
                    media = telegram_media(resource.url_or_id, msg)
                    body = text_element.get_text(" ", strip=True)[:500] if text_element else ""
                    if not body and not media:
                        incomplete_reason = incomplete_reason or "Telegram не отдаёт содержимое части публикаций"
                        continue
                    post = msg.get("data-post") or ""
                    stamp = msg.select_one("time[datetime]")
                    items.append({
                        "document_id": post or None, "author_id": post.partition("/")[0] or None,
                        "url": f"https://t.me/{post}" if post else None,
                        "published_at": stamp["datetime"] if stamp else None,
                        "is_derived": msg.select_one(".tgme_widget_message_forwarded_from") is not None,
                        "text": body,
                        "media": media,
                    })
                complete = complete and len(items) == len(latest)

        elif ctype == "json_api" and cfg.get("format") == "pubmed":
            return await cls.fetch_pubmed(resource, cfg, proxy_url)

        elif ctype == "json_api":
            url = resource.url_or_id
            parsed_url = urlsplit(url)
            reddit_listing = (
                parsed_url.hostname in {"reddit.com", "www.reddit.com", "oauth.reddit.com"}
                and re.fullmatch(r"/r/[A-Za-z0-9_]+/(?:new|comments)(?:[.]json)?/?", parsed_url.path)
            )
            headers = {}
            parameters = None
            if reddit_listing:
                user_agent = cfg.get("user_agent") or os.getenv("REDDIT_USER_AGENT")
                if not user_agent:
                    raise ConnectorFailure("Reddit: требуется одобренный OAuth-доступ и User-Agent приложения")
                token = await cls.reddit_token(db, user_agent, proxy_url)
                headers = {"Authorization": f"Bearer {token}", "User-Agent": user_agent}
                url = urlunsplit(("https", "oauth.reddit.com", parsed_url.path.rstrip("/").removesuffix(".json"), "", ""))
                parameters = {"limit": 6, "raw_json": 1}
            if parsed_url.hostname in {"2ch.hk", "2ch.su"}:
                url = url.replace("catalog.json", "index.json").replace("threads.json", "index.json")

            status, raw_bytes = await download(
                url, params=parameters, extra_headers=headers, use_304=True, proxy_url=proxy_url,
            )
            if reddit_listing and status == 401:
                if cls._reddit_token and cls._reddit_token[1] == token:
                    cls._reddit_token = None
                raise ConnectorFailure("Reddit: токен OAuth отклонён или истёк")
            if status == 200 and raw_bytes:
                try:
                    data = json.loads(raw_bytes.decode("utf-8", errors="ignore"))
                except (UnicodeError, json.JSONDecodeError):
                    data = {}

                if cfg.get("format") == "lemmy_comments":
                    comments = data.get("comments") if isinstance(data, dict) else None
                    community = cfg.get("community")
                    if community and isinstance(comments, list):
                        items = cls.lemmy_comments(comments, community)
                        parsed = bool(items) or not comments
                        complete = complete and len(items) == len(comments)
                elif isinstance(data, dict) and "data" in data and "children" in data["data"]:
                    parsed = True
                    for post in data["data"]["children"][:6]:
                        pd = post.get("data", {})
                        items.append({
                            "document_id": pd.get("id"), "author_id": pd.get("author"),
                            "url": "https://www.reddit.com" + pd["permalink"] if pd.get("permalink") else None,
                            "published_at": datetime.fromtimestamp(pd["created_utc"], timezone.utc) if pd.get("created_utc") else None,
                            "is_derived": bool(pd.get("crosspost_parent")),
                            "text": (pd.get("body") or "")[:500] if post.get("kind") == "t1" else
                            post_text(pd.get("title") or "", (pd.get("selftext") or "")[:360]),
                        })
                elif isinstance(data, dict) and "threads" in data:
                    parsed = True
                    items, all_visible = cls.imageboard_posts(data, url)
                    complete = complete and all_visible

        elif ctype == "rss_feed":
            user_agent = cfg.get("user_agent")
            headers = {"User-Agent": user_agent} if user_agent else None
            status, raw_bytes = await download(resource.url_or_id, use_304=True, proxy_url=proxy_url,
                                               extra_headers=headers, max_bytes=cls.response_limit(cfg))
            if status == 200 and raw_bytes:
                feed = feedparser.parse(raw_bytes)
                complete = complete and not feed.bozo
                chronological = cls.feed_is_ordered(feed.entries)
                parsed = bool(feed.version and not feed.bozo) or bool(feed.entries)
                limit = cls.MAX_RSS_RECOVERY_ITEMS if complete and chronological else 8
                for entry in feed.entries[:limit]:
                    summary = BeautifulSoup(entry.get("summary", ""), "html.parser").get_text(" ", strip=True)
                    fields = cls.feed_fields(entry)
                    if cfg.get("independent_source") == "mastodon" and not fields["author_id"] and fields["url"]:
                        link = urlsplit(fields["url"])
                        account = re.fullmatch(r"/@([^/]+)/[^/]+/?", link.path)
                        if account and link.hostname:
                            fields["author_id"] = f"{account[1]}@{link.hostname}"
                    items.append({
                        **fields, "has_media": bool(entry.get("media_content") or entry.get("yt_videoid")),
                        "media": feed_media(resource.url_or_id, entry),
                        "text": post_text(entry.get("title", ""), summary)[:480],
                    })
                items, continuation = items[:8], items[8:]

        elif ctype == "html_scraper":
            status, raw_bytes = await download(
                resource.url_or_id, use_304=True, proxy_url=proxy_url, max_bytes=cls.response_limit(cfg),
            )
            if status == 200 and raw_bytes:
                items = cls.parse_html_items(raw_bytes, resource.url_or_id, cfg)
                parsed = bool(items)

        if status == 304 and scope in cls._items_cache:
            items = cls._items_cache[scope][1]
            complete = getattr(items, "complete", True)
            chronological = getattr(items, "chronological", True)
            continuation = getattr(items, "continuation", ())
            incomplete_reason = getattr(items, "incomplete_reason", None)
            parsed = True
        if not parsed:
            # A response without interpretable entries is not an observed zero.
            label = "Публичный поиск WB" if ctype == "wb_mpstats" else ctype
            raise ConnectorFailure(f"{label}: {connector_error(status, raw_bytes)}")

        result = SourceBatch(items, complete=complete, chronological=chronological, continuation=continuation,
                             incomplete_reason=incomplete_reason)
        if not search_query:
            cls._items_cache[scope] = (now, result)
            cls._http_validators.update(validators)
        return result

    @staticmethod
    def youtube_comments(rows: list) -> tuple[list[dict], bool]:
        items = {}
        complete = True
        for row in rows:
            snippet = row.get("snippet") or {}
            video = snippet.get("videoId") or ""
            replies = (row.get("replies") or {}).get("comments") or []
            if len(replies) < (snippet.get("totalReplyCount") or 0):
                complete = False
            for entry in [snippet.get("topLevelComment") or {}, *replies]:
                body = entry.get("snippet") or {}
                code, text, published = entry.get("id"), body.get("textDisplay"), body.get("publishedAt")
                if not code or not text or not published or not re.fullmatch(r"[A-Za-z0-9_-]{11}", video):
                    complete = False
                    continue
                items[code] = {"document_id": code, "url": f"https://www.youtube.com/watch?v={video}&lc={code}",
                               "author_id": (body.get("authorChannelId") or {}).get("value"),
                               "text": text[:500], "published_at": published}
        return sorted(items.values(), key=lambda item: item["published_at"], reverse=True), complete

    @staticmethod
    def lemmy_comments(comments: list, community: str) -> list[dict]:
        items = []
        for row in comments[:8]:
            if not isinstance(row, dict) or (row.get("community") or {}).get("name") != community:
                continue
            comment = row.get("comment") or {}
            url = comment.get("ap_id") or ""
            link = urlsplit(url)
            text = " ".join(line.strip() for line in (comment.get("content") or "").splitlines()
                            if not line.lstrip().startswith(">")).strip()[:500]
            if not text or not link.hostname or link.scheme != "https" or comment.get("deleted") or comment.get("removed"):
                continue
            author = row.get("creator") or {}
            items.append({
                "document_id": url, "url": url, "author_id": author.get("actor_id"),
                "published_at": comment.get("published"), "text": text,
            })
        return items

    @staticmethod
    def imageboard_posts(data: dict, url: str) -> tuple[list[dict], bool]:
        parsed_url = urlsplit(url)
        default_board = parsed_url.path.strip("/").split("/")[0]
        complete = len(data.get("pages") or []) <= 1
        items = []
        seen = set()
        for thread in data["threads"]:
            posts = thread.get("posts") or [thread]
            head = str(thread.get("thread_num") or posts[0].get("num") or "")
            reported_replies = thread.get("posts_count")
            if isinstance(reported_replies, int) and reported_replies > len(posts) - 1:
                complete = False
            for post in posts:
                number = str(post.get("num") or "")
                board = post.get("board") or default_board
                resolves = (
                    parsed_url.hostname in {"2ch.hk", "2ch.su"} and isinstance(board, str)
                    and re.fullmatch(r"[a-z0-9]+", board) and number.isdigit() and head.isdigit()
                )
                if number in seen:
                    continue
                seen.add(number)
                comment = BeautifulSoup(post.get("comment") or "", "html.parser").get_text(" ", strip=True)
                publication = post_text(post.get("subject") or "", comment)[:500]
                assets = []
                for attachment in post.get("files") or ():
                    if isinstance(attachment, dict):
                        asset = media_ref(url, attachment.get("path"))
                        assets.append(asset)
                        if asset and asset["kind"] == "video":
                            assets.append(media_ref(url, attachment.get("thumbnail"), "video_preview"))
                media = first_media_candidates(assets)
                if not publication and (not media or not resolves):
                    complete = False
                    continue
                stamp = post.get("timestamp")
                path = f"/{board}/res/{head}.html" + (f"#{number}" if number != head else "")
                items.append(({
                    "document_id": number or None, "author_id": post.get("name"),
                    "url": urljoin(url, path) if resolves else None, "has_media": bool(post.get("files")),
                    "media": media,
                    "published_at": datetime.fromtimestamp(stamp, timezone.utc) if type(stamp) is int and 0 < stamp < 4_000_000_000 else None,
                    "text": publication,
                }, number == head))
        items.sort(key=lambda entry: (entry[0]["published_at"] is not None, entry[0]["published_at"]), reverse=True)
        latest = items[:8]
        kinds = {is_topic for _, is_topic in latest}
        additional = next((entry for entry in items[8:] if entry[1] not in kinds), None)
        if additional is not None:
            latest[-1] = additional
            complete = False
        return [item for item, _ in latest], complete

    @staticmethod
    def parse_html_items(raw: bytes, base_url: str, config: dict) -> list[dict]:
        soup = BeautifulSoup(raw, "html.parser")
        item_selector = config.get("item_selector", "article, .item, .news-item, .comment_text")
        link_selector = config.get("link_selector", "a[href]")
        text_selector = config.get("text_selector")
        text_selectors = config.get("text_selectors")
        epoch_selector = config.get("epoch_selector")
        minimum = max(1, min(int(config.get("min_text_length", 46)), 500))
        items = []
        seen = set()
        for element in soup.select(item_selector):
            if text_selectors:
                body = ""
                for selector in text_selectors:
                    fragment = element.select_one(selector)
                    if fragment is not None:
                        body = post_text(body, fragment.get_text(" ", strip=True))
            else:
                node = element.select_one(text_selector) if text_selector else element
                if node is None:
                    continue
                body = " ".join(node.stripped_strings)
            body = body[:500]
            if len(body) < minimum:
                continue
            link = element if element.has_attr("href") else element.select_one(link_selector)
            href = link.get("href") if link is not None else None
            url = urljoin(base_url, href) if href else None
            if url and urlsplit(url).scheme not in ("http", "https"):
                continue
            key = url or body
            if key in seen:
                continue
            seen.add(key)
            time_element = element.select_one("time[datetime]")
            published = time_element["datetime"] if time_element else None
            if published is None:
                schema_date = element.select_one('[itemprop="datePublished"][content]')
                if schema_date is not None:
                    published = schema_date["content"]
            precise = bool(published and re.search(r"T\d{2}:\d{2}| \d{2}:\d{2}", published))
            if published is None and epoch_selector:
                timestamp_element = element.select_one(epoch_selector)
                epoch = timestamp_element.get("data-ts", "") if timestamp_element is not None else ""
                if epoch.isascii() and epoch.isdecimal() and len(epoch) <= 10:
                    published = datetime.fromtimestamp(int(epoch), timezone.utc).isoformat()
                    precise = True
            if published is None and config.get("date_selector"):
                date_element = element.select_one(config["date_selector"])
                if date_element is not None:
                    try:
                        date_text = date_element.get_text(" ", strip=True)
                        date_format = config["date_format"]
                        if config.get("date_language") == "ru":
                            months = "января февраля марта апреля мая июня июля августа сентября октября ноября декабря".split()
                            for number, month in enumerate(months, 1):
                                date_text = re.sub(rf"\b{month}\b", str(number), date_text, flags=re.IGNORECASE)
                        published = datetime.strptime(date_text, date_format).replace(tzinfo=timezone.utc).isoformat()
                        precise = "%H" in date_format or "%I" in date_format
                    except ValueError:
                        pass
            items.append({"text": body, "url": url, "published_at": published, "published_time_known": precise})
            if len(items) == 8:
                break
        return items

    @classmethod
    async def fetch_pubmed(cls, resource: Resource, config: dict, proxy_url: str) -> list[dict]:
        base_url = resource.url_or_id.rstrip("/")
        query = config.get("search_text")
        if not query:
            raise ConnectorFailure("PubMed: требуется поисковый запрос search_text")
        shared = {"db": "pubmed", "retmode": "json"}
        status, raw = await cls.fetch_raw_capped(
            f"{base_url}/esearch.fcgi", params={**shared, "term": query, "sort": "pub date", "retmax": 8},
            use_304=False, proxy_url=proxy_url,
        )
        if status != 200:
            raise ConnectorFailure(f"PubMed ESearch: HTTP {status}")
        ids = (json.loads(raw).get("esearchresult") or {}).get("idlist")
        if not isinstance(ids, list):
            raise ConnectorFailure("PubMed ESearch: нет списка публикаций")
        if not ids:
            return []

        status, raw = await cls.fetch_raw_capped(
            f"{base_url}/esummary.fcgi", params={**shared, "id": ",".join(ids)},
            use_304=False, proxy_url=proxy_url,
        )
        if status != 200:
            raise ConnectorFailure(f"PubMed ESummary: HTTP {status}")
        summaries = json.loads(raw).get("result") or {}
        items = []
        for uid in ids:
            summary = summaries.get(uid) or {}
            title = summary.get("title")
            if not title:
                raise ConnectorFailure("PubMed ESummary: отсутствует описание публикации")
            stamp = None
            for value in (summary.get("epubdate"), summary.get("pubdate")):
                if value:
                    try:
                        stamp = datetime.strptime(value, "%Y %b %d").replace(tzinfo=timezone.utc)
                        break
                    except ValueError:
                        continue
            items.append({
                "document_id": uid, "url": f"https://pubmed.ncbi.nlm.nih.gov/{uid}/",
                "author_id": summary.get("sortfirstauthor"), "published_at": stamp, "published_time_known": False,
                "text": title,
            })
        return items

    @staticmethod
    def feed_is_ordered(entries) -> bool:
        dates = [entry.get("published_parsed") for entry in entries]
        return all(dates) and all(earlier >= later for earlier, later in zip(dates, dates[1:]))

    @staticmethod
    def feed_fields(entry) -> dict:
        stamp = entry.get("published_parsed") or entry.get("updated_parsed")
        origin = (entry.get("source") or {}).get("href")
        publication = entry.get("link")
        return {
            "document_id": entry.get("id") or entry.get("link"), "url": entry.get("link"),
            "author_id": entry.get("author"),
            "is_derived": bool(origin and source_host(origin) and source_host(origin) != source_host(publication or "")),
            "published_at": datetime(*stamp[:6], tzinfo=timezone.utc) if stamp else None,
            "published_time_known": bool(entry.get("published_parsed") and re.search(r"\d{1,2}:\d{2}", entry.get("published") or "")),
        }


class ConnectorFailure(RuntimeError):
    """A source response could not be verified as a successful read."""
