import time
import json
import re
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from urllib.parse import urljoin, urlsplit, urlunsplit

import httpx
import feedparser
from bs4 import BeautifulSoup
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from app.models import Resource, ConnectorCredential


class ResourceConnectorEngine:
    _client: httpx.AsyncClient | None = None
    _current_proxy: str = ""
    _http_validators: dict[str, dict] = {}
    _items_cache: dict[int, tuple[float, list[dict]]] = {}
    _retry_at: dict[str, float] = {}

    MAX_RESPONSE_BYTES = 180_000
    CACHE_TTL_SECONDS = 1500
    MAX_CACHE_KEYS = 250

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

    @classmethod
    def search_block_cache(cls, resources: list[Resource], keywords: list[str]) -> list[tuple[Resource, list[dict]]]:
        matches = []
        for resource in resources:
            cached_at, items = cls._items_cache.get(resource.id, (0, []))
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
    async def fetch_raw_capped(cls, url: str, params: dict = None, extra_headers: dict = None, use_304: bool = True, proxy_url: str = "", max_bytes: int | None = None) -> tuple[int, bytes]:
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

        cache_key = f"{url}?{json.dumps(params, sort_keys=True)}" if params else url
        if use_304 and cache_key in cls._http_validators:
            v = cls._http_validators[cache_key]
            if v.get("etag"):
                req_headers["If-None-Match"] = v["etag"]
            if v.get("last_modified"):
                req_headers["If-Modified-Since"] = v["last_modified"]

        async with client.stream("GET", url, params=params, headers=req_headers) as resp:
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
                return resp.status_code, b""

            if use_304:
                etag = resp.headers.get("ETag")
                lm = resp.headers.get("Last-Modified")
                if etag or lm:
                    cls._http_validators[cache_key] = {"etag": etag, "last_modified": lm}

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
    async def fetch(cls, db: AsyncSession, resource: Resource, search_query: str = None) -> list[dict]:
        now = time.time()
        if len(cls._items_cache) > cls.MAX_CACHE_KEYS:
            cls._items_cache = {k: v for k, v in cls._items_cache.items() if (now - v[0]) < cls.CACHE_TTL_SECONDS}
            cls._http_validators.clear()

        ctype = resource.connector_type
        # Для статических лент при наличии свежего кеша проверяем кеш; для поисковых API (hh_vacancies, wb_mpstats, telegram_web) при search_query делаем живой запрос!
        if resource.id in cls._items_cache and not (search_query and ctype in ("hh_vacancies", "wb_mpstats", "telegram_web")):
            cached_time, cached_items = cls._items_cache[resource.id]
            if (now - cached_time) < cls.CACHE_TTL_SECONDS:
                if search_query:
                    return [i for i in cached_items if cls.matches_phrase(i["text"], [search_query])]
                return cached_items

        proxy_cred = await cls.get_credentials(db, "proxies")
        proxy_url = proxy_cred.api_key_or_token.strip() if (proxy_cred and proxy_cred.api_key_or_token) else ""
        cfg = resource.connector_config or {}
        items = []
        status = None
        parsed = False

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
            status, raw_bytes = await cls.fetch_raw_capped(
                resource.url_or_id,
                params={"text": text_filter, "per_page": 6, "order_by": "publication_time"},
                extra_headers=headers,
                use_304=(search_query is None),
                proxy_url=proxy_url
            )
            if status == 200 and raw_bytes:
                data = json.loads(raw_bytes.decode("utf-8", errors="ignore"))
                parsed = isinstance(data.get("items"), list)
                items = [{
                    "document_id": v.get("id"), "url": v.get("alternate_url"), "published_at": v.get("published_at"),
                    "author_id": (v.get("employer") or {}).get("name", ""),
                    "text": ". ".join(filter(None, (v.get("name"), (v.get("employer") or {}).get("name"), (v.get("snippet") or {}).get("requirement"))))
                } for v in data.get("items", [])[:6]]

        elif ctype == "wb_mpstats":
            cred = await cls.get_credentials(db, "wb_mpstats")
            if cred and cred.api_key_or_token and not search_query and urlsplit(resource.url_or_id).hostname == "mpstats.io":
                status, raw_bytes = await cls.fetch_raw_capped(resource.url_or_id, extra_headers={"X-Mpstats-TOKEN": cred.api_key_or_token}, proxy_url=proxy_url)
                if status == 200 and raw_bytes:
                    data = json.loads(raw_bytes.decode("utf-8", errors="ignore"))
                    if isinstance(data, dict):
                        data = data.get("data")
                    parsed = isinstance(data, list)
                    if parsed:
                        items = [{"text": str(item)} for item in data[:8] if isinstance(item, dict)]
            else:
                q = search_query or cfg.get("default_query", "напиток клетчатка протеин снек")
                wb_url = "https://search.wb.ru/exactmatch/ru/common/v7/search"
                status, raw_bytes = await cls.fetch_raw_capped(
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
                        items = [{
                            "document_id": p.get("id"), "author_id": p.get("brand"),
                            "url": f"https://www.wildberries.ru/catalog/{p['id']}/detail.aspx" if p.get("id") else None,
                            "text": f"Товар WB: {p.get('name')} | Бренд: {p.get('brand')}",
                        } for p in products[:8]]

        elif ctype == "telegram_web":
            status, raw_bytes = await cls.fetch_raw_capped(
                resource.url_or_id, params={"q": search_query} if search_query else None,
                use_304=(search_query is None), proxy_url=proxy_url,
            )
            if status == 200 and raw_bytes:
                soup = BeautifulSoup(raw_bytes.decode("utf-8", errors="ignore"), "html.parser")
                messages = soup.select(".tgme_widget_message")
                parsed = bool(messages or (search_query and soup.select_one(".tgme_channel_history")))
                for msg in messages[-8:]:
                    text_element = msg.select_one(".tgme_widget_message_text")
                    if not text_element:
                        continue
                    post = msg.get("data-post") or ""
                    stamp = msg.select_one("time[datetime]")
                    items.append({
                        "document_id": post or None, "author_id": post.partition("/")[0] or None,
                        "url": f"https://t.me/{post}" if post else None,
                        "published_at": stamp["datetime"] if stamp else None,
                        "text": text_element.get_text(" ", strip=True)[:500],
                    })

        elif ctype == "json_api" and cfg.get("format") == "pubmed":
            return await cls.fetch_pubmed(resource, cfg, proxy_url)

        elif ctype == "json_api":
            url = resource.url_or_id
            parsed_url = urlsplit(url)
            reddit_listing = (
                parsed_url.hostname in {"reddit.com", "www.reddit.com"}
                and re.fullmatch(r"/r/[A-Za-z0-9_]+/new[.]json/?", parsed_url.path)
            )
            headers = {}
            parameters = None
            if reddit_listing:
                headers["User-Agent"] = cfg.get("user_agent", "TrendSwarm/1.0 (https://github.com/Ir-sing/trend-swarm)")
                credential = await cls.get_credentials(db, "reddit_api")
                if credential and credential.api_key_or_token:
                    headers["Authorization"] = f"Bearer {credential.api_key_or_token.strip()}"
                    url = urlunsplit(("https", "oauth.reddit.com", parsed_url.path.rstrip("/").removesuffix(".json"), "", ""))
                    parameters = {"limit": 6, "raw_json": 1}
                elif not parsed_url.query:
                    parameters = {"limit": 6, "raw_json": 1}
            if parsed_url.hostname in {"2ch.hk", "2ch.su"}:
                url = url.replace("catalog.json", "index.json").replace("threads.json", "index.json")

            status, raw_bytes = await cls.fetch_raw_capped(
                url, params=parameters, extra_headers=headers, use_304=True, proxy_url=proxy_url,
            )
            if reddit_listing and "Authorization" not in headers and status == 403:
                rss_url = resource.url_or_id.split("?")[0].replace(".json", ".rss")
                r_status, r_bytes = await cls.fetch_raw_capped(rss_url, use_304=True, proxy_url=proxy_url)
                status = r_status
                if r_status == 200 and r_bytes:
                    feed = feedparser.parse(r_bytes)
                    parsed = bool(feed.version and not feed.bozo) or bool(feed.entries)
                    for e in feed.entries[:6]:
                        entry_soup = BeautifulSoup(e.get("summary", ""), "html.parser")
                        items.append({
                            **cls.feed_fields(e),
                            "text": f"{e.get('title', '')}. {entry_soup.get_text(' ', strip=True)[:380]}"
                        })
            elif status == 200 and raw_bytes:
                try:
                    data = json.loads(raw_bytes.decode("utf-8", errors="ignore"))
                except (UnicodeError, json.JSONDecodeError):
                    data = {}

                if isinstance(data, dict) and "data" in data and "children" in data["data"]:
                    parsed = True
                    for post in data["data"]["children"][:6]:
                        pd = post.get("data", {})
                        items.append({
                            "document_id": pd.get("id"), "author_id": pd.get("author"),
                            "url": "https://www.reddit.com" + pd["permalink"] if pd.get("permalink") else None,
                            "published_at": datetime.fromtimestamp(pd["created_utc"], timezone.utc) if pd.get("created_utc") else None,
                            "text": f"{pd.get('title', '')}. {pd.get('selftext', '')[:360]}"
                        })
                elif isinstance(data, dict) and "threads" in data:
                    parsed = True
                    for th in data["threads"][:8]:
                        op = th["posts"][0] if ("posts" in th and th["posts"]) else th
                        txt = BeautifulSoup(op.get("comment", ""), "html.parser").get_text(" ", strip=True)
                        files = op.get("files", [])
                        file_names = [f.get("fullname") or f.get("displayname") or "" for f in files if f.get("fullname") or f.get("displayname")]
                        media_desc = f"[Медиа: {', '.join(file_names[:2])}] " if file_names else ""
                        number = str(op.get("num") or "")
                        board = op.get("board") or urlsplit(url).path.strip("/").split("/")[0]
                        resolves_thread = (
                            urlsplit(url).hostname in {"2ch.hk", "2ch.su"}
                            and isinstance(board, str) and re.fullmatch(r"[a-z0-9]+", board) and number.isdigit()
                        )
                        stamp = op.get("timestamp")
                        items.append({
                            "document_id": number or None, "author_id": op.get("name"),
                            "url": urljoin(url, f"/{board}/res/{number}.html") if resolves_thread else None,
                            "published_at": datetime.fromtimestamp(stamp, timezone.utc) if type(stamp) is int and 0 < stamp < 4_000_000_000 else None,
                            "text": f"{media_desc}{op.get('subject', '')}: {txt[:360]}"
                        })

        elif ctype == "rss_feed":
            status, raw_bytes = await cls.fetch_raw_capped(resource.url_or_id, use_304=True, proxy_url=proxy_url)
            if status == 200 and raw_bytes:
                feed = feedparser.parse(raw_bytes)
                parsed = bool(feed.version and not feed.bozo) or bool(feed.entries)
                for entry in feed.entries[:8]:
                    summary = BeautifulSoup(entry.get("summary", ""), "html.parser").get_text(" ", strip=True)
                    items.append({**cls.feed_fields(entry), "text": f"{entry.get('title', '')}. {summary}"[:480]})

        elif ctype == "html_scraper":
            max_bytes = min(900_000, max(cls.MAX_RESPONSE_BYTES, int(cfg.get("max_response_bytes", cls.MAX_RESPONSE_BYTES))))
            status, raw_bytes = await cls.fetch_raw_capped(
                resource.url_or_id, use_304=True, proxy_url=proxy_url, max_bytes=max_bytes,
            )
            if status == 200 and raw_bytes:
                items = cls.parse_html_items(raw_bytes, resource.url_or_id, cfg)
                parsed = bool(items)

        if status == 304 and resource.id in cls._items_cache:
            items = cls._items_cache[resource.id][1]
            parsed = True
        if not parsed:
            # A response without interpretable entries is not an observed zero.
            cls._http_validators.clear()
            raise ConnectorFailure(f"{ctype}: HTTP {status or '—'}, ответ не прочитан")

        if not search_query:
            cls._items_cache[resource.id] = (now, items)
        return items

    @staticmethod
    def parse_html_items(raw: bytes, base_url: str, config: dict) -> list[dict]:
        soup = BeautifulSoup(raw, "html.parser")
        item_selector = config.get("item_selector", "article, .item, .news-item, .comment_text")
        link_selector = config.get("link_selector", "a[href]")
        text_selector = config.get("text_selector")
        minimum = max(1, min(int(config.get("min_text_length", 46)), 500))
        items = []
        seen = set()
        for element in soup.select(item_selector):
            node = element.select_one(text_selector) if text_selector else element
            if node is None:
                continue
            body = " ".join(node.stripped_strings)[:500]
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
            if published is None and config.get("date_selector"):
                date_element = element.select_one(config["date_selector"])
                if date_element is not None:
                    try:
                        published = datetime.strptime(
                            date_element.get_text(strip=True), config["date_format"]
                        ).replace(tzinfo=timezone.utc).isoformat()
                    except ValueError:
                        pass
            items.append({"text": body, "url": url, "published_at": published})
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
                "author_id": summary.get("sortfirstauthor"), "published_at": stamp,
                "text": title,
            })
        return items

    @staticmethod
    def feed_fields(entry) -> dict:
        stamp = entry.get("published_parsed") or entry.get("updated_parsed")
        return {
            "document_id": entry.get("id") or entry.get("link"), "url": entry.get("link"),
            "author_id": entry.get("author"),
            "published_at": datetime(*stamp[:6], tzinfo=timezone.utc) if stamp else None,
        }


class ConnectorFailure(RuntimeError):
    """A source response could not be verified as a successful read."""
