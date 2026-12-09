import asyncio
from base64 import b64encode
import os
import re
import json
import hashlib
import math
from collections import OrderedDict
from weakref import WeakKeyDictionary

import httpx

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from litellm import acompletion, aembedding
from app.models import AgentRoleConfig, ConnectorCredential
from app.usage import models as model_usage, model_tokens


def safe_parse_llm_json(raw_str: str) -> dict:
    if not raw_str:
        return {}
    cleaned = re.sub(r"^```(?:json)?\s*|\s*```$", "", raw_str.strip(), flags=re.IGNORECASE | re.MULTILINE)
    start = cleaned.find("{")
    end = cleaned.rfind("}")
    if start != -1 and end != -1 and end > start:
        cleaned = cleaned[start : end + 1]
    try:
        data = json.loads(cleaned)
        return data if isinstance(data, dict) else {}
    except (ValueError, TypeError):
        return {}


class DynamicModelRouter:
    _ollama_locks = WeakKeyDictionary()
    _embedding_cache = WeakKeyDictionary()

    @classmethod
    def _ollama_lock(cls, api_base: str) -> asyncio.Lock:
        locks = cls._ollama_locks.setdefault(asyncio.get_running_loop(), {})
        return locks.setdefault(api_base.rstrip("/"), asyncio.Lock())

    @staticmethod
    async def _resolve_connection(db: AsyncSession, cfg: AgentRoleConfig) -> tuple[str | None, str | None]:
        cred = (await db.execute(select(ConnectorCredential).where(ConnectorCredential.service_name == cfg.credential_service))).scalars().first()
        token_or_url = cred.api_key_or_token.strip() if (cred and cred.api_key_or_token) else ""

        api_base = cfg.api_base
        default_ollama = "http://host.docker.internal:11434"
        is_local = cfg.provider in {"ollama", "ollama_chat", "vllm", "openai_compatible"}
        api_key = None
        if token_or_url.startswith(("http://", "https://")):
            if is_local and not api_base:
                api_base = token_or_url
                if token_or_url == default_ollama:
                    api_base = os.getenv("LOCAL_LLM_URL") or token_or_url
        elif token_or_url:
            api_key = token_or_url
        if not api_base and is_local:
            env_name = {"media_inspector": "LOCAL_VISION_URL", "speech_transcriber": "LOCAL_AUDIO_URL"}.get(
                cfg.role_name, "LOCAL_LLM_URL",
            )
            api_base = os.getenv(env_name)
        if not api_base and cfg.provider in {"ollama", "ollama_chat"}:
            api_base = default_ollama
        return api_base, api_key

    @classmethod
    async def transcribe(cls, db: AsyncSession, audio: bytes) -> str:
        cfg = await db.get(AgentRoleConfig, "speech_transcriber")
        if cfg is None or cfg.provider != "openai_compatible":
            raise ModelUnavailable("Локальная модель распознавания речи не настроена")
        api_base, api_key = await cls._resolve_connection(db, cfg)
        if not api_base:
            raise ModelUnavailable("Локальная модель распознавания речи не настроена")
        async with httpx.AsyncClient(timeout=cfg.timeout_seconds or 30) as client:
            model_usage["speech_transcriber"]["requests"] += 1
            response = await client.post(
                f"{api_base.rstrip('/')}/audio/transcriptions",
                headers={"Authorization": f"Bearer {api_key}"} if api_key else None,
                files={"file": ("sample.wav", audio, "audio/wav")},
                data={"model": cfg.model_name, "response_format": "json"},
            )
            response.raise_for_status()
            body = response.json()
        if not isinstance(body, dict) or not isinstance(body.get("text"), str):
            raise ModelUnavailable("Локальная модель не вернула расшифровку")
        return " ".join(body["text"].split())[:700]

    @staticmethod
    def _model_name(cfg: AgentRoleConfig) -> str:
        provider = {"openai_compatible": "openai", "vllm": "openai", "ollama": "ollama_chat"}.get(
            cfg.provider, cfg.provider
        )
        model = cfg.model_name
        prefix, separator, name = model.partition("/")
        if separator and prefix in {cfg.provider, provider, "ollama", "ollama_chat"}:
            model = name
        return f"{provider}/{model}"

    @staticmethod
    def _embedding_identity(cfg: AgentRoleConfig, api_base: str | None) -> str:
        return hashlib.sha256(json.dumps([cfg.provider, cfg.model_name, api_base]).encode()).hexdigest()

    @classmethod
    async def embedding_identity(cls, db: AsyncSession) -> str | None:
        cfg = await db.get(AgentRoleConfig, "embedder")
        if cfg is None:
            return None
        api_base, _ = await cls._resolve_connection(db, cfg)
        return cls._embedding_identity(cfg, api_base)

    @classmethod
    async def get_semantic_embedding(cls, db: AsyncSession, text: str) -> tuple[str, list[float]]:
        identity, vectors = await cls.get_semantic_embeddings(db, [text])
        return identity, vectors[0]

    @classmethod
    async def get_semantic_embeddings(cls, db: AsyncSession, texts: list[str]) -> tuple[str, list[list[float]]]:
        cfg = await db.get(AgentRoleConfig, "embedder")
        inputs = [text.strip()[:1200] for text in texts]
        if not cfg or not inputs or not all(inputs):
            raise ModelUnavailable("Требуется настроенная модель эмбеддингов и непустой текст")
        api_base, api_key = await cls._resolve_connection(db, cfg)
        identity = cls._embedding_identity(cfg, api_base)
        cache = cls._embedding_cache.setdefault(asyncio.get_running_loop(), OrderedDict())
        keys = [hashlib.sha256(text.encode()).hexdigest() for text in inputs]
        cached = {}
        missing = {}
        for key, value in zip(keys, inputs, strict=True):
            vector = cache.get((identity, key))
            if vector is None:
                missing.setdefault(key, value)
            else:
                cache.move_to_end((identity, key))
                cached[key] = vector
        model_usage["embedder"]["cached_or_duplicate_inputs"] += len(inputs) - len(missing)
        if not missing:
            return identity, [list(cached[key]) for key in keys]
        payload = list(missing.values())
        timeout = cfg.timeout_seconds or 90.0
        try:
            if cfg.provider in {"ollama", "ollama_chat"}:
                model = cls._model_name(cfg).split("/", 1)[1]
                headers = {"Authorization": f"Bearer {api_key}"} if api_key else None
                async with cls._ollama_lock(api_base), httpx.AsyncClient(timeout=timeout) as client:
                    model_usage["embedder"]["requests"] += 1
                    response = await client.post(
                        f"{api_base.rstrip('/')}/api/embed", headers=headers,
                        json={"model": model, "input": payload},
                    )
                    response.raise_for_status()
                    data = response.json()
                    model_tokens("embedder", data.get("prompt_eval_count"))
                    vectors = data["embeddings"]
            else:
                kwargs = {"model": cls._model_name(cfg), "input": payload, "timeout": timeout}
                if api_base:
                    kwargs["api_base"] = api_base
                if api_key:
                    kwargs["api_key"] = api_key
                elif cfg.provider in {"openai_compatible", "vllm"}:
                    kwargs["api_key"] = "local"
                model_usage["embedder"]["requests"] += 1
                response = await aembedding(**kwargs)
                model_tokens("embedder", getattr(getattr(response, "usage", None), "prompt_tokens", None))
                vectors = [entry["embedding"] for entry in sorted(response.data, key=lambda entry: entry.get("index", 0))]
            if len(vectors) != len(payload) or any(
                len(vector) != 1024 or not all(math.isfinite(value) for value in vector) or not any(vector)
                for vector in vectors
            ):
                raise ValueError("invalid embedding")
        except Exception as exc:
            raise ModelUnavailable(
                f"Эмбеддер {cfg.model_name}: нужен ненулевой вектор из 1024 чисел ({type(exc).__name__})"
            ) from exc
        for key, vector in zip(missing, vectors, strict=True):
            cached[key] = cache[(identity, key)] = tuple(vector)
            cache.move_to_end((identity, key))
        while len(cache) > 512:
            cache.popitem(last=False)
        return identity, [list(cached[key]) for key in keys]

    @classmethod
    async def ask_agent(
        cls,
        db: AsyncSession,
        role_name: str,
        user_payload: str,
        response_requirement: str = "",
        response_schema: dict | None = None,
        images: list[bytes] | None = None,
    ) -> dict:
        """
        Отправляет текст напрямую нейросети заданной роли (без отсечения по отдельным словам!).
        Принимает любой валидный JSON-ответ (включая решения Королевы {"boost_block": ...}).
        """
        cfg = (await db.execute(select(AgentRoleConfig).where(AgentRoleConfig.role_name == role_name))).scalars().first()
        if not cfg:
            return {"llm_online": False}

        api_base, api_key = await cls._resolve_connection(db, cfg)
        visual_description = role_name == "media_inspector" and bool(images)
        if visual_description and not api_base and cfg.provider in {"vllm", "openai_compatible"}:
            return {"llm_online": False, "error": "Зрительная модель не настроена"}
        if cfg.provider not in {"ollama", "ollama_chat", "vllm", "openai_compatible"} and not api_key:
            return {"llm_online": False}

        try:
            messages = [
                {"role": "system", "content": f"{cfg.system_prompt}\n{response_requirement}".strip()},
                {"role": "user", "content": user_payload}
            ]
            model = cls._model_name(cfg)
            max_tokens = {"trend_editor": 128, "trend_factcheck": 32, "media_inspector": 32}.get(role_name, 320)
            if response_requirement and role_name in {"dirty_scout", "vision_meme", "memory_analyst"}:
                max_tokens = 512
            if response_schema and role_name in {"dirty_scout", "vision_meme"}:
                max_tokens = 768
            timeout = cfg.timeout_seconds or 90.0
            if cfg.provider in {"ollama", "ollama_chat"}:
                if images:
                    messages[-1]["images"] = [b64encode(frame).decode("ascii") for frame in images]
                headers = {"Authorization": f"Bearer {api_key}"} if api_key else None
                request = {"model": model.split("/", 1)[1], "messages": messages, "stream": False,
                           "options": {"num_predict": max_tokens, "temperature": cfg.temperature}}
                if not visual_description:
                    request["format"] = response_schema or "json"
                async with cls._ollama_lock(api_base), httpx.AsyncClient(timeout=timeout) as client:
                    model_usage[role_name]["requests"] += 1
                    response = await client.post(
                        f"{api_base.rstrip('/')}/api/chat", headers=headers, json=request,
                    )
                    response.raise_for_status()
                    data = response.json()
                    model_tokens(role_name, data.get("prompt_eval_count"), data.get("eval_count"))
                    content = data["message"]["content"]
            else:
                if images:
                    messages[-1]["content"] = [*(
                        {"type": "image_url", "image_url": {"url": "data:image/jpeg;base64," + b64encode(frame).decode("ascii")}}
                        for frame in images
                    ), {"type": "text", "text": user_payload}]
                kwargs = {
                    "model": model, "messages": messages, "temperature": cfg.temperature,
                    "max_tokens": max_tokens, "timeout": timeout,
                }
                if visual_description:
                    kwargs["num_retries"] = 0
                else:
                    kwargs["response_format"] = {"type": "json_object"}
                if api_base:
                    kwargs["api_base"] = api_base
                if api_key:
                    kwargs["api_key"] = api_key
                elif cfg.provider in {"vllm", "openai_compatible"}:
                    kwargs["api_key"] = "local"
                model_usage[role_name]["requests"] += 1
                response = await acompletion(**kwargs)
                usage = getattr(response, "usage", None)
                model_tokens(role_name, getattr(usage, "prompt_tokens", None), getattr(usage, "completion_tokens", None))
                content = response.choices[0].message.content
            if visual_description:
                description = content.strip() if isinstance(content, str) else ""
                if not description:
                    return {"llm_online": False, "error": "Пустое описание изображения"}
                return {"llm_online": True, "description": "" if description.casefold().rstrip(".") == "none" else description}
            parsed = safe_parse_llm_json(content)
            if parsed:
                parsed["llm_online"] = True
                return parsed
            return {"llm_online": False, "error": "ответ модели не содержит JSON"}
        except httpx.HTTPStatusError as exc:
            return {"llm_online": False, "error": f"HTTP {exc.response.status_code}"}
        except Exception as e:
            return {"llm_online": False, "error": type(e).__name__}


class ModelUnavailable(RuntimeError):
    """The configured model could not produce usable data."""
