import os
import re
import json
import hashlib
import math

import httpx

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from litellm import acompletion, aembedding
from app.models import AgentRoleConfig, ConnectorCredential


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
            api_base = os.getenv("LOCAL_LLM_URL")
        if not api_base and cfg.provider in {"ollama", "ollama_chat"}:
            api_base = default_ollama
        return api_base, api_key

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
        cfg = await db.get(AgentRoleConfig, "embedder")
        clean_text = text.strip()
        if not cfg or not clean_text:
            raise ModelUnavailable("Требуется настроенная модель эмбеддингов и непустой текст")
        api_base, api_key = await cls._resolve_connection(db, cfg)
        identity = cls._embedding_identity(cfg, api_base)
        try:
            if cfg.provider in {"ollama", "ollama_chat"}:
                model = cls._model_name(cfg).split("/", 1)[1]
                headers = {"Authorization": f"Bearer {api_key}"} if api_key else None
                async with httpx.AsyncClient(timeout=12.0) as client:
                    response = await client.post(
                        f"{api_base.rstrip('/')}/api/embed", headers=headers,
                        json={"model": model, "input": [clean_text[:1200]]},
                    )
                    response.raise_for_status()
                    vector = response.json()["embeddings"][0]
            else:
                kwargs = {"model": cls._model_name(cfg), "input": [clean_text[:1200]], "timeout": 12.0}
                if api_base:
                    kwargs["api_base"] = api_base
                if api_key:
                    kwargs["api_key"] = api_key
                elif cfg.provider in {"openai_compatible", "vllm"}:
                    kwargs["api_key"] = "local"
                response = await aembedding(**kwargs)
                vector = response.data[0]["embedding"]
            if len(vector) != 1024 or not all(math.isfinite(value) for value in vector) or not any(vector):
                raise ValueError("invalid embedding")
        except Exception as exc:
            raise ModelUnavailable(
                f"Эмбеддер {cfg.model_name}: нужен ненулевой вектор из 1024 чисел ({type(exc).__name__})"
            ) from exc
        return identity, vector

    @classmethod
    async def ask_agent(
        cls,
        db: AsyncSession,
        role_name: str,
        user_payload: str,
        response_requirement: str = "",
        response_schema: dict | None = None,
    ) -> dict:
        """
        Отправляет текст напрямую нейросети заданной роли (без отсечения по отдельным словам!).
        Принимает любой валидный JSON-ответ (включая решения Королевы {"boost_block": ...}).
        """
        cfg = (await db.execute(select(AgentRoleConfig).where(AgentRoleConfig.role_name == role_name))).scalars().first()
        if not cfg:
            return {"llm_online": False}

        api_base, api_key = await cls._resolve_connection(db, cfg)
        if cfg.provider not in {"ollama", "ollama_chat", "vllm", "openai_compatible"} and not api_key:
            return {"llm_online": False}

        try:
            messages = [
                {"role": "system", "content": f"{cfg.system_prompt}\n{response_requirement}".strip()},
                {"role": "user", "content": user_payload}
            ]
            model = cls._model_name(cfg)
            max_tokens = 320
            if response_requirement and role_name in {"dirty_scout", "vision_meme", "memory_analyst"}:
                max_tokens = 512
            if response_schema and role_name in {"dirty_scout", "vision_meme"}:
                max_tokens = 768
            timeout = cfg.timeout_seconds or 90.0
            if cfg.provider in {"ollama", "ollama_chat"}:
                headers = {"Authorization": f"Bearer {api_key}"} if api_key else None
                async with httpx.AsyncClient(timeout=timeout) as client:
                    response = await client.post(
                        f"{api_base.rstrip('/')}/api/chat", headers=headers,
                        json={"model": model.split("/", 1)[1], "messages": messages, "format": response_schema or "json",
                              "stream": False, "options": {"num_predict": max_tokens, "temperature": cfg.temperature}},
                    )
                    response.raise_for_status()
                    content = response.json()["message"]["content"]
            else:
                kwargs = {
                    "model": model, "messages": messages, "temperature": cfg.temperature,
                    "max_tokens": max_tokens, "response_format": {"type": "json_object"}, "timeout": timeout,
                }
                if api_base:
                    kwargs["api_base"] = api_base
                if api_key:
                    kwargs["api_key"] = api_key
                elif cfg.provider in {"vllm", "openai_compatible"}:
                    kwargs["api_key"] = "local"
                response = await acompletion(**kwargs)
                content = response.choices[0].message.content
            parsed = safe_parse_llm_json(content)
            if parsed:
                parsed["llm_online"] = True
                return parsed
        except Exception as e:
            return {"llm_online": False, "error": type(e).__name__}

        return {"llm_online": False}


class ModelUnavailable(RuntimeError):
    """The configured model could not produce usable data."""
