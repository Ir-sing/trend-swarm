from collections import Counter, defaultdict
from contextlib import asynccontextmanager


models = defaultdict(Counter)
traffic = Counter()


def model_tokens(role: str, prompt, completion=None):
    for field, value in (("input_tokens", prompt), ("output_tokens", completion)):
        if type(value) is int and value >= 0:
            models[role][field] += value
            models[role][f"{field}_reported"] += 1


@asynccontextmanager
async def metered_stream(client, category: str, method: str, url: str, **kwargs):
    traffic[f"{category}_requests"] += 1
    async with client.stream(method, url, **kwargs) as response:
        try:
            if response.status_code == 304:
                traffic[f"{category}_not_modified"] += 1
            yield response
        finally:
            traffic[f"{category}_response_body_bytes"] += response.num_bytes_downloaded


def usage_snapshot():
    return {"scope": "process_since_start", "models": {role: dict(counts) for role, counts in models.items()},
            "source_traffic": dict(traffic)}
