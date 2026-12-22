"""Thin Groq chat-completions client.

Only used for optional reasoning layers (support answers, delay confirmation).
Callers must always have a deterministic path when this module raises.
"""

import logging

import httpx

from app.core.config import get_settings

logger = logging.getLogger("tomato.groq")

GROQ_URL = "https://api.groq.com/openai/v1/chat/completions"
GROQ_MODEL = "llama-3.3-70b-versatile"
REQUEST_TIMEOUT_SECONDS = 12.0


class GroqUnavailable(Exception):
    """Raised when Groq is not configured, unreachable, or rate limited."""


async def chat_completion(
    messages: list[dict],
    *,
    tools: list[dict] | None = None,
    temperature: float = 0.2,
) -> dict:
    api_key = get_settings().groq_api_key
    if not api_key:
        raise GroqUnavailable("GROQ_API_KEY is not configured")

    payload: dict = {"model": GROQ_MODEL, "messages": messages, "temperature": temperature}
    if tools:
        payload["tools"] = tools
        payload["tool_choice"] = "auto"

    try:
        async with httpx.AsyncClient(timeout=REQUEST_TIMEOUT_SECONDS) as client:
            response = await client.post(
                GROQ_URL,
                json=payload,
                headers={"Authorization": f"Bearer {api_key}"},
            )
    except httpx.HTTPError as exc:
        raise GroqUnavailable(f"groq request failed: {exc}") from exc

    if response.status_code >= 400:
        raise GroqUnavailable(f"groq status {response.status_code}")

    try:
        body = response.json()
        return body["choices"][0]["message"]
    except (KeyError, IndexError, TypeError, ValueError) as exc:
        raise GroqUnavailable("groq response shape unexpected") from exc
