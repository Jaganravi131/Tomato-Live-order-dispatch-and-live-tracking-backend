"""Support agent: tool-call loop over Groq with a deterministic fallback.

The fallback runs the same tools and renders a template answer from real
database fields, so M7 works with no LLM available.
"""

import json
import logging

from sqlalchemy.ext.asyncio import AsyncSession

from app.services.ai_tools import (
    TOOL_NAMES,
    TOOL_SCHEMAS,
    Caller,
    ToolError,
    authorize_order,
    execute_tool,
    get_order,
    get_order_eta,
    get_order_timeline,
    list_my_orders,
)
from app.services.delay import build_timeline, classify_timeline
from app.services.groq import GroqUnavailable, chat_completion

logger = logging.getLogger("tomato.support")

MAX_ITERATIONS = 5

SYSTEM_PROMPT = (
    "You are the Tomato Live delivery support assistant. "
    "Answer ONLY from tool results. NEVER state a status, ETA, or amount you did not fetch "
    "with a tool. Never compute numbers yourself: quote the tool JSON verbatim. "
    "If the tools cannot answer the question, say you do not know and suggest what you can "
    "check. Keep answers short and factual."
)


def _parse_arguments(raw: str | None) -> dict:
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return {}
    return parsed if isinstance(parsed, dict) else {}


async def _run_tool(session: AsyncSession, caller: Caller, name: str, arguments: dict) -> dict:
    if name not in TOOL_NAMES:
        return {"error": "UNKNOWN_TOOL", "message": f"Tool {name} does not exist"}
    try:
        return await execute_tool(session, caller, name, arguments)
    except ToolError as exc:
        return {"error": exc.code, "message": exc.message}


WHY_LATE_TOKENS = (
    "late",
    "delay",
    "delayed",
    "slow",
    "taking long",
    "taking so long",
    "so long",
    "still not",
)


def _is_why_late(question: str) -> bool:
    lowered = question.lower()
    return any(token in lowered for token in WHY_LATE_TOKENS)


async def _fallback_answer(
    session: AsyncSession, caller: Caller, order_id: str | None, question: str = ""
) -> tuple[str, list[str], str | None]:
    tools_used: list[str] = []
    resolved_order_id = order_id
    if not resolved_order_id:
        listing = await list_my_orders(session, caller)
        tools_used.append("list_my_orders")
        orders = listing.get("orders") or []
        if not orders:
            return ("You have no orders on this account yet.", tools_used, None)
        resolved_order_id = orders[0]["id"]

    try:
        order = await get_order(session, caller, resolved_order_id)
    except ToolError:
        return (
            "I could not find that order in your account, so I cannot answer from data.",
            tools_used,
            None,
        )
    timeline = await get_order_timeline(session, caller, resolved_order_id)
    eta = await get_order_eta(session, caller, resolved_order_id)
    tools_used.extend(["get_order", "get_order_timeline", "get_order_eta"])

    events = timeline.get("events") or []
    last_event = events[-1] if events else None
    eta_payload = eta.get("eta") or {}
    parts = [
        f"Order {order['id']} is currently {order['status']}.",
        f"Payment status is {order['payment_status']}.",
        f"Order total is {order['total']} minor units.",
    ]
    if eta_payload:
        parts.append(
            f"Estimated arrival is {eta_payload.get('eta_seconds')} seconds away "
            f"({eta_payload.get('phase')})."
        )
    if last_event:
        parts.append(
            f"Last status change was {last_event.get('from_status')} to "
            f"{last_event.get('to_status')} at {last_event.get('at')}."
        )

    delay_reason: str | None
    if _is_why_late(question):
        try:
            order_row = await authorize_order(session, caller, resolved_order_id)
            timeline_data = await build_timeline(session, order_row)
            rule_reason, _ = classify_timeline(timeline_data)
        except Exception:
            logger.exception("pre-delivery delay classification failed")
            rule_reason = order.get("delay_reason") or "NONE"
        parts.append(f"Delay classification: {rule_reason}.")
        delay_reason = rule_reason
    else:
        if order.get("delay_reason"):
            parts.append(f"Recorded delay reason: {order['delay_reason']}.")
        delay_reason = order.get("delay_reason")

    return (" ".join(parts), tools_used, delay_reason)


async def answer_question(
    session: AsyncSession,
    caller: Caller,
    question: str,
    order_id: str | None = None,
) -> dict:
    tools_used: list[str] = []
    hint = f" The caller mentioned order_id={order_id}." if order_id else ""
    messages: list[dict] = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": question + hint},
    ]

    try:
        for _ in range(MAX_ITERATIONS):
            message = await chat_completion(messages, tools=TOOL_SCHEMAS, temperature=0.2)
            tool_calls = message.get("tool_calls") or []
            if not tool_calls:
                content = (message.get("content") or "").strip()
                if content and tools_used:
                    delay_reason = await _delay_reason_for(session, caller, order_id)
                    return _response(content, tools_used, delay_reason)
                break

            messages.append(
                {
                    "role": "assistant",
                    "content": message.get("content") or "",
                    "tool_calls": tool_calls,
                }
            )
            for call in tool_calls:
                function = call.get("function") or {}
                name = str(function.get("name") or "")
                arguments = _parse_arguments(function.get("arguments"))
                result = await _run_tool(session, caller, name, arguments)
                if name in TOOL_NAMES:
                    tools_used.append(name)
                messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": call.get("id") or name,
                        "content": json.dumps(result, default=str),
                    }
                )
    except GroqUnavailable as exc:
        logger.warning("support agent falling back: %s", exc)
    except Exception:
        logger.exception("support agent failed; using deterministic fallback")

    answer, fallback_tools, delay_reason = await _fallback_answer(
        session, caller, order_id, question
    )
    merged = list(dict.fromkeys(tools_used + fallback_tools))
    return _response(answer, merged, delay_reason)


async def _delay_reason_for(
    session: AsyncSession, caller: Caller, order_id: str | None
) -> str | None:
    if not order_id:
        return None
    try:
        order = await get_order(session, caller, order_id)
    except ToolError:
        return None
    return order.get("delay_reason")


def _response(answer: str, tools_used: list[str], delay_reason: str | None) -> dict:
    payload = {"answer": answer, "tools_used": tools_used}
    if delay_reason:
        payload["delay_reason"] = delay_reason
    return payload
