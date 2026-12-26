"""OpenAI-compatible tool-calling LLM client with strict timeout and zero secret logging."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import httpx

logger = logging.getLogger(__name__)

ToolExecutor = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]]

_MAX_TOOL_ROUNDS = 4


async def run_tool_calling_chat(
    *,
    api_base_url: str,
    api_key: str,
    model: str,
    timeout_seconds: float,
    system_prompt: str,
    user_prompt: str,
    tools: list[dict[str, Any]],
    execute_tool: ToolExecutor,
    transport: httpx.AsyncBaseTransport | None = None,
) -> str | None:
    """Run a bounded tool-calling chat completion; return None on any error or timeout."""
    if not api_key:
        return None

    endpoint = f"{api_base_url.rstrip('/')}/chat/completions"
    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": system_prompt},
        {"role": "user", "content": user_prompt},
    ]
    allowed_names = {tool["function"]["name"] for tool in tools}

    async def _run() -> str | None:
        async with httpx.AsyncClient(timeout=timeout_seconds, transport=transport) as client:
            for _ in range(_MAX_TOOL_ROUNDS):
                resp = await client.post(
                    endpoint,
                    headers=headers,
                    json={
                        "model": model,
                        "messages": messages,
                        "tools": tools,
                        "tool_choice": "auto",
                        "temperature": 0.0,
                    },
                )
                if resp.status_code != 200:
                    logger.warning(
                        "LLM API returned non-200 status",
                        extra={"status_code": resp.status_code},
                    )
                    return None

                data = resp.json()
                choices = data.get("choices")
                if not isinstance(choices, list) or not choices:
                    return None
                message = choices[0].get("message")
                if not isinstance(message, dict):
                    return None

                tool_calls = message.get("tool_calls")
                if isinstance(tool_calls, list) and tool_calls:
                    messages.append(
                        {
                            "role": "assistant",
                            "content": message.get("content") or "",
                            "tool_calls": tool_calls,
                        }
                    )
                    for call in tool_calls:
                        call_id = str(call.get("id", ""))
                        fn = call.get("function") or {}
                        fn_name = str(fn.get("name", ""))
                        raw_args = fn.get("arguments") or "{}"
                        if fn_name not in allowed_names:
                            logger.warning("LLM requested disallowed tool", extra={"tool": fn_name})
                            return None
                        try:
                            if isinstance(raw_args, str):
                                parsed_args = json.loads(raw_args)
                            else:
                                parsed_args = dict(raw_args)
                        except (TypeError, ValueError):
                            parsed_args = {}
                        tool_result = await execute_tool(fn_name, parsed_args)
                        messages.append(
                            {
                                "role": "tool",
                                "tool_call_id": call_id,
                                "content": json.dumps(tool_result, default=str),
                            }
                        )
                    continue

                content = message.get("content")
                if isinstance(content, str) and content.strip():
                    return content.strip()
                return None
        return None

    try:
        return await asyncio.wait_for(_run(), timeout=timeout_seconds)
    except TimeoutError:
        logger.warning("LLM support request timed out", extra={"timeout_seconds": timeout_seconds})
        return None
    except Exception:
        logger.warning("LLM support request failed; falling back to template", exc_info=True)
        return None
