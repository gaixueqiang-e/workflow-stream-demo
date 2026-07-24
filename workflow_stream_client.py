"""Framework-free Python adapter for the Agent Server workflow SSE protocol.

Install the only dependency with ``pip install requests``.

The high-level ``stream_workflow`` function emits render-ready snapshots through
``on_update`` and returns the final snapshot. ``WorkflowRenderer`` can also be
used directly for replaying captured events.
"""

from __future__ import annotations

import json
import time
from copy import deepcopy
from typing import Any, Callable, Dict, Iterable, List, Optional

import requests


SCHEMA_VERSION = "1.1.0"
TERMINAL_EVENTS = {
    "workflow_task_end",
    "workflow_task_exception",
    "workflow_task_cancelled",
}


class WorkflowStreamError(RuntimeError):
    def __init__(self, message: str, status: int = 0, payload: Any = None):
        super().__init__(message)
        self.status = status
        self.payload = payload


def _now_ms() -> int:
    return int(time.time() * 1000)


def _is_object(value: Any) -> bool:
    return isinstance(value, dict)


def _maybe_parse_json(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    text = value.strip()
    if not text or text[0] not in "{[":
        return value
    try:
        return json.loads(text)
    except (TypeError, ValueError):
        return value


def sanitize_display_value(value: Any) -> Any:
    parsed = _maybe_parse_json(value)
    if isinstance(parsed, list):
        return [sanitize_display_value(item) for item in parsed]
    if not isinstance(parsed, dict):
        return parsed
    return {
        key: sanitize_display_value(item)
        for key, item in parsed.items()
        if not str(key).startswith("__")
    }


def _has_meaningful_value(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, list):
        return bool(value)
    if isinstance(value, dict):
        return bool(value) and any(_has_meaningful_value(item) for item in value.values())
    return True


def _merge_output(previous: Any, next_value: Any) -> Any:
    if _has_meaningful_value(next_value):
        return next_value
    if _has_meaningful_value(previous):
        return previous
    return next_value if next_value is not None else previous


def _is_terminal_item_status(status: str) -> bool:
    return status in {"success", "error", "cancelled"}


def _is_terminal_run_status(status: str) -> bool:
    return status in {"success", "error", "cancelled", "incomplete"}


def _node_key(event: Dict[str, Any]) -> str:
    if event.get("node_execution_key"):
        return str(event["node_execution_key"])
    parts: List[str] = []
    parent_uid = event.get("parent_uid")
    node_uid = event.get("node_uid")
    if parent_uid and parent_uid != node_uid:
        parts.append(str(parent_uid))
    if event.get("__sub_flow_id"):
        parts.append(str(event["__sub_flow_id"]))
    if node_uid:
        parts.append(str(node_uid))
    return "::".join(parts) or str(event.get("run_id") or "")


def _tool_key(event: Dict[str, Any]) -> str:
    if event.get("event_execution_key"):
        return str(event["event_execution_key"])
    return "::".join(
        [
            _node_key(event),
            "tool",
            str(event.get("tool_uid") or event.get("tool_name") or "unknown"),
            str(event.get("run_id") or ""),
        ]
    )


def _model_key(event: Dict[str, Any]) -> str:
    if event.get("event_execution_key"):
        return str(event["event_execution_key"])
    return "::".join([_node_key(event), "chat", str(event.get("run_id") or "")])


def _tool_correlation_key(event: Dict[str, Any], tool_name: str) -> str:
    return "::".join(
        [str(event.get("__request_id") or ""), str(event.get("node_uid") or ""), tool_name]
    )


def _extract_tool_calls(event: Dict[str, Any]) -> List[Dict[str, Any]]:
    raw_payload = event.get("data")
    if raw_payload is None:
        raw_payload = event.get("output")
    payload = _maybe_parse_json(raw_payload)
    if isinstance(payload, list):
        calls = payload
    elif isinstance(payload, dict):
        calls = payload.get("tool_calls") or (payload.get("additional_kwargs") or {}).get("tool_calls") or []
    else:
        calls = []
    if not isinstance(calls, list):
        return []
    result = []
    for call in calls:
        if not isinstance(call, dict):
            continue
        function = call.get("function") or {}
        name = function.get("name") or call.get("name")
        if name:
            result.append(
                {
                    "name": str(name),
                    "input": _maybe_parse_json(function.get("arguments", call.get("arguments"))),
                }
            )
    return result


def _comparable_tool_input(value: Any) -> Any:
    parsed = _maybe_parse_json(value)
    if isinstance(parsed, list):
        return [_comparable_tool_input(item) for item in parsed]
    if not isinstance(parsed, dict):
        return parsed
    return {
        key: _comparable_tool_input(item)
        for key, item in parsed.items()
        if key != "graph_state_keys" and not str(key).startswith("__")
    }


def _remember_tool_call_parents(state: Dict[str, Any], event: Dict[str, Any]) -> None:
    if event.get("type") != "tool_calls":
        return
    parent_id = _node_key(event)
    for tool_call in _extract_tool_calls(event):
        key = _tool_correlation_key(event, tool_call["name"])
        state["pendingToolParents"].setdefault(key, []).append(
            {"parentId": parent_id, "input": _comparable_tool_input(tool_call["input"])}
        )


def _take_tool_call_parent(state: Dict[str, Any], event: Dict[str, Any]) -> Optional[str]:
    key = _tool_correlation_key(event, str(event.get("tool_name") or ""))
    candidates = state["pendingToolParents"].get(key) or []
    if not candidates:
        return None
    data = event.get("data") if isinstance(event.get("data"), dict) else {}
    event_input = data.get("input") if event.get("event") == "on_tool_end" else data.get("input", data)
    comparable_input = _comparable_tool_input(event_input)
    matched_index = next(
        (
            index
            for index, candidate in enumerate(candidates)
            if _has_meaningful_value(candidate["input"])
            and candidate["input"] == comparable_input
        ),
        0,
    )
    candidate = candidates.pop(matched_index)
    if not candidates:
        state["pendingToolParents"].pop(key, None)
    return candidate["parentId"]


def _event_time(event: Dict[str, Any], received_at: int) -> int:
    explicit = event.get("occur_time") or event.get("timestamp") or event.get("time")
    if isinstance(explicit, (int, float)):
        return int(explicit)
    return received_at


def _answer_text(value: Any) -> str:
    normalized = sanitize_display_value(value)
    if isinstance(normalized, str):
        return normalized
    if not isinstance(normalized, dict):
        return ""
    for key in ("output", "answer", "text", "content", "result"):
        candidate = normalized.get(key)
        if isinstance(candidate, str) and candidate.strip():
            return candidate
    return ""


def _final_output(event: Dict[str, Any]) -> Any:
    if event.get("event") == "workflow_task_end":
        result = event.get("result") or {}
        for key in ("input_params", "output_params", "output"):
            if result.get(key) is not None:
                return result[key]
    if event.get("node_class") == "EndNode":
        for key in ("output_params", "input_params"):
            if event.get(key) is not None:
                return event[key]
    return None


def _new_state() -> Dict[str, Any]:
    return {
        "schemaVersion": SCHEMA_VERSION,
        "run": {
            "id": None,
            "requestId": None,
            "status": "idle",
            "startedAt": None,
            "endedAt": None,
            "error": None,
            "interrupt": None,
        },
        "answer": {
            "content": "",
            "reasoning": "",
            "isStreaming": False,
            "sourceNodeId": None,
            "sourceModelCallId": None,
        },
        "primaryNodeId": None,
        "finalOutput": None,
        "items": {},
        "order": [],
        "pendingToolParents": {},
        "events": [],
        "sequence": 0,
    }


def _new_item(state: Dict[str, Any], key: str, seed: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    if key not in state["items"]:
        item = {
            "id": key,
            "parentId": None,
            "kind": "node",
            "name": "Unknown node",
            "nodeClass": "UnknownNode",
            "status": "running",
            "runId": None,
            "requestId": None,
            "subFlowId": None,
            "loopIndex": None,
            "startedAt": None,
            "endedAt": None,
            "durationMs": None,
            "input": None,
            "output": None,
            "model": None,
            "tool": None,
            "stream": {"content": "", "reasoning": "", "toolCalls": [], "chunks": []},
            "messages": [],
            "errors": [],
            "rawEventIndexes": [],
            "firstSeen": state["sequence"],
        }
        if seed:
            item.update(seed)
        state["items"][key] = item
        state["order"].append(key)
    return state["items"][key]


def _apply_metadata(item: Dict[str, Any], event: Dict[str, Any]) -> None:
    item["runId"] = event.get("run_id") or item["runId"]
    item["requestId"] = event.get("__request_id") or item["requestId"]
    if "__sub_flow_id" in event:
        item["subFlowId"] = event.get("__sub_flow_id")
    if "__loop_index" in event:
        item["loopIndex"] = event.get("__loop_index")
    item["nodeClass"] = event.get("node_class") or item["nodeClass"]
    item["originalNodeId"] = event.get("node_uid") or item.get("originalNodeId")


def _chain_parent(state: Dict[str, Any], event: Dict[str, Any]) -> Optional[str]:
    if event.get("execution_parent_key"):
        return str(event["execution_parent_key"])
    parent_uid = event.get("parent_uid")
    if parent_uid:
        return str(parent_uid)
    return None


def _is_top_model(state: Dict[str, Any], event: Dict[str, Any]) -> bool:
    parent_node_id = _node_key(event)
    if not parent_node_id or event.get("execution_parent_key"):
        return False
    parent = state["items"].get(parent_node_id)
    return not (parent or {}).get("parentId")


def _activate_answer_source(state: Dict[str, Any], event: Dict[str, Any], model_call_id: str) -> bool:
    if not _is_top_model(state, event) or _is_terminal_run_status(state["run"]["status"]):
        return False
    parent_node_id = _node_key(event)
    if state["answer"]["sourceModelCallId"] != model_call_id:
        state["answer"]["content"] = ""
        state["answer"]["reasoning"] = ""
    state["primaryNodeId"] = parent_node_id
    state["answer"].update(
        {
            "sourceNodeId": parent_node_id,
            "sourceModelCallId": model_call_id,
            "isStreaming": True,
        }
    )
    return True


def _find_hitl_item(
    state: Dict[str, Any],
    event: Dict[str, Any],
    statuses: Iterable[str] = ("running", "waiting"),
) -> Optional[Dict[str, Any]]:
    explicit_key = event.get("node_execution_key") or event.get("node_uid")
    explicit = state["items"].get(str(explicit_key)) if explicit_key else None
    if explicit and explicit.get("nodeClass") == "HITLNode":
        return explicit
    status_set = set(statuses)
    candidates = [
        state["items"][key]
        for key in state["order"]
        if state["items"][key].get("kind") == "node"
        and state["items"][key].get("nodeClass") == "HITLNode"
        and state["items"][key].get("status") in status_set
        and (
            not event.get("__request_id")
            or not state["items"][key].get("requestId")
            or state["items"][key].get("requestId") == event.get("__request_id")
        )
    ]
    return candidates[0] if len(candidates) == 1 else None


def _finish_event_node(
    state: Dict[str, Any],
    event: Dict[str, Any],
    timestamp: int,
    raw_index: int,
    status: str,
    message: Any,
) -> None:
    if not any(event.get(key) for key in ("node_execution_key", "node_uid", "node_class")):
        return
    key = _node_key(event)
    item = _new_item(state, key)
    _apply_metadata(item, event)
    item["kind"] = "node"
    item["name"] = event.get("node_name") or item["name"]
    item["parentId"] = item["parentId"] or _chain_parent(state, event)
    item["startedAt"] = item["startedAt"] or timestamp
    item["status"] = status
    item["endedAt"] = timestamp
    item["durationMs"] = max(0, timestamp - item["startedAt"])
    item["output"] = _merge_output(
        item["output"],
        {"error": message, "failureStage": event.get("failure_stage")},
    )
    if message and message not in item["errors"]:
        item["errors"].append(message)
    item["rawEventIndexes"].append(raw_index)


class WorkflowRenderer:
    """Consumes raw workflow events and returns one stable render schema."""

    def __init__(self) -> None:
        self._state = _new_state()

    def reset(self) -> Dict[str, Any]:
        self._state = _new_state()
        return self.get_data()

    def mark_incomplete(self) -> Dict[str, Any]:
        if self._state["run"]["status"] == "running":
            self._state["run"]["status"] = "incomplete"
            self._state["answer"]["isStreaming"] = False
        return self.get_data()

    def consume(self, event: Dict[str, Any], received_at: Optional[int] = None) -> Dict[str, Any]:
        state = self._state
        if not isinstance(event, dict):
            return self.get_data()

        state["sequence"] += 1
        timestamp = _event_time(event, received_at or _now_ms())
        raw_index = len(state["events"])
        state["events"].append({**event, "__received_at": timestamp})
        if event.get("__request_id"):
            state["run"]["requestId"] = event["__request_id"]

        event_name = event.get("event")
        if _is_terminal_run_status(state["run"]["status"]) and event_name not in TERMINAL_EVENTS:
            return self.get_data()

        if event_name == "workflow_task_start":
            if not _is_terminal_run_status(state["run"]["status"]):
                state["run"].update(
                    {
                        "id": event.get("run_id") or event.get("__request_id") or state["run"]["id"],
                        "requestId": event.get("__request_id") or state["run"]["requestId"],
                        "status": "running",
                        "startedAt": state["run"]["startedAt"] or timestamp,
                        "endedAt": None,
                        "error": None,
                        "interrupt": None,
                    }
                )
                for key in state["order"]:
                    if state["items"][key]["status"] == "waiting":
                        state["items"][key]["status"] = "running"

        if event_name in {"on_chain_start", "on_chain_end"}:
            key = _node_key(event)
            if key:
                item = _new_item(state, key)
                _apply_metadata(item, event)
                item["kind"] = "node"
                item["name"] = event.get("node_name") or item["name"]
                item["parentId"] = item["parentId"] or _chain_parent(state, event)
                item["startedAt"] = item["startedAt"] or timestamp
                item["rawEventIndexes"].append(raw_index)
                if event_name == "on_chain_start":
                    if not _is_terminal_item_status(item["status"]):
                        item["status"] = "running"
                    if not _has_meaningful_value(item["input"]):
                        item["input"] = sanitize_display_value(event.get("input_params"))
                    if event.get("node_class") == "LLMNode" and not event.get("execution_parent_key"):
                        state["primaryNodeId"] = key
                        state["answer"]["sourceNodeId"] = key
                else:
                    if not _is_terminal_item_status(item["status"]):
                        item["status"] = "success"
                        item["endedAt"] = timestamp
                        item["durationMs"] = max(0, timestamp - item["startedAt"])
                        item["output"] = _merge_output(
                            item["output"], sanitize_display_value(event.get("output_params"))
                        )

                final = _final_output(event)
                if _has_meaningful_value(final):
                    state["finalOutput"] = sanitize_display_value(final)
                    final_text = _answer_text(final)
                    if final_text:
                        state["answer"]["content"] = final_text

        if event_name in {"on_tool_start", "on_tool_end"}:
            key = _tool_key(event)
            item = _new_item(state, key, {"kind": "tool", "nodeClass": "ToolCall"})
            _apply_metadata(item, event)
            is_end = event_name == "on_tool_end"
            data = event.get("data") or {}
            output = sanitize_display_value(data.get("output")) if isinstance(data, dict) else None
            failed = is_end and isinstance(output, dict) and output.get("success") is False
            item["kind"] = "tool"
            item["name"] = event.get("tool_name") or item["name"]
            correlated_parent = _take_tool_call_parent(state, event) if not item["parentId"] else None
            item["parentId"] = (
                item["parentId"]
                or correlated_parent
                or event.get("execution_parent_key")
                or _node_key(event)
                or None
            )
            item["startedAt"] = item["startedAt"] or timestamp
            if is_end:
                if not _is_terminal_item_status(item["status"]):
                    item["status"] = "error" if failed else "success"
            elif not _is_terminal_item_status(item["status"]):
                item["status"] = "running"
            if isinstance(data, dict):
                next_input = sanitize_display_value(
                    data.get("input") if is_end else data.get("input", data)
                )
                if _has_meaningful_value(next_input) or not _has_meaningful_value(item["input"]):
                    item["input"] = next_input
            if is_end:
                item["output"] = _merge_output(item["output"], output)
                item["endedAt"] = timestamp
                item["durationMs"] = max(0, timestamp - item["startedAt"])
                if failed:
                    item["errors"].append(output.get("error") or "Tool execution failed")
            item["tool"] = {
                "name": event.get("tool_name") or (item.get("tool") or {}).get("name", ""),
                "uid": event.get("tool_uid") or (item.get("tool") or {}).get("uid", ""),
                "type": (item.get("tool") or {}).get("type", "tool"),
            }
            item["rawEventIndexes"].append(raw_index)

        if event_name == "on_chat_model_start":
            key = _model_key(event)
            item = _new_item(state, key, {"kind": "model", "nodeClass": "LLMCall"})
            was_terminal = _is_terminal_item_status(item["status"])
            _apply_metadata(item, event)
            item.update(
                {
                    "kind": "model",
                    "name": event.get("node_llm_name") or event.get("llm_model_name") or "Model call",
                    "parentId": item["parentId"] or _node_key(event) or None,
                    "status": item["status"] if was_terminal else "running",
                    "startedAt": item["startedAt"] or timestamp,
                    "input": sanitize_display_value(event.get("data")),
                    "messages": sanitize_display_value(event.get("data"))
                    if isinstance(event.get("data"), list)
                    else [],
                    "model": {
                        "uid": event.get("llm_model_uid") or "",
                        "name": event.get("node_llm_name") or event.get("llm_model_name") or "",
                        "role": event.get("model_role") or "",
                        "attempt": event.get("attempt_index"),
                        "maxAttempts": event.get("max_attempts"),
                    },
                }
            )
            item["rawEventIndexes"].append(raw_index)
            if not was_terminal:
                _activate_answer_source(state, event, key)

        if event_name == "on_chat_model_stream":
            key = _model_key(event)
            item = _new_item(state, key, {"kind": "model", "nodeClass": "LLMCall"})
            was_terminal = _is_terminal_item_status(item["status"])
            _apply_metadata(item, event)
            item["kind"] = "model"
            if item["name"] == "Unknown node":
                item["name"] = event.get("node_llm_name") or event.get("llm_model_name") or "Model call"
            item["parentId"] = item["parentId"] or _node_key(event) or None
            if not was_terminal:
                item["status"] = "running"
            item["startedAt"] = item["startedAt"] or timestamp
            stream_data = sanitize_display_value(event.get("data"))
            text = event.get("data") if isinstance(event.get("data"), str) else ""
            stream_type = event.get("type") or "chunk"
            if not was_terminal and (text or _has_meaningful_value(stream_data)):
                if stream_type == "reasoning":
                    item["stream"]["reasoning"] += text
                elif stream_type == "chunk":
                    item["stream"]["content"] += text
                elif stream_type == "tool_calls":
                    item["stream"]["toolCalls"].append(deepcopy(stream_data))
                item["stream"]["chunks"].append(
                    {
                        "type": stream_type,
                        "text": text,
                        "data": deepcopy(stream_data),
                        "timestamp": timestamp,
                    }
                )
            item["rawEventIndexes"].append(raw_index)
            if not was_terminal and _activate_answer_source(state, event, key):
                if stream_type == "reasoning" and text:
                    state["answer"]["reasoning"] += text
                elif stream_type == "chunk" and text:
                    state["answer"]["content"] += text

        if event_name == "on_chat_model_end":
            _remember_tool_call_parents(state, event)
            key = _model_key(event)
            item = _new_item(state, key, {"kind": "model", "nodeClass": "LLMCall"})
            _apply_metadata(item, event)
            item["kind"] = "model"
            if item["name"] == "Unknown node":
                item["name"] = event.get("node_llm_name") or event.get("llm_model_name") or "Model call"
            item["parentId"] = item["parentId"] or _node_key(event) or None
            was_terminal = _is_terminal_item_status(item["status"])
            if not was_terminal:
                item["status"] = "success"
                item["startedAt"] = item["startedAt"] or timestamp
                item["endedAt"] = timestamp
                item["durationMs"] = max(0, timestamp - item["startedAt"])
                item["output"] = sanitize_display_value(
                    event.get("data") if event.get("type") == "tool_calls" else event.get("output", event.get("data"))
                )
                if event.get("reasoning_content") and not item["stream"]["reasoning"]:
                    item["stream"]["reasoning"] = event["reasoning_content"]
                if event.get("type") != "tool_calls" and not item["stream"]["content"]:
                    item["stream"]["content"] = _answer_text(item["output"]) or str(item["output"] or "")
            item["rawEventIndexes"].append(raw_index)
            if not was_terminal and _is_top_model(state, event) and not _is_terminal_run_status(state["run"]["status"]):
                state["answer"]["isStreaming"] = False
                state["primaryNodeId"] = _node_key(event)
                state["answer"]["sourceNodeId"] = state["primaryNodeId"]
                state["answer"]["sourceModelCallId"] = key
                if event.get("type") != "tool_calls":
                    final_text = _answer_text(item["output"]) or str(item["output"] or "")
                    if final_text:
                        state["answer"]["content"] = final_text
                    if item["stream"]["reasoning"]:
                        state["answer"]["reasoning"] = item["stream"]["reasoning"]

        if event_name == "on_chat_model_error":
            key = _model_key(event)
            item = _new_item(state, key, {"kind": "model", "nodeClass": "LLMCall"})
            _apply_metadata(item, event)
            item["kind"] = "model"
            if item["name"] == "Unknown node":
                item["name"] = event.get("node_llm_name") or event.get("llm_model_name") or "Model call"
            item["parentId"] = item["parentId"] or _node_key(event) or None
            item["status"] = "error"
            item["startedAt"] = item["startedAt"] or timestamp
            item["endedAt"] = timestamp
            item["durationMs"] = max(0, timestamp - item["startedAt"])
            message = sanitize_display_value(event.get("error_msg") or event.get("data") or "Model call failed")
            item["errors"].append(message)
            item["output"] = {"error": message}
            item["rawEventIndexes"].append(raw_index)
            if _is_top_model(state, event) and not _is_terminal_run_status(state["run"]["status"]):
                state["answer"]["isStreaming"] = False

        if event_name == "on_hitl_waiting":
            key = _node_key(event)
            item = _new_item(state, key, {"nodeClass": "HITLNode"})
            _apply_metadata(item, event)
            item["kind"] = "node"
            item["name"] = event.get("node_name") or item["name"]
            item["nodeClass"] = "HITLNode"
            item["parentId"] = item["parentId"] or _chain_parent(state, event)
            item["startedAt"] = item["startedAt"] or timestamp
            item["status"] = "waiting"
            item["input"] = _merge_output(
                item["input"], sanitize_display_value(event.get("hitl_config"))
            )
            item["rawEventIndexes"].append(raw_index)

        if event_name == "on_hitl_responded":
            item = _find_hitl_item(state, event)
            if item:
                item["status"] = "success"
                item["endedAt"] = timestamp
                item["durationMs"] = max(0, timestamp - (item["startedAt"] or timestamp))
                item["output"] = sanitize_display_value(
                    {
                        "user_response": event.get("user_response"),
                        "wait_duration": event.get("wait_duration"),
                    }
                )
                item["rawEventIndexes"].append(raw_index)

        if event_name in {
            "on_hitl_timeout",
            "on_hitl_interrupted",
            "on_hitl_cancelled",
            "on_hitl_canceled",
        }:
            item = _find_hitl_item(state, event)
            if item:
                is_timeout = event_name == "on_hitl_timeout"
                message = (
                    event.get("error_msg")
                    or event.get("message")
                    or ("HITL input timed out" if is_timeout else "HITL input interrupted")
                )
                item["status"] = "error" if is_timeout else "cancelled"
                item["endedAt"] = timestamp
                item["durationMs"] = max(0, timestamp - (item["startedAt"] or timestamp))
                item["output"] = {"error": message}
                if message not in item["errors"]:
                    item["errors"].append(message)
                item["rawEventIndexes"].append(raw_index)

        if event_name == "interrupte" and not _is_terminal_run_status(state["run"]["status"]):
            state["run"]["status"] = "waiting"
            state["run"]["interrupt"] = sanitize_display_value(event.get("data"))
            state["run"]["requestId"] = event.get("__request_id") or state["run"]["requestId"]
            state["answer"]["isStreaming"] = False
            item = _find_hitl_item(state, event, ("running",))
            if item:
                item["status"] = "waiting"
                item["requestId"] = event.get("__request_id") or item["requestId"]
                item["input"] = _merge_output(
                    item["input"], sanitize_display_value(event.get("data"))
                )
                item["rawEventIndexes"].append(raw_index)

        if event_name == "workflow_task_end" and not _is_terminal_run_status(state["run"]["status"]):
            state["run"]["status"] = "success"
            state["run"]["endedAt"] = timestamp
            state["run"]["interrupt"] = None
            state["answer"]["isStreaming"] = False
            final = _final_output(event)
            if _has_meaningful_value(final):
                state["finalOutput"] = sanitize_display_value(final)
                final_text = _answer_text(final)
                if final_text:
                    state["answer"]["content"] = final_text

        if event_name == "workflow_task_exception":
            message = event.get("error_msg") or event.get("data") or "Workflow execution failed"
            if not _is_terminal_run_status(state["run"]["status"]):
                state["run"]["status"] = "error"
                state["run"]["endedAt"] = timestamp
                state["run"]["error"] = message
                state["run"]["interrupt"] = None
                state["answer"]["isStreaming"] = False
                _finish_event_node(state, event, timestamp, raw_index, "error", message)

        if event_name == "workflow_task_cancelled":
            message = event.get("error_msg") or "Workflow execution cancelled"
            if not _is_terminal_run_status(state["run"]["status"]):
                state["run"]["status"] = "cancelled"
                state["run"]["endedAt"] = timestamp
                state["run"]["error"] = message
                state["run"]["interrupt"] = None
                state["answer"]["isStreaming"] = False
                _finish_event_node(state, event, timestamp, raw_index, "cancelled", message)

        return self.get_data()

    def get_data(self) -> Dict[str, Any]:
        state = self._state
        index = {key: deepcopy(state["items"][key]) for key in state["order"] if key in state["items"]}
        for item in index.values():
            item.update(
                {
                    "children": [],
                    "childIds": [],
                    "orphan": False,
                    "orphanParentId": None,
                }
            )

        roots: List[Dict[str, Any]] = []
        for key in state["order"]:
            item = index.get(key)
            if not item:
                continue
            parent = index.get(item.get("parentId"))
            if parent:
                parent["children"].append(item)
                parent["childIds"].append(item["id"])
            else:
                if item.get("parentId"):
                    item["orphan"] = True
                    item["orphanParentId"] = item["parentId"]
                roots.append(item)

        def classify(node: Dict[str, Any]) -> None:
            for child in node["children"]:
                classify(child)
            if node["kind"] == "tool" and node.get("tool"):
                node["tool"]["type"] = (
                    "workflow"
                    if any(child["kind"] == "node" for child in node["children"])
                    else "tool"
                )

        for root in roots:
            classify(root)

        tools = [index[key] for key in state["order"] if index[key]["kind"] == "tool"]
        models = [index[key] for key in state["order"] if index[key]["kind"] == "model"]
        workflow_views: Dict[str, Any] = {}
        for tool in tools:
            if (tool.get("tool") or {}).get("type") != "workflow":
                continue
            node_ids: List[str] = []
            edges: List[Dict[str, str]] = []

            def visit(node: Dict[str, Any]) -> None:
                if node["kind"] == "node":
                    node_ids.append(node["id"])
                for child in node["children"]:
                    if node["kind"] == "node" and child["kind"] == "node":
                        edges.append({"from": node["id"], "to": child["id"], "kind": "contains"})
                    visit(child)

            for child in tool["children"]:
                visit(child)
            workflow_views[tool["id"]] = {
                "toolId": tool["id"],
                "status": tool["status"],
                "rootNodeIds": [
                    child["id"] for child in tool["children"] if child["kind"] == "node"
                ],
                "nodeIds": node_ids,
                "edges": edges,
            }
        return {
            "schemaVersion": SCHEMA_VERSION,
            "revision": state["sequence"],
            "run": deepcopy(state["run"]),
            "answer": deepcopy(state["answer"]),
            "finalOutput": deepcopy(state["finalOutput"]),
            "roots": roots,
            "index": index,
            "tools": tools,
            "models": models,
            "workflowViews": workflow_views,
            "events": deepcopy(state["events"]),
            "diagnostics": {
                "orphans": [
                    {"id": item["id"], "expectedParentId": item["orphanParentId"]}
                    for item in index.values()
                    if item["orphan"]
                ]
            },
            "stats": {
                "eventCount": len(state["events"]),
                "nodeCount": len(state["order"]),
                "toolCount": len(tools),
                "modelCallCount": len(models),
                "orphanCount": sum(1 for item in index.values() if item["orphan"]),
            },
        }


def reduce_workflow_events(events: Iterable[Dict[str, Any]]) -> Dict[str, Any]:
    renderer = WorkflowRenderer()
    for event in events:
        renderer.consume(event)
    return renderer.get_data()


def _raise_response_error(response: requests.Response) -> None:
    try:
        payload = response.json()
    except ValueError:
        payload = response.text
    if isinstance(payload, dict):
        message = payload.get("msg") or payload.get("message") or payload.get("detail") or json.dumps(payload, ensure_ascii=False)
    else:
        message = str(payload) or f"HTTP {response.status_code}"
    raise WorkflowStreamError(message, response.status_code, payload)


def stream_workflow(
    endpoint: str,
    api_key: str,
    inputs: Dict[str, Any],
    *,
    on_update: Optional[Callable[[Dict[str, Any], Dict[str, Any]], None]] = None,
    on_event: Optional[Callable[[Dict[str, Any], Dict[str, Any]], None]] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout: Any = (10, 300),
    renderer: Optional[WorkflowRenderer] = None,
) -> Dict[str, Any]:
    """Run one workflow and return a render-ready snapshot.

    ``on_update(snapshot, event)`` is invoked for every SSE event, preserving
    model token streaming. A tool error only marks that tool; terminal workflow
    state is determined by workflow_task_end/exception/cancelled/interrupte events.
    """

    renderer = renderer or WorkflowRenderer()
    request_headers = {
        "Accept": "text/event-stream",
        "Content-Type": "application/json",
        "X-API-Key": api_key,
        **(headers or {}),
    }
    body = {**inputs, "__streaming": True, "is_app_uid": True}

    with requests.post(
        endpoint,
        headers=request_headers,
        json=body,
        stream=True,
        timeout=timeout,
    ) as response:
        if not response.ok:
            _raise_response_error(response)
        if "text/event-stream" not in response.headers.get("content-type", ""):
            _raise_response_error(response)

        data_lines: List[bytes] = []
        for line in response.iter_lines(decode_unicode=False):
            if line:
                if line.startswith(b"data:"):
                    data_lines.append(line[5:].lstrip())
                continue
            if not data_lines:
                continue
            payload = b"\n".join(data_lines).decode("utf-8").strip()
            data_lines = []
            if not payload or payload == "[DONE]":
                continue
            event = json.loads(payload)
            snapshot = renderer.consume(event)
            if on_event:
                on_event(event, snapshot)
            if on_update:
                on_update(snapshot, event)

        if data_lines:
            payload = b"\n".join(data_lines).decode("utf-8").strip()
            if payload and payload != "[DONE]":
                event = json.loads(payload)
                snapshot = renderer.consume(event)
                if on_event:
                    on_event(event, snapshot)
                if on_update:
                    on_update(snapshot, event)

    result = renderer.get_data()
    last_event = result["events"][-1].get("event") if result["events"] else None
    if last_event not in TERMINAL_EVENTS and result["run"]["status"] == "running":
        return renderer.mark_incomplete()
    return result


def continue_endpoint(endpoint: str) -> str:
    if not endpoint or "/app/run/" not in endpoint:
        raise WorkflowStreamError("continue endpoint requires an /app/run/{uid} URL")
    return endpoint.replace("/app/run/", "/app/run_continue/", 1)


def continue_workflow(
    endpoint: str,
    api_key: str,
    request_id: str,
    responses: List[Dict[str, Any]],
    *,
    renderer: WorkflowRenderer,
    inputs: Optional[Dict[str, Any]] = None,
    on_update: Optional[Callable[[Dict[str, Any], Dict[str, Any]], None]] = None,
    on_event: Optional[Callable[[Dict[str, Any], Dict[str, Any]], None]] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout: Any = (10, 300),
) -> Dict[str, Any]:
    """Resume a waiting HITL run without losing its pre-interrupt render tree."""

    if not request_id:
        raise WorkflowStreamError("request_id is required")
    if renderer is None:
        raise WorkflowStreamError("renderer is required to preserve the pre-interrupt trace")
    return stream_workflow(
        continue_endpoint(endpoint),
        api_key,
        {
            **(inputs or {}),
            "__request_id": request_id,
            "data": responses,
        },
        renderer=renderer,
        on_update=on_update,
        on_event=on_event,
        headers=headers,
        timeout=timeout,
    )


__all__ = [
    "SCHEMA_VERSION",
    "WorkflowRenderer",
    "WorkflowStreamError",
    "continue_endpoint",
    "continue_workflow",
    "reduce_workflow_events",
    "sanitize_display_value",
    "stream_workflow",
]
