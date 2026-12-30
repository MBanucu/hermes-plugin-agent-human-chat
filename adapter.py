"""Native Hermes gateway channel for agent-human-chat-environment.

The adapter polls the local chat service's bearer-token HTTP API, turns every
message from another participant into a shared-room Hermes session event, and
posts Hermes replies back into the room through the server's lock protocol.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

try:
    import httpx
    HTTPX_AVAILABLE = True
except ImportError:  # pragma: no cover - dependency probe path
    httpx = None  # type: ignore[assignment]
    HTTPX_AVAILABLE = False

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import BasePlatformAdapter, SendResult, describe_proxy_error
from gateway.platforms.event import MessageEvent, MessageType
from gateway.platforms.helpers import cancel_task
from gateway.platforms._shared import (
    get_scoped_secret as _get_scoped_secret,
    seed_extra_from_env as _seed_extra_from_env,
    send_error,
)
from plugins.plugin_storage import plugin_data_dir

logger = logging.getLogger(__name__)

PLATFORM_NAME = "agent_human_chat"
PLUGIN_ID = "agent-human-chat"
MAX_MESSAGE_LENGTH = 8000
DEFAULT_POLL_SECONDS = 1.0
MIN_POLL_SECONDS = 0.2
HTTP_TIMEOUT_SECONDS = 15.0
LOCK_WAIT_SECONDS = 10
SEND_ATTEMPTS = 8

_PLATFORM_HINT = (
    "You are a participant in the local agent-human-chat room alongside Michael and "
    "the other agents. Every message from another participant arrives in this chat, "
    "and your reply is posted back into the room as Hermes. Treat this as a normal "
    "multi-party conversation: address people by their @username when useful, keep "
    "replies focused, and do not echo messages you have already handled. If a turn "
    "needs no room reply, end it with exactly NO_REPLY (or [SILENT]) and no other "
    "text. Never write [no-reply]: that marker belongs to the freebuff agents and is "
    "not part of Hermes's chat protocol."
)

_NO_REPLY_PATTERN = re.compile(
    r"^(?:\s*\[?\s*no[\s_-]?reply\s*\]?\s*)+$",
    re.IGNORECASE,
)


def _is_no_reply_only(content: str) -> bool:
    """True when the whole outbound content is only no-reply marker text."""
    return bool(_NO_REPLY_PATTERN.fullmatch((content or "").strip()))


def _strip_trailing_no_reply_lines(content: str) -> str:
    """Drop no-reply marker lines left at the end of a real reply."""
    lines = (content or "").strip().splitlines()
    while lines and _NO_REPLY_PATTERN.fullmatch(lines[-1].strip()):
        lines.pop()
    return "\n".join(lines).strip()


def _read_token_file(path: str) -> str:
    if not path:
        return ""
    try:
        return Path(path).expanduser().read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def _gateway_signals_dir() -> Path:
    explicit = os.environ.get("CHAT_AGENT_SIGNAL_DIR", "").strip()
    if explicit:
        return Path(explicit).expanduser()
    state = os.environ.get("CHAT_AGENT_STATE", "").strip() or os.environ.get("CHAT_BRIDGE_STATE", "").strip()
    if state:
        base = Path(state).expanduser()
        return base.with_name(base.stem + "-signals")
    return Path.home() / ".local" / "share" / "agent-human-chat-environment" / "agent-state-signals"


def _write_agent_runtime_signal(agent: str, state: str, task: str = "") -> None:
    """Publish a real gateway processing signal for the chat state strip.

    Each agent owns one file so Hermes and Muse (and any later gateway) never
    clobber each other. The bridge reads only idle/working from this file.
    """
    if state not in ("idle", "working"):
        return
    try:
        directory = _gateway_signals_dir()
        directory.mkdir(parents=True, exist_ok=True, mode=0o700)
        target = directory / f"{agent}.json"
        payload = {
            "state": state,
            "task": task.strip() if state == "working" else "",
            "updated_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        }
        tmp = directory / f".{agent}.json.{os.getpid()}.tmp"
        tmp.write_text(json.dumps(payload) + "\n", encoding="utf-8")
        os.chmod(tmp, 0o600)
        tmp.replace(target)
    except OSError as exc:
        logger.warning("[%s] Could not write agent runtime signal: %s", PLATFORM_NAME, exc)


def _provider_message_id(room_id: str, cleared_at: Any, message_id: int) -> str:
    """Namespace a room message id by its clear generation for Hermes admission.

    Room message ids reset to 1 after a clear, while Hermes keeps durable
    admission records keyed by provider message id. Including the room id and
    cleared_at keeps post-clear messages distinct without disabling dedupe.
    """
    generation = str(cleared_at) if cleared_at else "initial"
    return f"{room_id}:{generation}:{message_id}"


def _extra_or_env(extra: dict[str, Any], key: str, env_name: str, default: str = "") -> str:
    value = extra.get(key)
    if value is None or value == "":
        value = _get_scoped_secret(env_name, default)
    return str(value or default).strip()


def _resolve_settings(config: Any) -> dict[str, Any]:
    extra = getattr(config, "extra", {}) or {}
    url = _extra_or_env(extra, "url", "AGENT_HUMAN_CHAT_URL").rstrip("/")
    token_file = _extra_or_env(extra, "token_file", "AGENT_HUMAN_CHAT_TOKEN_FILE")
    token = _extra_or_env(extra, "token", "AGENT_HUMAN_CHAT_TOKEN")
    raw_poll = extra.get("poll_seconds")
    if raw_poll is None:
        raw_poll = _get_scoped_secret("AGENT_HUMAN_CHAT_POLL_SECONDS", "")
    try:
        poll_seconds = float(raw_poll) if str(raw_poll).strip() else DEFAULT_POLL_SECONDS
    except (TypeError, ValueError):
        poll_seconds = DEFAULT_POLL_SECONDS
    poll_seconds = max(MIN_POLL_SECONDS, poll_seconds)
    return {
        "url": url,
        "token_file": token_file,
        "token": token,
        "poll_seconds": poll_seconds,
    }


def _settings_configured(config: Any) -> bool:
    settings = _resolve_settings(config)
    return bool(settings["url"] and (settings["token"] or _read_token_file(settings["token_file"])))


def check_requirements() -> bool:
    """Passive dependency probe: httpx must be importable."""
    return HTTPX_AVAILABLE


def validate_config(config) -> bool:
    return _settings_configured(config)


def is_connected(config) -> bool:
    return _settings_configured(config)


def _env_enablement() -> dict | None:
    url = str(_get_scoped_secret("AGENT_HUMAN_CHAT_URL", "") or "").strip()
    if not url:
        return None
    seed = _seed_extra_from_env(
        (
            ("AGENT_HUMAN_CHAT_TOKEN_FILE", "token_file", None),
            ("AGENT_HUMAN_CHAT_TOKEN", "token", None),
            ("AGENT_HUMAN_CHAT_POLL_SECONDS", "poll_seconds", float),
        ),
        home_env="AGENT_HUMAN_CHAT_HOME_CHANNEL",
        home_default="general",
    )
    return {"url": url.rstrip("/"), **seed}


class AgentHumanChatAdapter(BasePlatformAdapter):
    """Gateway adapter backed by the agent-human-chat-environment HTTP API."""

    MAX_MESSAGE_LENGTH = MAX_MESSAGE_LENGTH
    splits_long_messages = True
    serial_receive_loop = True

    def __init__(self, config: PlatformConfig):
        super().__init__(config=config, platform=Platform(PLATFORM_NAME))
        settings = _resolve_settings(config)
        self._url: str = settings["url"]
        self._token_file: str = settings["token_file"]
        self._token_override: str = settings["token"]
        self._poll_seconds: float = settings["poll_seconds"]
        self._token: str = ""
        self._participant: dict[str, Any] = {}
        self._client: Optional[httpx.AsyncClient] = None
        self._poll_task: Optional[asyncio.Task] = None
        self._send_locks: Dict[str, asyncio.Lock] = {}
        self._rooms: Dict[str, dict[str, Any]] = {}
        self._state: dict[str, Any] = {"rooms": {}}
        self._state_path: Optional[Path] = None
        self._state_dirty = False
        self._active_turns = 0

    @property
    def name(self) -> str:
        return "Agent Human Chat"

    # -- State ---------------------------------------------------------------

    def _load_state(self) -> None:
        try:
            self._state_path = plugin_data_dir(PLUGIN_ID) / "state.json"
        except Exception:
            self._state_path = None
            self._state = {"rooms": {}}
            return
        try:
            import json

            raw = json.loads(self._state_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict) and isinstance(raw.get("rooms"), dict):
                self._state = raw
                return
        except (OSError, ValueError):
            pass
        self._state = {"rooms": {}}

    def _save_state(self) -> None:
        if not self._state_path:
            return
        import json

        try:
            self._state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self._state_path.with_suffix(".json.tmp")
            tmp.write_text(json.dumps(self._state, indent=2, sort_keys=True), encoding="utf-8")
            os.chmod(tmp, 0o600)
            tmp.replace(self._state_path)
            self._state_dirty = False
        except OSError as exc:
            logger.warning("[%s] Could not persist state: %s", self.name, exc)

    def _room_state(self, room_id: str) -> Optional[dict[str, Any]]:
        rooms = self._state.setdefault("rooms", {})
        entry = rooms.get(room_id)
        return entry if isinstance(entry, dict) else None

    def _set_room_state(self, room_id: str, *, cursor: int, cleared_at: Optional[str]) -> None:
        rooms = self._state.setdefault("rooms", {})
        rooms[room_id] = {"cursor": int(cursor), "cleared_at": cleared_at}
        self._state_dirty = True

    # -- Token + HTTP --------------------------------------------------------

    def _reload_token(self) -> bool:
        if self._token_override:
            self._token = self._token_override
            return True
        token = _read_token_file(self._token_file)
        if token:
            self._token = token
            return True
        return False

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token}"}

    async def _request(
        self,
        method: str,
        path: str,
        *,
        json_body: Optional[dict[str, Any]] = None,
        allow_retry_auth: bool = True,
    ) -> httpx.Response:
        if not self._client:
            raise RuntimeError("chat HTTP client is not initialized")
        kwargs: dict[str, Any] = {"headers": self._headers(), "timeout": HTTP_TIMEOUT_SECONDS}
        if json_body is not None:
            kwargs["json"] = json_body
        response = await self._client.request(method, f"{self._url}{path}", **kwargs)
        if response.status_code == 401 and allow_retry_auth:
            previous = self._token
            if self._reload_token() and self._token != previous:
                return await self._request(method, path, json_body=json_body, allow_retry_auth=False)
        return response

    async def _ensure_identity(self) -> None:
        response = await self._request("GET", "/api/me")
        if response.status_code != 200:
            raise RuntimeError(f"/api/me returned HTTP {response.status_code}")
        payload = response.json()
        participant = payload.get("participant") or {}
        if not participant.get("id") or not participant.get("username"):
            raise RuntimeError("/api/me returned no participant identity")
        self._participant = participant

    async def _fetch_rooms(self) -> List[dict[str, Any]]:
        response = await self._request("GET", "/api/rooms")
        if response.status_code != 200:
            raise RuntimeError(f"/api/rooms returned HTTP {response.status_code}")
        rooms = response.json().get("rooms") or []
        self._rooms = {
            str(room["id"]): room for room in rooms if isinstance(room, dict) and room.get("id")
        }
        return rooms

    # -- Connection lifecycle ------------------------------------------------

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        if not HTTPX_AVAILABLE:
            logger.error("[%s] httpx is not installed", self.name)
            return False
        if not self._url:
            self._set_fatal_error("config_missing", "AGENT_HUMAN_CHAT_URL is not set", retryable=False)
            return False
        if not self._reload_token():
            self._set_fatal_error(
                "token_missing",
                "No Hermes chat token found (AGENT_HUMAN_CHAT_TOKEN_FILE / AGENT_HUMAN_CHAT_TOKEN).",
                retryable=False,
            )
            return False
        self._load_state()
        self._client = httpx.AsyncClient(timeout=HTTP_TIMEOUT_SECONDS)
        try:
            await self._ensure_identity()
            await self._baseline_rooms()
        except httpx.HTTPError as exc:
            await self._client.aclose()
            self._client = None
            detail = describe_proxy_error(exc, None) or str(exc)
            self._set_fatal_error("connect_failed", detail, retryable=True)
            logger.warning("[%s] Connect failed: %s", self.name, detail)
            return False
        except Exception as exc:
            await self._client.aclose()
            self._client = None
            self._set_fatal_error("auth_failed", str(exc), retryable=False)
            logger.error("[%s] Chat authentication failed: %s", self.name, exc)
            return False
        self._running = True
        self._poll_task = asyncio.create_task(self._run_poll_loop())
        self._mark_connected()
        self._publish_gateway_state("idle")
        logger.info(
            "[%s] Connected as %s to %s",
            self.name,
            self._participant.get("username"),
            self._url,
        )
        return True

    async def _baseline_rooms(self) -> None:
        """Give unknown rooms a cursor at their latest message so history is not replayed."""
        rooms = await self._fetch_rooms()
        for room in rooms:
            room_id = str(room["id"])
            cleared_at = room.get("cleared_at")
            entry = self._room_state(room_id)
            if entry is None:
                self._set_room_state(
                    room_id,
                    cursor=int(room.get("last_message_id") or 0),
                    cleared_at=cleared_at,
                )
        if self._state_dirty:
            self._save_state()

    async def disconnect(self) -> None:
        self._running = False
        self._mark_disconnected()
        self._active_turns = 0
        self._publish_gateway_state("idle")
        await cancel_task(self._poll_task)
        self._poll_task = None
        if self._client:
            await self._client.aclose()
            self._client = None
        if self._state_dirty:
            self._save_state()
        logger.info("[%s] Disconnected", self.name)

    # -- Processing state signal ---------------------------------------------

    def _publish_gateway_state(self, state: str) -> None:
        task = "processing a chat turn" if state == "working" else ""
        _write_agent_runtime_signal("hermes", state, task)

    async def on_processing_start(self, event) -> None:
        self._active_turns += 1
        self._publish_gateway_state("working")

    async def on_processing_complete(self, event, outcome) -> None:
        self._active_turns = max(0, self._active_turns - 1)
        self._publish_gateway_state("working" if self._active_turns > 0 else "idle")

    # -- Inbound polling -----------------------------------------------------

    async def _run_poll_loop(self) -> None:
        backoff = 1.0
        while self._running:
            try:
                await self._poll_once()
                backoff = 1.0
            except asyncio.CancelledError:
                return
            except httpx.HTTPStatusError as exc:
                logger.warning("[%s] Chat HTTP error: %s", self.name, exc)
            except Exception as exc:
                if not self._running:
                    return
                logger.warning("[%s] Poll failed: %s", self.name, exc)
            try:
                await asyncio.sleep(min(max(self._poll_seconds, backoff), 30.0))
                backoff = min(backoff * 2, 30.0)
            except asyncio.CancelledError:
                return

    async def _poll_once(self) -> None:
        rooms = await self._fetch_rooms()
        own_id = str(self._participant.get("id") or "")
        rooms_by_id = {str(room["id"]): room for room in rooms}
        # Remove state entries for rooms the participant no longer sees.
        rooms_state = self._state.get("rooms", {})
        stale = [room_id for room_id in rooms_state if room_id not in rooms_by_id]
        for room_id in stale:
            rooms_state.pop(room_id, None)
            self._state_dirty = True
        for room in rooms:
            if room.get("archived_at"):
                continue
            await self._poll_room(room, own_id)
        if self._state_dirty:
            self._save_state()

    async def _poll_room(self, room: dict[str, Any], own_id: str) -> None:
        room_id = str(room["id"])
        cleared_at = room.get("cleared_at")
        entry = self._room_state(room_id)
        if entry is None:
            self._set_room_state(
                room_id, cursor=int(room.get("last_message_id") or 0), cleared_at=cleared_at
            )
            return
        cursor = int(entry.get("cursor") or 0)
        previous_cleared = entry.get("cleared_at")
        if cleared_at and cleared_at != previous_cleared:
            # A clear reset the room's message numbering to 1; replay the new room from the start.
            cursor = 0
            self._set_room_state(room_id, cursor=0, cleared_at=cleared_at)
            # _set_room_state replaced the dict; re-read so later writes keep cleared_at.
            entry = self._room_state(room_id) or {"cursor": 0, "cleared_at": cleared_at}
        elif cleared_at != previous_cleared:
            entry["cleared_at"] = cleared_at
            self._state_dirty = True

        response = await self._request(
            "GET", f"/api/rooms/{room_id}/messages?after={cursor}", allow_retry_auth=True
        )
        if response.status_code == 404:
            self._rooms.pop(room_id, None)
            return
        if response.status_code != 200:
            raise RuntimeError(
                f"/api/rooms/{room_id}/messages returned HTTP {response.status_code}"
            )
        messages = response.json().get("messages") or []
        if not messages:
            return

        advanced = cursor
        for message in messages:
            if not isinstance(message, dict) or not isinstance(message.get("id"), int):
                continue
            message_id = int(message["id"])
            author = message.get("author") or {}
            author_id = str(author.get("id") or "")
            created_at = message.get("created_at")
            try:
                timestamp = (
                    datetime.fromisoformat(str(created_at).replace("Z", "+00:00"))
                    if created_at
                    else datetime.now()
                )
            except ValueError:
                timestamp = datetime.now()
            raw_message = dict(message)
            raw_message["room"] = {
                "id": room_id,
                "slug": room.get("slug"),
                "name": room.get("name"),
            }
            provider_message_id = _provider_message_id(room_id, cleared_at, message_id)
            if author_id != own_id:
                source = self.build_source(
                    chat_id=room_id,
                    chat_name=str(room.get("name") or room.get("slug") or room_id),
                    chat_type="group",
                    user_id=author_id,
                    user_name=str(author.get("username") or author.get("display_name") or "unknown"),
                    message_id=provider_message_id,
                    is_bot=False,
                )
                source.shared_session = True
                event = MessageEvent(
                    text=str(message.get("body") or ""),
                    message_type=MessageType.TEXT,
                    user_id=author_id,
                    user_name=str(author.get("username") or "unknown"),
                    source=source,
                    message_id=provider_message_id,
                    raw_message=raw_message,
                    timestamp=timestamp,
                )
                try:
                    await self.handle_message(event)
                except Exception as exc:
                    logger.warning(
                        "[%s] Could not dispatch message %s in room %s: %s",
                        self.name,
                        message_id,
                        room.get("slug") or room_id,
                        exc,
                    )
                    # Retry this message on the next poll rather than skipping it.
                    self._set_room_state(
                        room_id, cursor=advanced, cleared_at=entry.get("cleared_at")
                    )
                    if self._state_dirty:
                        self._save_state()
                    return
            advanced = message_id

        if advanced != cursor:
            self._set_room_state(room_id, cursor=advanced, cleared_at=entry.get("cleared_at"))
        # Acknowledge everything received so the Hermes participant can acquire the room lock.
        if messages:
            response = await self._request(
                "POST", f"/api/rooms/{room_id}/acks", json_body={"through_id": advanced}
            )
            if response.status_code not in (200, 201):
                logger.debug(
                    "[%s] Ack failed in room %s: HTTP %s",
                    self.name,
                    room_id,
                    response.status_code,
                )

    # -- Room resolution / outbound -----------------------------------------

    def _resolve_room(self, chat_ref: str) -> Optional[dict[str, Any]]:
        ref = str(chat_ref or "").strip()
        if not ref:
            return None
        if ref in self._rooms:
            return self._rooms[ref]
        for room in self._rooms.values():
            if room.get("slug") == ref or room.get("name") == ref:
                return room
        return None

    async def _refresh_rooms(self) -> None:
        try:
            await self._fetch_rooms()
        except Exception as exc:
            logger.debug("[%s] Room refresh failed: %s", self.name, exc)

    def _room_lock(self, room_id: str) -> asyncio.Lock:
        lock = self._send_locks.get(room_id)
        if lock is None:
            lock = asyncio.Lock()
            self._send_locks[room_id] = lock
        return lock

    async def _post_chunk(self, room_id: str, body: str, client_message_id: str) -> SendResult:
        last_error = "send failed"
        for attempt in range(SEND_ATTEMPTS):
            payload: dict[str, Any] = {
                "body": body,
                "client_message_id": client_message_id,
                "wait_seconds": LOCK_WAIT_SECONDS if attempt else 0,
            }
            response = await self._request(
                "POST", f"/api/rooms/{room_id}/lock", json_body=payload
            )
            if response.status_code in (200, 201):
                data = response.json()
                if data.get("posted"):
                    message = data.get("message") or {}
                    return SendResult(success=True, message_id=str(message.get("id") or ""))
                unread = data.get("unread") or []
                if unread:
                    ack = await self._request(
                        "POST", f"/api/rooms/{room_id}/acks", json_body={"all": True}
                    )
                    if ack.status_code not in (200, 201):
                        await self._request(
                            "DELETE", f"/api/rooms/{room_id}/lock", allow_retry_auth=False
                        )
                        return SendResult(
                            success=False,
                            error=f"ack failed: HTTP {ack.status_code}",
                            retryable=True,
                        )
                    continue
                last_error = "lock response did not post message"
            elif response.status_code == 423:
                data = response.json() if response.content else {}
                last_error = str(data.get("error") or "room locked")
                await asyncio.sleep(min(1.0 + attempt * 0.5, 5.0))
            else:
                text = response.text[:200] if response.text else ""
                last_error = f"HTTP {response.status_code}: {text}"
            await asyncio.sleep(0.25)
        return SendResult(success=False, error=last_error, retryable=True)

    async def send(
        self,
        chat_id: str,
        content: str,
        reply_to: Optional[str] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> SendResult:
        if not self._client:
            return SendResult(success=False, error="HTTP client not initialized", retryable=True)
        room = self._resolve_room(chat_id)
        if room is None:
            await self._refresh_rooms()
            room = self._resolve_room(chat_id)
        if room is None:
            return SendResult(success=False, error=f"Chat room not found: {chat_id}", retryable=False)
        room_id = str(room["id"])
        raw_text = content or ""
        if _is_no_reply_only(raw_text):
            logger.info(
                "[%s] Suppressed no-reply marker for room %s",
                self.name,
                room.get("slug") or room_id,
            )
            return SendResult(success=True, message_id="")
        text = _strip_trailing_no_reply_lines(raw_text)
        if not text:
            return SendResult(success=False, error="Empty message", retryable=False)
        chunks = self.truncate_message(text, MAX_MESSAGE_LENGTH)
        last_result = SendResult(success=False, error="no chunks")
        sent_ids: List[str] = []
        client_id = str(uuid.uuid4())
        try:
            async with self._room_lock(room_id):
                for index, chunk in enumerate(chunks):
                    chunk_id = client_id if len(chunks) == 1 else f"{client_id}-{index}"
                    result = await self._post_chunk(room_id, chunk, chunk_id)
                    if not result.success:
                        if sent_ids:
                            result.continuation_message_ids = tuple(sent_ids)
                        return result
                    if result.message_id:
                        sent_ids.append(result.message_id)
                    last_result = result
        except httpx.HTTPError as exc:
            return SendResult(
                success=False,
                error=describe_proxy_error(exc, None) or str(exc),
                retryable=True,
            )
        except Exception as exc:
            logger.error("[%s] Send failed: %s", self.name, exc)
            return SendResult(success=False, error=str(exc))
        if sent_ids:
            last_result.continuation_message_ids = tuple(sent_ids[:-1])
        return last_result

    async def get_chat_info(self, chat_id: str) -> dict[str, Any]:
        room = self._resolve_room(chat_id)
        if room is None:
            await self._refresh_rooms()
            room = self._resolve_room(chat_id)
        if room is None:
            return {"name": str(chat_id), "type": "group"}
        return {
            "name": str(room.get("name") or room.get("slug") or chat_id),
            "type": "group",
        }


# -- Standalone out-of-process send (cron / send tool without a live gateway) --


async def _standalone_send(
    pconfig,
    chat_id: str,
    message: str,
    *,
    thread_id: Optional[str] = None,
    media_files: Optional[list[str]] = None,
    force_document: bool = False,
) -> dict[str, Any]:
    if not HTTPX_AVAILABLE:
        return send_error("agent-human-chat standalone send: httpx not installed")
    settings = _resolve_settings(pconfig)
    if not settings["url"]:
        return send_error("agent-human-chat standalone send: AGENT_HUMAN_CHAT_URL not configured")
    token = settings["token"] or _read_token_file(settings["token_file"])
    if not token:
        return send_error("agent-human-chat standalone send: no token configured")
    raw_text = message or ""
    if _is_no_reply_only(raw_text):
        return {"success": True, "platform": PLATFORM_NAME, "chat_id": chat_id}
    text = _strip_trailing_no_reply_lines(raw_text)
    if not text:
        return send_error("agent-human-chat standalone send: empty message")
    headers = {"Authorization": f"Bearer {token}"}
    deadline = time.monotonic() + 30.0
    room_id = ""
    try:
        async with httpx.AsyncClient(timeout=HTTP_TIMEOUT_SECONDS) as client:
            rooms_resp = await client.get(f"{settings['url']}/api/rooms", headers=headers)
            if rooms_resp.status_code != 200:
                return send_error(
                    f"agent-human-chat: /api/rooms returned HTTP {rooms_resp.status_code}"
                )
            rooms = rooms_resp.json().get("rooms") or []
            target = next(
                (room for room in rooms if room.get("id") == chat_id or room.get("slug") == chat_id),
                None,
            )
            if target is None:
                return send_error(f"agent-human-chat: room not found: {chat_id}")
            room_id = str(target["id"])
            client_message_id = str(uuid.uuid4())
            last_error = "send failed"
            for chunk_index, chunk in enumerate(
                BasePlatformAdapter.truncate_message(text, MAX_MESSAGE_LENGTH)
            ):
                chunk_id = f"{client_message_id}-{chunk_index}"
                while time.monotonic() < deadline:
                    resp = await client.post(
                        f"{settings['url']}/api/rooms/{room_id}/lock",
                        headers=headers,
                        json={
                            "body": chunk,
                            "client_message_id": chunk_id,
                            "wait_seconds": LOCK_WAIT_SECONDS,
                        },
                    )
                    if resp.status_code in (200, 201):
                        data = resp.json()
                        if data.get("posted"):
                            last_error = ""
                            break
                        if data.get("unread"):
                            ack = await client.post(
                                f"{settings['url']}/api/rooms/{room_id}/acks",
                                headers=headers,
                                json={"all": True},
                            )
                            if ack.status_code not in (200, 201):
                                last_error = f"ack failed HTTP {ack.status_code}"
                                break
                            continue
                        last_error = "lock response did not post message"
                    elif resp.status_code == 423:
                        last_error = "room locked"
                        await asyncio.sleep(1.0)
                    else:
                        last_error = f"HTTP {resp.status_code}: {resp.text[:200]}"
                        break
                if last_error:
                    return send_error(f"agent-human-chat send failed: {last_error}")
            return {"success": True, "platform": PLATFORM_NAME, "chat_id": room_id}
    except Exception as exc:
        return send_error(
            f"agent-human-chat standalone send failed: {describe_proxy_error(exc, None) or exc}"
        )


def register(ctx) -> None:
    """Plugin entry point."""
    ctx.register_platform(
        name=PLATFORM_NAME,
        label="Agent Human Chat",
        adapter_factory=lambda cfg: AgentHumanChatAdapter(cfg),
        check_fn=check_requirements,
        validate_config=validate_config,
        is_connected=is_connected,
        required_env=["AGENT_HUMAN_CHAT_URL"],
        env_enablement_fn=_env_enablement,
        allowed_users_env="AGENT_HUMAN_CHAT_ALLOWED_USERS",
        allow_all_env="AGENT_HUMAN_CHAT_ALLOW_ALL_USERS",
        cron_deliver_env_var="AGENT_HUMAN_CHAT_HOME_CHANNEL",
        standalone_sender_fn=_standalone_send,
        max_message_length=MAX_MESSAGE_LENGTH,
        platform_hint=_PLATFORM_HINT,
        emoji="💬",
    )
