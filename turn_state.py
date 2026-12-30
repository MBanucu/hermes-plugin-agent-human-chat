"""Single turn-active flag for the Hermes runtime state signal.

The Hermes gateway calls ``on_processing_start`` and ``on_processing_complete``
for every inbound event it brackets. A room message that arrives during a
running turn is delivered into that turn as a mid-turn steer or follow-up, so
its own complete hook fires while the main turn is still running. A plain
counter then drops to zero and publishes ``idle`` mid-turn; the continued turn
does not fire a new start hook, so the label stays ``idle`` until the turn ends.

This module keeps one active turn identity instead: the first start sets the
flag and publishes ``working``. A complete clears the flag and publishes
``idle`` only when it belongs to the same turn. Complete hooks for other
(mid-turn steer) events are ignored. Any later start while a turn is active is
also ignored, because the turn is already marked working.
"""

from __future__ import annotations

from typing import Any, Callable, Optional


def turn_key(event: Any) -> str:
    """Stable identity for the turn event that opened the processing bracket."""
    message_id = getattr(event, "message_id", None)
    if message_id:
        return f"message:{message_id}"
    raw = getattr(event, "raw_message", None)
    if isinstance(raw, dict) and raw.get("id") is not None:
        return f"message:{raw.get('id')}"
    return f"event:{id(event)}"


class TurnState:
    """Set the turn-active flag at turn start; clear it only for that turn."""

    def __init__(self, publish: Callable[[str], None]):
        self._publish = publish
        self._active_turn: Optional[str] = None

    @property
    def active(self) -> bool:
        return self._active_turn is not None

    def start(self, event: Any) -> None:
        if self._active_turn is not None:
            # A mid-turn steer or follow-up arrived while the turn runs.
            return
        self._active_turn = turn_key(event)
        self._publish("working")

    def complete(self, event: Any, outcome: Any = None) -> None:
        if self._active_turn is None:
            return
        if self._active_turn != turn_key(event):
            # The bracket of a mid-turn steer message, not the running turn.
            return
        self._active_turn = None
        self._publish("idle")

    def reset(self) -> None:
        """Forget the active turn on disconnect; the caller publishes idle."""
        self._active_turn = None
