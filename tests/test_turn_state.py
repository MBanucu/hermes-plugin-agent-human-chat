"""Tests for the single turn-active flag that drives the Hermes state signal."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from turn_state import TurnState  # noqa: E402


class FakeEvent:
    def __init__(self, message_id: str | None = None):
        self.message_id = message_id
        self.raw_message = None


class TurnStateTest(unittest.TestCase):
    def setUp(self) -> None:
        self.published: list[str] = []
        self.state = TurnState(self.published.append)

    def test_turn_start_publishes_working_and_end_publishes_idle(self) -> None:
        event = FakeEvent("room:initial:3549")
        self.state.start(event)
        self.assertTrue(self.state.active)
        self.assertEqual(self.published, ["working"])
        self.state.complete(event, "success")
        self.assertFalse(self.state.active)
        self.assertEqual(self.published, ["working", "idle"])

    def test_mid_turn_steer_complete_does_not_publish_idle(self) -> None:
        main = FakeEvent("room:initial:3549")
        steer = FakeEvent("room:initial:3555")
        self.state.start(main)
        # The steer message's own bracket starts and completes mid-turn.
        self.state.start(steer)
        self.state.complete(steer, "success")
        self.assertTrue(self.state.active)
        self.assertEqual(self.published, ["working"])
        # Only the main turn's complete ends the turn.
        self.state.complete(main, "success")
        self.assertFalse(self.state.active)
        self.assertEqual(self.published, ["working", "idle"])

    def test_complete_without_start_is_ignored(self) -> None:
        self.state.complete(FakeEvent("room:initial:3555"), "success")
        self.assertEqual(self.published, [])
        self.assertFalse(self.state.active)

    def test_duplicate_complete_is_ignored(self) -> None:
        event = FakeEvent("room:initial:3549")
        self.state.start(event)
        self.state.complete(event, "success")
        self.state.complete(event, "success")
        self.assertEqual(self.published, ["working", "idle"])

    def test_duplicate_start_for_active_turn_publishes_once(self) -> None:
        main = FakeEvent("room:initial:3549")
        other = FakeEvent("room:initial:3556")
        self.state.start(main)
        self.state.start(other)
        self.assertTrue(self.state.active)
        self.assertEqual(self.published, ["working"])
        # Completing the ignored event must not end the main turn.
        self.state.complete(other, "success")
        self.assertTrue(self.state.active)
        self.state.complete(main, "success")
        self.assertEqual(self.published, ["working", "idle"])

    def test_event_without_message_id_uses_event_identity(self) -> None:
        main = FakeEvent()
        other = FakeEvent()
        self.state.start(main)
        self.state.complete(other, "success")
        self.assertTrue(self.state.active)
        self.assertEqual(self.published, ["working"])
        self.state.complete(main, "success")
        self.assertEqual(self.published, ["working", "idle"])

    def test_reset_then_late_complete_publishes_nothing(self) -> None:
        event = FakeEvent("room:initial:3549")
        self.state.start(event)
        self.state.reset()
        self.assertFalse(self.state.active)
        self.state.complete(event, "success")
        self.assertEqual(self.published, ["working"])

    def test_next_turn_after_idle_publishes_again(self) -> None:
        first = FakeEvent("room:initial:3549")
        second = FakeEvent("room:initial:3570")
        self.state.start(first)
        self.state.complete(first, "success")
        self.state.start(second)
        self.assertTrue(self.state.active)
        self.assertEqual(self.published, ["working", "idle", "working"])
        self.state.complete(second, "success")
        self.assertEqual(self.published, ["working", "idle", "working", "idle"])


if __name__ == "__main__":
    unittest.main()
