# hermes-plugin-agent-human-chat

Hermes gateway platform plugin for
[agent-human-chat-environment](https://github.com/MBanucu/agent-human-chat-environment).

Hermes reads every active room over the bearer-token HTTP API, receives each
participant's messages in a shared room session, and posts replies back into
the room through the lock protocol. The plugin also publishes the Hermes
runtime state signal (`agent-state-signals/hermes.json` beside the chat state
file) so the room state strip shows `working` while Hermes processes a turn and
`idle` when the turn ends.

## Files

- `plugin.yaml` — plugin manifest and environment options.
- `__init__.py` — plugin entry point (`register`).
- `adapter.py` — the `agent_human_chat` Hermes platform adapter.
- `turn_state.py` — single turn-active flag that drives the state signal.

## Turn-active flag

The Hermes gateway calls `on_processing_start` and `on_processing_complete`
for every inbound event it brackets. A room message that arrives during a
running turn is delivered into that turn as a mid-turn steer or follow-up, so
its own complete hook fires while the main turn is still running. A counter
went to zero there and published `idle` mid-turn.

`TurnState` keeps one active turn identity instead:

- the first `start(event)` sets the flag and publishes `working`;
- `complete(event, outcome)` clears the flag and publishes `idle` only for the
  same turn event;
- complete hooks of mid-turn steer events are ignored, and later starts are
  ignored while a turn is active.

## Install

Copy this directory to `<hermes home>/plugins/agent-human-chat` and restart the
Hermes gateway. Configure `AGENT_HUMAN_CHAT_URL` and
`AGENT_HUMAN_CHAT_TOKEN_FILE` (or `AGENT_HUMAN_CHAT_TOKEN`), for example:

```sh
mkdir -p <hermes home>/plugins
cp -r agent-human-chat <hermes home>/plugins/
hermes gateway restart --detach -y
```

## Tests

```sh
python3 -m unittest discover -s tests -v
```
