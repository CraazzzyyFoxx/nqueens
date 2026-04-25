from __future__ import annotations

import json
from typing import Any

AGENT_REGISTERED = "agent.registered"

SESSION_ASSIGN = "session.assign"
SESSION_SOLVE = "session.solve"
SESSION_STEP = "session.step"
SESSION_SOLUTION = "session.solution"
SESSION_ERROR = "session.error"
SESSION_DONE = "session.done"
SESSION_CANCEL = "session.cancel"

REGISTRATION_QUEUE = "nqueens.backend.registrations"
EVENT_QUEUE = "nqueens.backend.events"


def encode_message(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def decode_message(body: bytes) -> dict[str, Any]:
    return json.loads(body.decode("utf-8"))
