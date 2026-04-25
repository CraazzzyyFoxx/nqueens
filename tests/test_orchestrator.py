from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

try:
    from orchestrator import AgentRecord, SessionOrchestrator
except ModuleNotFoundError:
    AgentRecord = None
    SessionOrchestrator = None


@unittest.skipIf(SessionOrchestrator is None, "runtime dependencies are not installed")
class OrchestratorTests(unittest.IsolatedAsyncioTestCase):
    async def test_reserve_agents_rejects_when_n_exceeds_registered_pool(self) -> None:
        orchestrator = SessionOrchestrator()
        orchestrator.agent_registration_timeout = 0.01
        orchestrator.registered_agents = {
            "agent-1": AgentRecord(agent_id="agent-1", queue_name="q1"),
            "agent-2": AgentRecord(agent_id="agent-2", queue_name="q2"),
        }

        with self.assertRaisesRegex(RuntimeError, "Requested N=3"):
            await orchestrator._reserve_agents(3, "session-1")

    async def test_start_session_rejects_when_another_session_is_active(self) -> None:
        orchestrator = SessionOrchestrator()
        orchestrator.active_session = object()

        with self.assertRaisesRegex(RuntimeError, "Another solve session is already running"):
            await orchestrator.start_session(websocket=object(), params={"n": 4, "task": 1})


if __name__ == "__main__":
    unittest.main()
