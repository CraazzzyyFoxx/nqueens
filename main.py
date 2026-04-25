from __future__ import annotations

import json
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from orchestrator import SessionOrchestrator


@asynccontextmanager
async def lifespan(app: FastAPI):
    orchestrator = SessionOrchestrator()
    await orchestrator.connect()
    app.state.orchestrator = orchestrator
    try:
        yield
    finally:
        await orchestrator.close()


app = FastAPI(title="N-Queens Multi-Agent System", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.websocket("/ws/solve")
async def websocket_solve(ws: WebSocket):
    await ws.accept()
    orchestrator: SessionOrchestrator = ws.app.state.orchestrator

    try:
        data = await ws.receive_text()
        params = json.loads(data)
        session = await orchestrator.start_session(ws, params)
        await orchestrator.stream_session(session)

    except WebSocketDisconnect:
        active_session = orchestrator.active_session
        if active_session is not None and active_session.websocket is ws:
            with suppress(Exception):
                await orchestrator.cancel_session(active_session)
            with suppress(Exception):
                await orchestrator.finish_session(active_session)
    except Exception as e:
        try:
            await ws.send_json({"type": "error", "message": str(e)})
        except Exception:
            pass
        active_session = orchestrator.active_session
        if active_session is not None and active_session.websocket is ws:
            with suppress(Exception):
                await orchestrator.cancel_session(active_session)
            with suppress(Exception):
                await orchestrator.finish_session(active_session)


@app.get("/api/health")
async def health():
    orchestrator: SessionOrchestrator = app.state.orchestrator
    return orchestrator.health_payload()
