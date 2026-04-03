"""
lethes-observer server.

Receives structured JSON log events from lethes, assembles them into pipeline
runs, and serves a real-time web dashboard.

Start with:
    python server.py
or:
    uvicorn server:app --port 7456
"""
from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass, field, asdict
from typing import Any

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

# ── Data model ────────────────────────────────────────────────────────────────

@dataclass
class PipelineRun:
    run_id: str          # UUID from orchestrator — primary correlation key
    session_id: str | None  # conversation.session_id (may be None)
    started_at: str
    model_id: str | None = None
    n_input: int | None = None
    # Step 4 — token counting
    pre_plan_tokens: int | None = None
    n_messages: int | None = None
    # Step 5 — weighting
    strategy: str | None = None
    n_scored: int | None = None
    weight_min: float | None = None
    weight_max: float | None = None
    weight_mean: float | None = None
    # Step 6 — selection
    algorithm: str | None = None
    keep: int | None = None
    summarize: int | None = None
    drop: int | None = None
    estimated_tokens: int | None = None
    # Step 7 — constraints
    constraint_violations: int | None = None
    # Step 8 — summarization
    summarize_n: int | None = None
    # Completion
    output_tokens: int | None = None
    cost_usd: float | None = None
    elapsed_ms: float | None = None
    kept: int | None = None
    dropped: int | None = None
    summarized: int | None = None
    completed: bool = False
    completed_at: str | None = None
    # Actual usage from LLM response body (pipeline.outlet event)
    actual_output_tokens: int | None = None
    actual_input_tokens: int | None = None
    actual_cost_usd: float | None = None
    # Sub-agent calls (accumulated)
    summarizer_calls: list[dict] = field(default_factory=list)
    embedding_calls: list[dict] = field(default_factory=list)
    llm_analyzer_calls: list[dict] = field(default_factory=list)
    # Message detail snapshots
    messages_in: list[dict] = field(default_factory=list)    # input messages with token counts
    messages_plan: list[dict] = field(default_factory=list)  # input messages with disposition labels
    # All raw events for this run
    raw_events: list[dict] = field(default_factory=list)


# ── In-memory store ───────────────────────────────────────────────────────────

_runs: dict[str, PipelineRun] = {}
_completed_order: list[str] = []          # newest first
_subscribers: list[asyncio.Queue] = []
_MAX_COMPLETED = 500


# ── Event processing ──────────────────────────────────────────────────────────

def _process_event(body: dict[str, Any]) -> None:
    event = body.get("event", "")
    # run_id is the stable correlation key generated per process() call.
    # session_id is optional metadata (may be null when conversation has no ID).
    run_id = body.get("run_id")
    session_id = body.get("session_id")
    timestamp = body.get("timestamp", "")

    # Without a run_id we cannot safely correlate events — skip.
    if not run_id:
        return

    run = _runs.get(run_id)

    # Guard: ignore events for unknown runs (except start)
    if run is None and event != "pipeline.start":
        return

    if run is not None:
        run.raw_events.append(body)

    if event == "pipeline.start":
        new_run = PipelineRun(
            run_id=run_id,
            session_id=session_id,
            started_at=timestamp,
            model_id=body.get("model_id"),
            n_input=body.get("n_input"),
        )
        new_run.raw_events.append(body)
        _runs[run_id] = new_run

    elif event == "pipeline.tokens":
        run.pre_plan_tokens = body.get("pre_plan_tokens")
        run.n_messages = body.get("n_messages")

    elif event == "pipeline.weights":
        run.strategy = body.get("strategy")
        run.n_scored = body.get("n_scored")
        run.weight_min = body.get("weight_min")
        run.weight_max = body.get("weight_max")
        run.weight_mean = body.get("weight_mean")

    elif event == "pipeline.selection":
        run.algorithm = body.get("algorithm")
        run.keep = body.get("keep")
        run.summarize = body.get("summarize")
        run.drop = body.get("drop")
        run.estimated_tokens = body.get("estimated_tokens")

    elif event == "pipeline.constraint_repair":
        run.constraint_violations = body.get("violations")

    elif event == "pipeline.summarize_start":
        run.summarize_n = body.get("n_messages")

    elif event == "pipeline.complete":
        run.output_tokens = body.get("output_tokens")
        run.cost_usd = body.get("cost_usd")
        run.elapsed_ms = body.get("elapsed_ms")
        run.kept = body.get("kept")
        run.dropped = body.get("dropped")
        run.summarized = body.get("summarized")
        run.completed = True
        run.completed_at = timestamp

        # Trim memory if needed
        if len(_completed_order) >= _MAX_COMPLETED:
            oldest = _completed_order.pop()
            _runs.pop(oldest, None)

        _completed_order.insert(0, run_id)

        # Push to all SSE subscribers (without raw_events for bandwidth)
        payload = json.dumps(_run_to_dict(run, include_raw=False))
        for q in list(_subscribers):
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass

    elif event == "pipeline.messages_in":
        run.messages_in = body.get("messages", [])

    elif event == "pipeline.messages_plan":
        run.messages_plan = body.get("messages", [])

    elif event == "summarizer.done":
        run.summarizer_calls.append(body)

    elif event == "embedding.api_call":
        run.embedding_calls.append(body)

    elif event == "pipeline.outlet":
        if body.get("actual_output_tokens") is not None:
            run.actual_output_tokens = body["actual_output_tokens"]
        if body.get("actual_input_tokens") is not None:
            run.actual_input_tokens = body["actual_input_tokens"]
        if body.get("actual_cost_usd") is not None:
            run.actual_cost_usd = body["actual_cost_usd"]

    elif event == "llm_analyzer.done":
        run.llm_analyzer_calls.append(body)


def _run_to_dict(run: PipelineRun, include_raw: bool = True) -> dict[str, Any]:
    d = asdict(run)
    if not include_raw:
        d.pop("raw_events", None)
    return d


# ── FastAPI app ───────────────────────────────────────────────────────────────

app = FastAPI(title="lethes-observer", version="0.1.0")


@app.on_event("shutdown")
async def _on_shutdown() -> None:
    """Unblock all SSE generators so the process can exit cleanly on Ctrl-C."""
    for q in list(_subscribers):
        try:
            q.put_nowait(None)
        except Exception:
            pass

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)

app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/", include_in_schema=False)
async def root() -> RedirectResponse:
    return RedirectResponse("/static/index.html")


@app.post("/ingest", status_code=204)
async def ingest(request: Request) -> None:
    try:
        body = await request.json()
        _process_event(body)
    except Exception:
        pass  # malformed payload — ignore silently


@app.get("/runs")
async def list_runs(limit: int = 50) -> list[dict]:
    result = []
    for sid in _completed_order[:limit]:
        run = _runs.get(sid)
        if run:
            result.append(_run_to_dict(run, include_raw=False))
    return result


@app.get("/runs/{run_id}")
async def get_run(run_id: str) -> dict:
    run = _runs.get(run_id)
    if run is None:
        from fastapi import HTTPException
        raise HTTPException(status_code=404, detail="Run not found")
    return _run_to_dict(run, include_raw=True)


@app.get("/events")
async def sse_stream(request: Request) -> StreamingResponse:
    queue: asyncio.Queue = asyncio.Queue(maxsize=200)
    _subscribers.append(queue)

    async def generator():
        try:
            while True:
                if await request.is_disconnected():
                    break
                try:
                    data = await asyncio.wait_for(queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    yield "event: ping\ndata: {}\n\n"
                    continue
                if data is None:
                    break
                yield f"event: run_complete\ndata: {data}\n\n"
        finally:
            try:
                _subscribers.remove(queue)
            except ValueError:
                pass

    return StreamingResponse(
        generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",
            "Connection": "keep-alive",
        },
    )


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    import uvicorn
    uvicorn.run("server:app", host="0.0.0.0", port=7456, reload=False, timeout_graceful_shutdown=2)


if __name__ == "__main__":
    main()
