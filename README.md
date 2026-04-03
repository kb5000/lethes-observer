# lethes-observer

Real-time observability server for the [lethes](https://github.com/kb5000/lethes) context management library.

Receives structured log events from lethes pipeline runs, assembles them into complete execution traces, and serves a live web dashboard for inspecting token usage, compression ratios, costs, and per-message dispositions.

---

## What it shows

Each pipeline run is tracked across all stages:

- **Token counting** — input size before and after planning
- **Weighting** — scoring strategy and weight distribution (min / max / mean)
- **Selection** — algorithm used, how many messages were kept / summarized / dropped
- **Constraint repair** — violation counts
- **Summarization** — number of messages summarized
- **Completion** — output tokens, cost (USD), elapsed time, final dispositions
- **Sub-agent calls** — summarizer, embedding API, LLM analyzer

The dashboard updates in real time via Server-Sent Events.

---

## Requirements

- Python 3.11+
- [uv](https://github.com/astral-sh/uv) (recommended) or pip

---

## Installation

```bash
# with uv (recommended)
uv sync

# or with pip
pip install fastapi "uvicorn[standard]"
```

---

## Running the server

```bash
# simplest
python server.py

# or via uvicorn directly
uvicorn server:app --port 7456
```

Then open [http://localhost:7456](http://localhost:7456) in your browser.

The server keeps the last **500 completed runs** in memory. It does not persist data to disk.

---

## Connecting lethes

Add `LethesObserverHandler` to your lethes logging configuration:

```python
from lethes_observer.handler import LethesObserverHandler
from lethes import configure_logging

h = LethesObserverHandler("http://localhost:7456")
configure_logging(level="DEBUG", handlers=[h])
```

`configure_logging` automatically attaches the structlog JSON formatter to any handler that has no formatter set, so no additional setup is required.

### Without lethes (plain stdlib)

```python
import logging
from lethes.observability import make_formatter
from lethes_observer.handler import LethesObserverHandler

h = LethesObserverHandler("http://localhost:7456")
h.setFormatter(make_formatter("json"))
logging.getLogger("lethes").addHandler(h)
```

### Handler options

| Parameter | Default | Description |
|-----------|---------|-------------|
| `url` | `"http://localhost:7456"` | Base URL of the observer server |
| `queue_size` | `1000` | Max buffered log records (excess dropped silently) |
| `timeout` | `2.0` | HTTP POST timeout in seconds |

The handler is non-blocking. Log events are posted from a background daemon thread. All errors (server down, network issues, malformed JSON) are swallowed silently so the handler never disrupts the application.

---

## API

| Method | Path | Description |
|--------|------|-------------|
| `POST` | `/ingest` | Receive a JSON log event (returns 204) |
| `GET` | `/runs?limit=50` | List completed runs, newest first |
| `GET` | `/runs/{run_id}` | Full run detail including raw events |
| `GET` | `/events` | SSE stream — emits `run_complete` on each finished run |
| `GET` | `/` | Redirect to the web dashboard |

---

## Project layout

```
lethes_observer/
├── server.py        # FastAPI server — ingests events, serves API and dashboard
├── handler.py       # stdlib logging.Handler for client-side integration
├── static/
│   └── index.html   # Web dashboard (vanilla JS + Chart.js, dark theme)
└── pyproject.toml
```
