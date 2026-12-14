# VikoFinAlly — AI Trading Workstation

## Project Specification

## 1. Vision

FinAlly (Finance Ally) is a visually stunning AI-powered trading workstation that streams live market data, lets users trade a simulated portfolio, and integrates an LLM chat assistant that can analyze positions and execute trades on the user's behalf. It looks and feels like a modern Bloomberg terminal with an AI copilot.

This is the capstone project for an agentic AI coding course. It is built entirely by Coding Agents demonstrating how orchestrated AI agents can produce a production-quality full-stack application. Agents interact through files in `planning/`.

## 2. User Experience

### First Launch

The user runs the start script for their platform, which starts the app and its PostgreSQL database with docker compose. A browser opens to `http://localhost:8000`. No login, no signup. They immediately see:

- A watchlist of 10 default tickers with live-updating prices in a grid
- $10,000 in virtual cash
- A dark, data-rich trading terminal aesthetic
- An AI chat panel ready to assist

### What the User Can Do

- **Watch prices stream** — prices flash green (uptick) or red (downtick) with subtle CSS animations that fade
- **View sparkline mini-charts** — price action beside each ticker in the watchlist, accumulated on the frontend from the SSE stream since page load (sparklines fill in progressively)
- **Click a ticker** to see a larger detailed chart in the main chart area
- **Buy and sell shares** — market orders only, instant fill at current price, no fees, no confirmation dialog
- **Monitor their portfolio** — a heatmap (treemap) showing positions sized by weight and colored by P&L, plus a P&L chart tracking total portfolio value over time
- **View a positions table** — ticker, quantity, average cost, current price, unrealized P&L, % change
- **Chat with the AI assistant** — ask about their portfolio, get analysis, and have the AI execute trades and manage the watchlist through natural language
- **Manage the watchlist** — add/remove tickers manually or via the AI chat

### Visual Design

- **Dark theme**: backgrounds around `#0d1117` or `#1a1a2e`, muted gray borders, no pure black
- **Price flash animations**: brief green/red background highlight on price change, fading over ~500ms via CSS transitions
- **Connection status indicator**: a small colored dot (green = connected, yellow = reconnecting, red = disconnected) visible in the header
- **Professional, data-dense layout**: inspired by Bloomberg/trading terminals — every pixel earns its place
- **Responsive but desktop-first**: optimized for wide screens, functional on tablet

### Color Scheme
- Accent Yellow: `#ecad0a`
- Blue Primary: `#209dd7`
- Purple Secondary: `#753991` (submit buttons)

## 3. Architecture Overview

### Two Compose Services, Single Port

```
┌─────────────────────────────────────────────────┐
│  app service (port 8000)                        │
│                                                 │
│  FastAPI (Python/uv)                            │
│  ├── /api/*          REST endpoints             │
│  ├── /api/stream/*   SSE streaming              │
│  └── /*              Static file serving        │
│                      (Next.js export)           │
│                                                 │
│  Background task: market data polling/sim       │
│  Entrypoint: alembic upgrade head → uvicorn     │
└───────────────────────┬─────────────────────────┘
                        │ DATABASE_URL (psycopg 3)
┌───────────────────────┴─────────────────────────┐
│  db service: PostgreSQL 17 (internal only)      │
│  Data in named volume `finally-pgdata`          │
└─────────────────────────────────────────────────┘
```

- **Frontend**: Next.js with TypeScript, built as a static export (`output: 'export'`), served by FastAPI as static files
- **Backend**: FastAPI (Python), managed as a `uv` project
- **Database**: PostgreSQL 17 in its own compose service, data in the named Docker volume `finally-pgdata`. The backend uses SQLAlchemy 2.x mapped models with an async engine and the psycopg 3 driver (`postgresql+psycopg://`); the same URL works for Alembic's sync engine. The schema changes only through Alembic migrations (see §7 and `.claude/rules/database.md`)
- **Real-time data**: Server-Sent Events (SSE) — simpler than WebSockets, one-way server→client push, works everywhere
- **AI integration**: LiteLLM → OpenRouter (Cerebras for fast inference), with structured outputs for trade execution
- **Market data**: Environment-variable driven — simulator by default, real data via Massive API if key provided

### Why These Choices

| Decision | Rationale |
|---|---|
| SSE over WebSockets | One-way push is all we need; simpler, no bidirectional complexity, universal browser support |
| Static Next.js export | Single origin, no CORS issues, one port, one container, simple deployment |
| PostgreSQL + Alembic | Real constraints and versioned migrations, follows the shared database conventions, ready for multi-user later without a database switch |
| Docker compose (app + db) | Students still run one start script; compose starts Postgres, waits for its health check, then starts the app |
| uv for Python | Fast, modern Python project management; reproducible lockfile; what students should learn |
| Market orders only | Eliminates order book, limit order logic, partial fills — dramatically simpler portfolio math |

---

## 4. Directory Structure

```
finally/
├── frontend/                 # Next.js TypeScript project (static export)
├── backend/                  # FastAPI uv project (Python)
│   ├── app/
│   │   ├── api/              # Routes; api/schemas.py holds Pydantic schemas
│   │   ├── services/         # Business logic
│   │   └── repositories/     # Data access; models.py holds SQLAlchemy mapped models
│   ├── alembic/              # Migrations (schema and seed data)
│   ├── alembic.ini
│   ├── entrypoint.sh         # alembic upgrade head, then uvicorn
│   └── tests/                # unit/, api/, integration/
├── planning/                 # Project-wide documentation for agents
│   ├── PLAN.md               # This document
│   └── ...                   # Additional agent reference docs
├── scripts/
│   ├── start-mac.sh          # docker compose up (macOS)
│   ├── stop-mac.sh           # docker compose down (macOS)
│   ├── start-linux.sh        # docker compose up (Linux)
│   ├── stop-linux.sh         # docker compose down (Linux)
│   ├── start-windows.ps1     # docker compose up (Windows PowerShell)
│   └── stop-windows.ps1      # docker compose down (Windows PowerShell)
├── test/                     # Playwright E2E tests + docker-compose.test.yml
├── .claude/rules/database.md # Database rule: schema source of truth, kept in sync with migrations
├── Dockerfile                # Multi-stage build (Node → Python)
├── docker-compose.yml        # app + db services, named volume finally-pgdata
├── .env                      # Environment variables (gitignored)
├── .env.example              # Committed template for .env
└── .gitignore
```

### Key Boundaries

- **`frontend/`** is a self-contained Next.js project. It knows nothing about Python. It talks to the backend via `/api/*` endpoints and `/api/stream/*` SSE endpoints. Internal structure is up to the Frontend Engineer agent.
- **`backend/`** is a self-contained uv project with its own `pyproject.toml`. It owns all server logic including the SQLAlchemy models, migrations, seed data, API routes, SSE streaming, market data, and LLM integration. It follows the layering in `~/.claude/rules/python-conventions.md`: routes in `api/`, business logic in `services/`, data access in `repositories/`.
- **`backend/alembic/`** holds every schema change and the default seed data as Alembic migrations. Nothing creates tables at runtime (`Base.metadata.create_all()` is not used).
- **`.claude/rules/database.md`** documents every table, column, constraint, index and invariant. It is updated in the same change as each migration.
- **Database files** live only in the named Docker volume `finally-pgdata`, mounted into the `db` service. There is no database directory in the repo.
- **`planning/`** contains project-wide documentation, including this plan. All agents reference files here as the shared contract.
- **`test/`** contains Playwright E2E tests and supporting infrastructure (e.g., `docker-compose.test.yml`). Unit tests live within `frontend/` and `backend/` respectively, following each framework's conventions.
- **`scripts/`** contains start/stop scripts that wrap Docker commands.

---

## 5. Environment Variables

```bash
# Required: OpenRouter API key for LLM chat functionality
OPENROUTER_API_KEY=your-openrouter-api-key-here

# Optional: Massive (Polygon.io) API key for real market data
# If not set, the built-in market simulator is used (recommended for most users)
MASSIVE_API_KEY=

# Optional: Set to "true" for deterministic mock LLM responses (testing)
LLM_MOCK=false

# Required: PostgreSQL credentials (used by the db service and in DATABASE_URL)
POSTGRES_USER=finally
POSTGRES_PASSWORD=change-me
POSTGRES_DB=finally

# Required: connection string for the backend and Alembic (host is the compose service name)
DATABASE_URL=postgresql+psycopg://finally:change-me@db:5432/finally
```

### Behavior

- If `MASSIVE_API_KEY` is set and non-empty → backend uses Massive REST API for market data
- If `MASSIVE_API_KEY` is absent or empty → backend uses the built-in market simulator
- If `LLM_MOCK=true` → backend returns deterministic mock LLM responses (for E2E tests)
- The backend reads `.env` from the project root through compose's `env_file`
- The backend and Alembic read the connection string only from `DATABASE_URL`; credentials are never hard-coded and live only in the git-ignored `.env` (`.env.example` holds placeholders)
- The Postgres image reads `POSTGRES_*` only when its volume is empty. Changing the password later means changing it inside Postgres (`ALTER USER`) or recreating the volume

---

## 6. Market Data

### Two Implementations, One Interface

Both the simulator and the Massive client implement the same abstract interface. The backend selects which to use based on the environment variable. All downstream code (SSE streaming, price cache, frontend) is agnostic to the source.

### Simulator (Default)

- Generates prices using geometric Brownian motion (GBM) with configurable drift and volatility per ticker
- Updates at ~500ms intervals
- Correlated moves across tickers (e.g., tech stocks move together)
- Occasional random "events" — sudden 2-5% moves on a ticker for drama
- Starts from realistic seed prices (e.g., AAPL ~$190, GOOGL ~$175, etc.)
- Runs as an in-process background task — no external dependencies

### Massive API (Optional)

- REST API polling (not WebSocket) — simpler, works on all tiers
- Polls for the union of all watched tickers on a configurable interval
- Free tier (5 calls/min): poll every 15 seconds
- Paid tiers: poll every 2-15 seconds depending on tier
- Parses REST response into the same format as the simulator

### Shared Price Cache

- A single background task (simulator or Massive poller) writes to an in-memory price cache
- The cache holds the latest price, previous price, and timestamp for each ticker
- SSE streams read from this cache and push updates to connected clients
- This architecture supports future multi-user scenarios without changes to the data layer

### SSE Streaming

- Endpoint: `GET /api/stream/prices`
- Long-lived SSE connection; client uses native `EventSource` API
- Server pushes price updates for all tickers known to the system at a regular cadence (~500ms) — in the single-user model this is equivalent to the user's watchlist
- Each SSE event contains ticker, price, previous price, timestamp, and change direction
- Client handles reconnection automatically (EventSource has built-in retry)

---

## 7. Database

PostgreSQL 17, accessed through SQLAlchemy 2.x and changed only through Alembic. The user-level rules in `~/.claude/rules/database.md` and `~/.claude/rules/python-conventions.md` apply; the project rule `.claude/rules/database.md` is the source of truth for the schema and wins where they differ.

### Migrations at Startup

The `app` container starts only after the `db` health check passes. Its entrypoint runs `alembic upgrade head`, then starts uvicorn. This means:

- No manual database setup: a fresh volume is migrated and seeded on first start
- Repeat startup is safe: Alembic applies only migrations not yet recorded, so existing rows are never overwritten
- The default seed data (below) is inserted by a data migration, so it runs exactly once per database
- Nothing calls `Base.metadata.create_all()`; every schema change is a new migration, and `.claude/rules/database.md` is updated in the same change

### Sessions and Data Access

- Routes get an `AsyncSession` from one request-scoped dependency, `get_session`. It commits after the route returns and before the response is sent, and rolls back if the route raises.
- Background tasks (30-second portfolio snapshots, the startup load of `watchlist ∪ positions` for the market source) open and close their own session explicitly with `async with session_factory() as session:`.
- Dependencies flow routes → services → repositories. Repositories use mapped models with `select()`, `insert()`, `update()` and `delete()`; no handwritten SQL for ordinary reads and writes.
- Money and quantities are `Decimal` in services and `NUMERIC` in the database. Prices from the in-memory cache (floats) are converted with `Decimal(str(price))` before they are stored. The API serialises them as JSON numbers.

### Schema

The single-user model uses `user_id = 'default'` everywhere. `user_id` is a foreign key to `users_profile.id`, so multi-user support later needs a migration only for auth-related additions. Full detail, indexes and the reasons for each choice are in `.claude/rules/database.md`.

| Table | Columns | Constraints and indexes |
|---|---|---|
| `users_profile` | `id` TEXT PK (default `'default'`), `cash_balance` NUMERIC(14,2) NOT NULL (default `10000.00`), `created_at` TIMESTAMPTZ NOT NULL (default `now()`) | CHECK `cash_balance >= 0` |
| `watchlist` | `id` UUID PK, `user_id` TEXT NOT NULL (default `'default'`), `ticker` VARCHAR(10) NOT NULL, `added_at` TIMESTAMPTZ NOT NULL | FK `user_id` → `users_profile.id`; UNIQUE `(user_id, ticker)` |
| `positions` | `id` UUID PK, `user_id` TEXT NOT NULL, `ticker` VARCHAR(10) NOT NULL, `quantity` NUMERIC(18,6) NOT NULL, `avg_cost` NUMERIC(18,6) NOT NULL, `updated_at` TIMESTAMPTZ NOT NULL | FK `user_id`; UNIQUE `(user_id, ticker)`; CHECK `quantity > 0`; CHECK `avg_cost > 0` |
| `trades` | `id` UUID PK, `user_id` TEXT NOT NULL, `ticker` VARCHAR(10) NOT NULL, `side` TEXT NOT NULL, `quantity` NUMERIC(18,6) NOT NULL, `price` NUMERIC(14,2) NOT NULL, `executed_at` TIMESTAMPTZ NOT NULL | FK `user_id`; CHECK `side IN ('buy','sell')`; CHECK `quantity > 0`; CHECK `price > 0`; index `(user_id, executed_at)` |
| `portfolio_snapshots` | `id` UUID PK, `user_id` TEXT NOT NULL, `total_value` NUMERIC(16,2) NOT NULL, `recorded_at` TIMESTAMPTZ NOT NULL | FK `user_id`; CHECK `total_value >= 0`; index `(user_id, recorded_at)` |
| `chat_messages` | `id` UUID PK, `user_id` TEXT NOT NULL, `role` TEXT NOT NULL, `content` TEXT NOT NULL, `actions` JSONB NULL, `created_at` TIMESTAMPTZ NOT NULL | FK `user_id`; CHECK `role IN ('user','assistant')`; index `(user_id, created_at)` |

- UUID primary keys are generated by the app (`uuid.uuid4`) and every `user_id` defaults to `'default'`.
- `positions` holds one row per ticker per user; the row is deleted when a sell brings its quantity to zero.
- `trades` is append-only: rows are never updated or deleted.
- `portfolio_snapshots` is written every 30 seconds by a background task and immediately after each trade.
- `chat_messages.actions` holds the trades executed and watchlist changes made for an assistant message; it is null for user messages.

### Default Seed Data

Inserted by a data migration:

- One user profile: `id='default'`, `cash_balance=10000.00`
- Ten watchlist entries: AAPL, GOOGL, MSFT, AMZN, TSLA, NVDA, META, JPM, V, NFLX

---

## 8. API Endpoints

### Market Data
| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/stream/prices` | SSE stream of live price updates |

### Portfolio
| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/portfolio` | Current positions, cash balance, total value, unrealized P&L |
| POST | `/api/portfolio/trade` | Execute a trade: `{ticker, quantity, side}` |
| GET | `/api/portfolio/history` | Portfolio value snapshots over time (for P&L chart) |

### Watchlist
| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/watchlist` | Current watchlist tickers with latest prices |
| POST | `/api/watchlist` | Add a ticker: `{ticker}` |
| DELETE | `/api/watchlist/{ticker}` | Remove a ticker |

### Chat
| Method | Path | Description |
|--------|------|-------------|
| POST | `/api/chat` | Send a message, receive complete JSON response (message + executed actions) |

### System
| Method | Path | Description |
|--------|------|-------------|
| GET | `/api/health` | Health check (for Docker/deployment) |

---

## 9. LLM Integration

When writing code to make calls to LLMs, use cerebras-inference skill to use LiteLLM via OpenRouter to the `openrouter/openai/gpt-oss-120b` model with Cerebras as the inference provider. Structured Outputs should be used to interpret the results.

There is an OPENROUTER_API_KEY in the .env file in the project root.

### How It Works

When the user sends a chat message, the backend:

1. Loads the user's current portfolio context (cash, positions with P&L, watchlist with live prices, total portfolio value)
2. Loads recent conversation history from the `chat_messages` table
3. Constructs a prompt with a system message, portfolio context, conversation history, and the user's new message
4. Calls the LLM via LiteLLM → OpenRouter, requesting structured output, using the cerebras-inference skill
5. Parses the complete structured JSON response
6. Auto-executes any trades or watchlist changes specified in the response
7. Stores the message and executed actions in `chat_messages`
8. Returns the complete JSON response to the frontend (no token-by-token streaming — Cerebras inference is fast enough that a loading indicator is sufficient)

### Structured Output Schema

The LLM is instructed to respond with JSON matching this schema:

```json
{
  "message": "Your conversational response to the user",
  "trades": [
    {"ticker": "AAPL", "side": "buy", "quantity": 10}
  ],
  "watchlist_changes": [
    {"ticker": "PYPL", "action": "add"}
  ]
}
```

- `message` (required): The conversational text shown to the user
- `trades` (optional): Array of trades to auto-execute. Each trade goes through the same validation as manual trades (sufficient cash for buys, sufficient shares for sells)
- `watchlist_changes` (optional): Array of watchlist modifications

### Auto-Execution

Trades specified by the LLM execute automatically — no confirmation dialog. This is a deliberate design choice:
- It's a simulated environment with fake money, so the stakes are zero
- It creates an impressive, fluid demo experience
- It demonstrates agentic AI capabilities — the core theme of the course

If a trade fails validation (e.g., insufficient cash), the error is included in the chat response so the LLM can inform the user.

### System Prompt Guidance

The LLM should be prompted as "FinAlly, an AI trading assistant" with instructions to:
- Analyze portfolio composition, risk concentration, and P&L
- Suggest trades with reasoning
- Execute trades when the user asks or agrees
- Manage the watchlist proactively
- Be concise and data-driven in responses
- Always respond with valid structured JSON

### LLM Mock Mode

When `LLM_MOCK=true`, the backend returns deterministic mock responses instead of calling OpenRouter. This enables:
- Fast, free, reproducible E2E tests
- Development without an API key
- CI/CD pipelines

---

## 10. Frontend Design

### Layout

The frontend is a single-page application with a dense, terminal-inspired layout. The specific component architecture and layout system is up to the Frontend Engineer, but the UI should include these elements:

- **Watchlist panel** — grid/table of watched tickers with: ticker symbol, current price (flashing green/red on change), daily change %, and a sparkline mini-chart (accumulated from SSE since page load)
- **Main chart area** — larger chart for the currently selected ticker, with at minimum price over time. Clicking a ticker in the watchlist selects it here.
- **Portfolio heatmap** — treemap visualization where each rectangle is a position, sized by portfolio weight, colored by P&L (green = profit, red = loss)
- **P&L chart** — line chart showing total portfolio value over time, using data from `portfolio_snapshots`
- **Positions table** — tabular view of all positions: ticker, quantity, avg cost, current price, unrealized P&L, % change
- **Trade bar** — simple input area: ticker field, quantity field, buy button, sell button. Market orders, instant fill.
- **AI chat panel** — docked/collapsible sidebar. Message input, scrolling conversation history, loading indicator while waiting for LLM response. Trade executions and watchlist changes shown inline as confirmations.
- **Header** — portfolio total value (updating live), connection status indicator, cash balance

### Technical Notes

- Use `EventSource` for SSE connection to `/api/stream/prices`
- Canvas-based charting library preferred (Lightweight Charts or Recharts) for performance
- Price flash effect: on receiving a new price, briefly apply a CSS class with background color transition, then remove it
- All API calls go to the same origin (`/api/*`) — no CORS configuration needed
- Tailwind CSS for styling with a custom dark theme

---

## 11. Docker & Deployment

### Multi-Stage Dockerfile

```
Stage 1: Node 20 slim
  - Copy frontend/
  - npm install && npm run build (produces static export)

Stage 2: Python 3.12 slim
  - Install uv
  - Copy backend/ (including alembic/, alembic.ini and entrypoint.sh)
  - uv sync (install Python dependencies from lockfile)
  - Copy frontend build output into a static/ directory
  - Expose port 8000
  - ENTRYPOINT: entrypoint.sh (alembic upgrade head, then exec uvicorn serving the FastAPI app)
```

FastAPI serves the static frontend files and all API routes on port 8000.

### Docker Compose

`docker-compose.yml` at the project root defines two services and one named volume:

- **`db`**: `postgres:17`, `env_file: .env` (reads `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`), data in the named volume `finally-pgdata` mounted at `/var/lib/postgresql/data`, health check with `pg_isready`. No port is published to the host.
- **`app`**: built from the Dockerfile, `env_file: .env`, port `8000:8000`, `depends_on: db: condition: service_healthy`, and a health check on `GET /api/health` so `docker compose up --wait` returns only when the app is ready.

The data survives container restarts, rebuilds and ordinary `docker compose down`. Only `docker compose down --volumes` deletes it.

### Start/Stop Scripts

All scripts work from any directory: they resolve the repo root from the script's own location and pass it to compose as `--project-directory`.

**`scripts/start-mac.sh`** / **`scripts/start-linux.sh`** (POSIX `sh`, `set -eu`) and **`scripts/start-windows.ps1`** (`$ErrorActionPreference = 'Stop'`, passes on `$LASTEXITCODE`):
- Fail with a hint to copy `.env.example` if `.env` is missing
- Run `docker compose up --build --detach --wait`
- Print the app URL (`http://localhost:8000`)

**`scripts/stop-mac.sh`** / **`scripts/stop-linux.sh`** / **`scripts/stop-windows.ps1`**:
- Run `docker compose down`, never with `--volumes`, so the data volume survives

All scripts are idempotent: safe to run multiple times.

### Optional Cloud Deployment

The app image is designed to deploy to AWS App Runner, Render, or any container platform, pointed at a managed PostgreSQL through `DATABASE_URL`; the entrypoint migrates it on start. A Terraform configuration for App Runner may be provided in a `deploy/` directory as a stretch goal, but is not part of the core build.

---

## 12. Testing Strategy

### Unit Tests (within `frontend/` and `backend/`)

**Backend (pytest)**:
- Market data: simulator generates valid prices, GBM math is correct, Massive API response parsing works, both implementations conform to the abstract interface
- Portfolio: trade execution logic, P&L calculations, edge cases (selling more than owned, buying with insufficient cash, selling at a loss)
- LLM: structured output parsing handles all valid schemas, graceful handling of malformed responses, trade validation within chat flow
- API routes: correct status codes, response shapes, error handling
- Persistence: repositories, constraints and seed data against a real database

**Backend test layout** (per `~/.claude/rules/python-conventions.md`):
- `tests/unit/`: pure service and validation tests; the LLM is stubbed at the provider boundary
- `tests/api/`: HTTP contract tests with a fresh app from the app factory and `TestClient` used as a context manager; no Docker, credentials or network
- `tests/integration/`: production models, engine factory and repositories against a real PostgreSQL migrated with `alembic upgrade head`, isolated per test

**Schema change checks** (required before any migration is done, against a real PostgreSQL):
- `alembic upgrade head`, `alembic downgrade base` and `alembic upgrade head` again run cleanly
- `alembic check` reports no drift between models and migrations
- Data survives repeat startup (seed rows are not duplicated or overwritten)
- Constraints reject invalid rows (negative cash, zero quantity, unknown `side` or `role`, duplicate watchlist ticker)
- A saved row survives `docker compose down` and a restart with the named volume

**Frontend (React Testing Library or similar)**:
- Component rendering with mock data
- Price flash animation triggers correctly on price changes
- Watchlist CRUD operations
- Portfolio display calculations
- Chat message rendering and loading state

### E2E Tests (in `test/`)

**Infrastructure**: A separate `docker-compose.test.yml` in `test/` that spins up the `db` service (with its own throwaway volume), the app container and a Playwright container. This keeps browser dependencies out of the production image.

**Environment**: Tests run with `LLM_MOCK=true` by default for speed and determinism.

**Key Scenarios**:
- Fresh start: default watchlist appears, $10k balance shown, prices are streaming
- Add and remove a ticker from the watchlist
- Buy shares: cash decreases, position appears, portfolio updates
- Sell shares: cash increases, position updates or disappears
- Portfolio visualization: heatmap renders with correct colors, P&L chart has data points
- AI chat (mocked): send a message, receive a response, trade execution appears inline
- SSE resilience: disconnect and verify reconnection
