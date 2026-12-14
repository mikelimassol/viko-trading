# Viko Trading Project - the Finance Ally

All project documentation is in the `planning` directory. The key document is `planning/PLAN.md`, included in full below. Consult the other docs only when required:

- `planning/market_data_design.md`: detailed market data backend design
- `planning/marketinterface.md`, `planning/marketsimulator.md`, `planning/massive_api.md`: market data interface, simulator and Massive API notes
- `.claude/rules/database.md`: schema source of truth, updated in the same change as each migration

**Jira project:** not created yet. None of the existing projects (KAN, SAM1, VIKO = viko-prelegal) is for this repo. Add the key here once it exists.

## Implementation status

Nothing is implemented yet: the repo holds only planning docs and the database rules.

| Area | Ticket | Status | PR |
|---|---|---|---|
| Market data (simulator, Massive client, price cache, SSE) | – | Designed, not built | – |
| Database (models, Alembic migrations, seed data) | – | Rules written, not built | – |
| Portfolio and trading API | – | Not started | – |
| Watchlist API | – | Not started | – |
| LLM chat | – | Not started | – |
| Frontend (Next.js static export) | – | Not started | – |
| Docker, compose and start/stop scripts | – | Not started | – |
| E2E tests (Playwright) | – | Not started | – |

## Decisions and local setup

- PostgreSQL 17 + SQLAlchemy 2.x (async, psycopg 3) + Alembic replaced the original SQLite plan; see `.claude/rules/database.md`.
- This file replaced the old `README.md` (commit e95e681). `planning/MARKET_DATA_SUMMARY.md` and `planning/archive/` no longer exist.

@planning/PLAN.md
