# VikoFinAlly — AI Trading Workstation

An AI-powered trading workstation: it streams live market prices, lets you trade a simulated $10,000 portfolio, and includes an LLM chat assistant that can analyse positions and execute trades for you.

**Status:** planning. The application has not been built yet.

## Stack

- **Frontend:** Next.js (TypeScript, static export), Tailwind CSS
- **Backend:** FastAPI (Python, uv), Server-Sent Events for live prices
- **Database:** PostgreSQL 17 with SQLAlchemy 2.x and Alembic
- **AI:** LiteLLM via OpenRouter
- **Runtime:** Docker Compose (app + db) on port 8000

## Documentation

- [`planning/PLAN.md`](planning/PLAN.md): full project specification
- [`planning/`](planning/): market data design and API notes
- [`.claude/rules/database.md`](.claude/rules/database.md): database schema rules
- [`CLAUDE.md`](CLAUDE.md): implementation status and decisions for coding agents
