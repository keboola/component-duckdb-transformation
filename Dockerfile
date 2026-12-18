FROM python:3.13-slim AS base
COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

ARG VENV_BASE=/code/.venvs
WORKDIR /code/
COPY pyproject.toml uv.lock ./

# Venv — runtime deps + duckdb 1.5.2, no dev tools
RUN UV_PROJECT_ENVIRONMENT=$VENV_BASE/duckdb-1.5.2 \
    uv sync --no-group dev --frozen

# LTS venv — runtime deps + duckdb 1.4.4, no dev tools
RUN UV_PROJECT_ENVIRONMENT=$VENV_BASE/duckdb-1.4.4 \
    uv sync --group duckdb-1.4.4 --no-group dev --no-group duckdb-1.5.2 --frozen

# Current version venv — runtime deps + duckdb 2.0.0, no dev tools
RUN UV_PROJECT_ENVIRONMENT=$VENV_BASE/duckdb-2.0.0 \
    uv sync --group duckdb-2.0.0 --no-group dev --no-group duckdb-1.5.2 --frozen

COPY src/ src/


# ── test ──────────────────────────────────────────────────────────────────────

FROM base AS test

ARG VENV_BASE=/code/.venvs

# Extend every DuckDB venv with dev tools (pytest, ruff, ty, pre-commit), so tests run on each version
RUN for venv in $VENV_BASE/duckdb-*; do \
        UV_PROJECT_ENVIRONMENT=$venv \
        uv sync --frozen --no-default-groups --group dev --group "${venv##*/}" || exit 1; \
    done

COPY scripts/ scripts/
COPY tests/ tests/

CMD ["sh", "scripts/build_n_test.sh"]


# ── production ────────────────────────────────────────────────────────────────

FROM base AS production

ARG VENV_BASE=/code/.venvs
ENV UV_PROJECT_ENVIRONMENT=$VENV_BASE/duckdb-1.5.2
ENV UV_NO_CACHE=1

CMD ["uv", "run", "--no-sync", "python", "-u", "/code/src/launcher.py"]
