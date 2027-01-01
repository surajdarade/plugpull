"""FastAPI application exposing the independent effect oracle."""

from __future__ import annotations

import os
import secrets
from pathlib import Path
from threading import Lock
from typing import Any

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from plugpull.sim.oracle.store import OracleStore


def create_app(database_path: str | Path | None = None) -> FastAPI:
    """Create an oracle app backed by a database separate from every SUT ledger.

    Administrative routes are intended for localhost-only development use. If
    ``PLUGPULL_ORACLE_ADMIN_TOKEN`` is set, every admin route requires the same
    value in the ``X-PP-Admin-Token`` header.
    """

    db_path = database_path or os.environ.get("PLUGPULL_ORACLE_DB", "oracle.db")

    busy_timeout_ms = int(os.environ.get("PLUGPULL_ORACLE_BUSY_TIMEOUT_MS", "20000"))

    store = OracleStore(
        db_path,
        busy_timeout_ms=busy_timeout_ms,
    )
    app = FastAPI(
        title="PlugPull Effect Oracle",
        version="0.1.0",
        description=(
            "Independent provider-side ground truth for crash-testing agent tool effects. "
            "This service must not share a database with a system under test."
        ),
    )
    app.state.oracle_store = store

    def require_admin(token: str | None) -> None:
        expected = os.environ.get("PLUGPULL_ORACLE_ADMIN_TOKEN")
        if expected is not None and (
            not expected.strip() or token is None or not secrets.compare_digest(token, expected)
        ):
            raise HTTPException(status_code=403, detail="Invalid or missing oracle admin token")

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "service": "plugpull-effect-oracle"}

    def effect_response(endpoint: str, payload: dict[str, Any], request: Request) -> JSONResponse:
        reply = store.process_effect(endpoint, payload, headers=request.headers)
        return JSONResponse(
            status_code=reply.status_code,
            content=reply.body,
            headers=reply.headers,
        )

    @app.post("/refunds")
    def create_refund(payload: dict[str, Any], request: Request) -> JSONResponse:
        return effect_response("refunds", payload, request)

    @app.post("/charges")
    def create_charge(payload: dict[str, Any], request: Request) -> JSONResponse:
        return effect_response("charges", payload, request)

    @app.post("/emails")
    def create_email(payload: dict[str, Any], request: Request) -> JSONResponse:
        return effect_response("emails", payload, request)

    @app.post("/tickets")
    def create_ticket(payload: dict[str, Any], request: Request) -> JSONResponse:
        return effect_response("tickets", payload, request)

    @app.get("/lookup")
    def lookup(
        logical_id: str | None = Query(default=None),
        idempotency_key: str | None = Query(default=None),
    ) -> dict[str, Any]:
        try:
            result = store.lookup(logical_id=logical_id, idempotency_key=idempotency_key)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        if result["status"] == "UNSUPPORTED":
            raise HTTPException(status_code=501, detail=result)
        return result

    @app.get("/admin/truth")
    def truth(
        logical_id: str | None = Query(default=None),
        x_pp_admin_token: str | None = Header(default=None),
    ) -> dict[str, Any]:
        require_admin(x_pp_admin_token)
        return store.truth(logical_id=logical_id)

    @app.get("/admin/config")
    def read_config(
        x_pp_admin_token: str | None = Header(default=None),
    ) -> dict[str, Any]:
        require_admin(x_pp_admin_token)
        return {"config": store.get_config().to_dict()}

    @app.post("/admin/config")
    def configure(
        updates: dict[str, Any],
        x_pp_admin_token: str | None = Header(default=None),
    ) -> dict[str, Any]:
        require_admin(x_pp_admin_token)
        try:
            config = store.configure(updates)
        except (TypeError, ValueError) as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        return {"status": "configured", "config": config.to_dict()}

    @app.post("/admin/reset")
    def reset(
        payload: dict[str, Any] | None = None,
        x_pp_admin_token: str | None = Header(default=None),
    ) -> dict[str, Any]:
        require_admin(x_pp_admin_token)
        preserve_config = True if payload is None else bool(payload.get("preserve_config", True))
        return store.reset(preserve_config=preserve_config)

    return app


class _LazyOracleASGI:
    """Defer default database creation until the ASGI server receives a request."""

    def __init__(self) -> None:
        self._app: FastAPI | None = None
        self._lock = Lock()

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        application = self._app
        if application is None:
            with self._lock:
                application = self._app
                if application is None:
                    application = create_app()
                    self._app = application
        await application(scope, receive, send)


# Convenient ASGI target: uvicorn plugpull.sim.oracle.app:app --host 127.0.0.1 --port 8765
# The lazy wrapper keeps importing the module side-effect free for unit tests.
app = _LazyOracleASGI()
