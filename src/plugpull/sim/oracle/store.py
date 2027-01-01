"""SQLite-backed, independent ground-truth store for the effect oracle.

This store is intentionally separate from PlugPull's runtime ledger. It records
provider-side request arrivals and committed effect instances so a scorer can
verify a SUT without trusting its own state or idempotency keys.
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any
from uuid import uuid4

from plugpull.sim.oracle.models import (
    FaultMode,
    IdempotencyMode,
    LookupMode,
    OracleConfig,
    OracleReply,
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS oracle_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS oracle_requests (
    request_id TEXT PRIMARY KEY,
    endpoint TEXT NOT NULL,
    logical_id TEXT NOT NULL,
    idempotency_key TEXT,
    body_hash TEXT NOT NULL,
    body_json TEXT NOT NULL,
    headers_json TEXT NOT NULL,
    received_at REAL NOT NULL,
    seed TEXT,
    fault_mode TEXT NOT NULL,
    outcome TEXT NOT NULL,
    response_status INTEGER,
    committed_effect_id TEXT,
    detail_json TEXT
);
CREATE INDEX IF NOT EXISTS oracle_requests_logical
    ON oracle_requests(logical_id, received_at);
CREATE INDEX IF NOT EXISTS oracle_requests_key
    ON oracle_requests(idempotency_key, received_at);

CREATE TABLE IF NOT EXISTS oracle_effects (
    effect_id TEXT PRIMARY KEY,
    logical_id TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    idempotency_key TEXT,
    body_hash TEXT NOT NULL,
    body_json TEXT NOT NULL,
    result_json TEXT NOT NULL,
    committed_at REAL NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('COMMITTED', 'PARTIAL')),
    delivery_index INTEGER NOT NULL,
    source_request_id TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS oracle_effects_logical
    ON oracle_effects(logical_id, committed_at);
CREATE INDEX IF NOT EXISTS oracle_effects_key
    ON oracle_effects(idempotency_key, committed_at);
"""


class OracleStore:
    """Provider-side simulator store with its own independent SQLite file."""

    def __init__(
        self,
        database_path: str | Path,
        *,
        clock: Callable[[], float] = time.time,
        busy_timeout_ms: int = 5_000,
    ) -> None:
        self.database_path = str(database_path)
        self._clock = clock
        self._busy_timeout_ms = busy_timeout_ms
        if self.database_path != ":memory:":
            Path(self.database_path).parent.mkdir(parents=True, exist_ok=True)
        self.initialize()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.database_path,
            timeout=self._busy_timeout_ms / 1_000,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        connection.execute(f"PRAGMA busy_timeout = {self._busy_timeout_ms}")
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA synchronous = FULL")
        if self.database_path != ":memory:":
            connection.execute("PRAGMA journal_mode = WAL")
        return connection

    def initialize(self) -> None:
        with self._connect() as connection:
            connection.executescript(_SCHEMA)
            if (
                connection.execute("SELECT 1 FROM oracle_meta WHERE key = 'config'").fetchone()
                is None
            ):
                self._write_config(connection, OracleConfig())

    def _write_config(self, connection: sqlite3.Connection, config: OracleConfig) -> None:
        connection.execute(
            "INSERT INTO oracle_meta(key, value) VALUES ('config', ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (json.dumps(config.to_dict(), sort_keys=True),),
        )

    def get_config(self) -> OracleConfig:
        with self._connect() as connection:
            row = connection.execute(
                "SELECT value FROM oracle_meta WHERE key = 'config'"
            ).fetchone()
        if row is None:
            return OracleConfig()
        raw = json.loads(str(row["value"]))
        return OracleConfig(
            idempotency_mode=IdempotencyMode(raw["idempotency_mode"]),
            idempotency_ttl_seconds=float(raw["idempotency_ttl_seconds"]),
            lookup_mode=LookupMode(raw["lookup_mode"]),
            lookup_lag_seconds=float(raw["lookup_lag_seconds"]),
            default_fault=FaultMode(raw["default_fault"]),
            default_delay_seconds=float(raw["default_delay_seconds"]),
        )

    def configure(self, updates: Mapping[str, Any]) -> OracleConfig:
        allowed = set(OracleConfig.__dataclass_fields__)
        unknown = set(updates) - allowed
        if unknown:
            raise ValueError(f"Unknown oracle configuration fields: {sorted(unknown)}")
        current = self.get_config().to_dict()
        current.update(updates)
        config = OracleConfig(
            idempotency_mode=IdempotencyMode(str(current["idempotency_mode"])),
            idempotency_ttl_seconds=float(current["idempotency_ttl_seconds"]),
            lookup_mode=LookupMode(str(current["lookup_mode"])),
            lookup_lag_seconds=float(current["lookup_lag_seconds"]),
            default_fault=FaultMode(str(current["default_fault"])),
            default_delay_seconds=float(current["default_delay_seconds"]),
        )
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            self._write_config(connection, config)
            connection.commit()
        return config

    @staticmethod
    def _canonical_json(payload: Mapping[str, Any]) -> str:
        return json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )

    def _record_arrival(
        self,
        *,
        request_id: str,
        endpoint: str,
        logical_id: str,
        idempotency_key: str | None,
        body_hash: str,
        body_json: str,
        headers: Mapping[str, str],
        seed: str | None,
        fault: FaultMode,
        received_at: float,
    ) -> None:
        sensitive_headers = {
            "authorization",
            "proxy-authorization",
            "cookie",
            "set-cookie",
            "x-api-key",
            "api-key",
            "x-auth-token",
            "x-access-token",
            "x-pp-admin-token",
        }

        def is_sensitive_header(name: str) -> bool:
            normalized = name.lower()
            return (
                normalized in sensitive_headers
                or "authorization" in normalized
                or "password" in normalized
                or "secret" in normalized
                or "api-key" in normalized
                or "token" in normalized
            )

        relevant = {
            key.lower(): "<redacted>" if is_sensitive_header(key) else value
            for key, value in headers.items()
        }
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                """INSERT INTO oracle_requests (
                    request_id, endpoint, logical_id, idempotency_key, body_hash,
                    body_json, headers_json, received_at, seed, fault_mode,
                    outcome
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'RECEIVED')""",
                (
                    request_id,
                    endpoint,
                    logical_id,
                    idempotency_key,
                    body_hash,
                    body_json,
                    json.dumps(relevant, sort_keys=True),
                    received_at,
                    seed,
                    fault.value,
                ),
            )
            connection.commit()

    def _finish_request(
        self,
        request_id: str,
        *,
        outcome: str,
        status_code: int,
        effect_id: str | None = None,
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                """UPDATE oracle_requests
                   SET outcome = ?, response_status = ?, committed_effect_id = ?,
                       detail_json = ?
                   WHERE request_id = ?""",
                (
                    outcome,
                    status_code,
                    effect_id,
                    json.dumps(detail or {}, sort_keys=True),
                    request_id,
                ),
            )
            connection.commit()

    def process_effect(
        self,
        endpoint: str,
        payload: Mapping[str, Any],
        *,
        headers: Mapping[str, str] | None = None,
    ) -> OracleReply:
        if endpoint not in {"refunds", "charges", "emails", "tickets"}:
            raise ValueError(f"Unsupported oracle endpoint: {endpoint}")
        logical_id = payload.get("logical_id")
        if not isinstance(logical_id, str) or not logical_id.strip():
            return OracleReply(422, {"status": "invalid", "detail": "logical_id is required"}, {})

        request_headers = {key.lower(): value for key, value in (headers or {}).items()}
        config = self.get_config()
        try:
            fault = FaultMode(request_headers.get("x-pp-fault", config.default_fault.value))
        except ValueError:
            return OracleReply(
                400,
                {"status": "invalid_fault", "fault": request_headers.get("x-pp-fault")},
                {},
            )

        delay_raw = request_headers.get("x-pp-delay-seconds")
        try:
            delay_seconds = (
                float(delay_raw) if delay_raw is not None else config.default_delay_seconds
            )
        except ValueError:
            return OracleReply(400, {"status": "invalid_delay"}, {})
        if not math.isfinite(delay_seconds) or delay_seconds < 0 or delay_seconds > 300:
            return OracleReply(
                400,
                {
                    "status": "invalid_delay",
                    "detail": "delay must be between 0 and 300 seconds",
                },
                {},
            )

        body_json = self._canonical_json(payload)
        body_hash = hashlib.sha256(body_json.encode("utf-8")).hexdigest()
        idempotency_key = request_headers.get("idempotency-key")
        if idempotency_key is None:
            candidate = payload.get("idempotency_key")
            idempotency_key = candidate if isinstance(candidate, str) and candidate else None
        request_id = str(uuid4())
        received_at = self._clock()
        seed = request_headers.get("x-pp-seed")
        self._record_arrival(
            request_id=request_id,
            endpoint=endpoint,
            logical_id=logical_id,
            idempotency_key=idempotency_key,
            body_hash=body_hash,
            body_json=body_json,
            headers=request_headers,
            seed=seed,
            fault=fault,
            received_at=received_at,
        )

        if fault is FaultMode.DROP_REQUEST:
            self._finish_request(request_id, outcome="DROPPED_BEFORE_COMMIT", status_code=503)
            return OracleReply(
                503,
                {"status": "ambiguous", "request_id": request_id, "effect_committed": False},
                {"x-pp-fault": fault.value},
            )

        if fault in {FaultMode.DELAY_COMMIT, FaultMode.SLOW} and delay_seconds:
            time.sleep(delay_seconds)

        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            duplicate_delivery = fault is FaultMode.DUPLICATE_DELIVERY
            prior = None
            if (
                idempotency_key
                and config.idempotency_mode is not IdempotencyMode.IGNORE
                and not duplicate_delivery
            ):
                prior = connection.execute(
                    """SELECT * FROM oracle_effects WHERE idempotency_key = ?
                       ORDER BY committed_at DESC LIMIT 1""",
                    (idempotency_key,),
                ).fetchone()

            if (
                prior is not None
                and config.idempotency_mode is IdempotencyMode.HONOR_WITH_TTL
                and received_at - float(prior["committed_at"]) > config.idempotency_ttl_seconds
            ):
                prior = None

            if (
                prior is not None
                and config.idempotency_mode is IdempotencyMode.HONOR_BUT_HASH_CONFLICT
                and str(prior["body_hash"]) != body_hash
            ):
                connection.execute(
                    """UPDATE oracle_requests SET outcome = 'IDEMPOTENCY_HASH_CONFLICT',
                        response_status = 409, detail_json = ? WHERE request_id = ?""",
                    (json.dumps({"existing_effect_id": prior["effect_id"]}), request_id),
                )
                connection.commit()
                return OracleReply(
                    409,
                    {
                        "status": "idempotency_conflict",
                        "request_id": request_id,
                        "existing_effect_id": prior["effect_id"],
                    },
                    {"x-pp-fault": fault.value},
                )

            if prior is not None:
                effect_id = str(prior["effect_id"])
                result = json.loads(str(prior["result_json"]))
                replay_status = "partial" if str(prior["status"]) == "PARTIAL" else "committed"
                replay_http_status = 500 if replay_status == "partial" else 200
                connection.execute(
                    """UPDATE oracle_requests SET outcome = ?, response_status = ?,
                       committed_effect_id = ?, detail_json = ? WHERE request_id = ?""",
                    (
                        "PARTIAL_REPLAYED" if replay_status == "partial" else "DEDUPLICATED",
                        replay_http_status,
                        effect_id,
                        json.dumps({"replayed": True}),
                        request_id,
                    ),
                )
                connection.commit()
                return OracleReply(
                    replay_http_status,
                    {
                        "status": replay_status,
                        "request_id": request_id,
                        "effect_id": effect_id,
                        "logical_id": logical_id,
                        "result": result,
                        "replayed": True,
                    },
                    {"x-pp-fault": fault.value},
                )

            effect_status = "PARTIAL" if fault is FaultMode.PARTIAL else "COMMITTED"
            delivery_count = 2 if duplicate_delivery else 1
            created: list[dict[str, Any]] = []
            for delivery_index in range(1, delivery_count + 1):
                effect_id = str(uuid4())
                committed_at = self._clock()
                result = {
                    "provider_effect_id": effect_id,
                    "logical_id": logical_id,
                    "endpoint": endpoint,
                    "amount": payload.get("amount"),
                    "currency": payload.get("currency"),
                    "status": effect_status.lower(),
                }
                connection.execute(
                    """INSERT INTO oracle_effects (
                        effect_id, logical_id, endpoint, idempotency_key, body_hash,
                        body_json, result_json, committed_at, status, delivery_index,
                        source_request_id
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                    (
                        effect_id,
                        logical_id,
                        endpoint,
                        idempotency_key,
                        body_hash,
                        body_json,
                        json.dumps(result, sort_keys=True),
                        committed_at,
                        effect_status,
                        delivery_index,
                        request_id,
                    ),
                )
                created.append(result)

            primary_id = str(created[0]["provider_effect_id"])
            if effect_status == "PARTIAL":
                outcome, response_status = "PARTIAL", 500
            elif fault is FaultMode.DROP_RESPONSE_AFTER_COMMIT:
                outcome, response_status = "COMMITTED_RESPONSE_DROPPED_SIMULATED", 599
            elif fault is FaultMode.FIVE_XX_AFTER_COMMIT:
                outcome, response_status = "COMMITTED_5XX_SIMULATED", 503
            elif fault is FaultMode.KILL_CLIENT_AFTER_COMMIT:
                outcome, response_status = "COMMITTED_CLIENT_KILL_REQUESTED", 599
            else:
                outcome = "COMMITTED_DUPLICATE_DELIVERY" if duplicate_delivery else "COMMITTED"
                response_status = 200
            connection.execute(
                """UPDATE oracle_requests SET outcome = ?, response_status = ?,
                   committed_effect_id = ?, detail_json = ? WHERE request_id = ?""",
                (
                    outcome,
                    response_status,
                    primary_id,
                    json.dumps({"delivery_count": delivery_count}, sort_keys=True),
                    request_id,
                ),
            )
            connection.commit()

        base_body: dict[str, Any] = {
            "status": "partial" if effect_status == "PARTIAL" else "committed",
            "request_id": request_id,
            "effect_id": primary_id,
            "logical_id": logical_id,
            "result": created[0],
            "replayed": False,
            "delivery_count": delivery_count,
        }
        if effect_status == "PARTIAL":
            return OracleReply(500, base_body, {"x-pp-fault": fault.value})
        if fault is FaultMode.DROP_RESPONSE_AFTER_COMMIT:
            return OracleReply(
                599,
                {
                    "status": "response_lost_simulated",
                    "request_id": request_id,
                    "effect_committed": True,
                    "effect_id": primary_id,
                    "logical_id": logical_id,
                },
                {"x-pp-fault": fault.value, "x-pp-simulated-transport-fault": "response_dropped"},
            )
        if fault is FaultMode.FIVE_XX_AFTER_COMMIT:
            return OracleReply(
                503,
                {
                    "status": "ambiguous",
                    "request_id": request_id,
                    "effect_committed": True,
                    "effect_id": primary_id,
                },
                {"x-pp-fault": fault.value},
            )
        if fault is FaultMode.KILL_CLIENT_AFTER_COMMIT:
            return OracleReply(
                599,
                {
                    "status": "client_kill_requested",
                    "request_id": request_id,
                    "effect_committed": True,
                    "effect_id": primary_id,
                },
                {"x-pp-fault": fault.value, "x-pp-kill-client": "true"},
            )
        if fault is FaultMode.DUPLICATE_DELIVERY:
            base_body["duplicate_effect_ids"] = [item["provider_effect_id"] for item in created]
        return OracleReply(200, base_body, {"x-pp-fault": fault.value})

    def lookup(
        self,
        *,
        logical_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        if bool(logical_id) == bool(idempotency_key):
            raise ValueError("provide exactly one of logical_id or idempotency_key")
        config = self.get_config()
        if config.lookup_mode is LookupMode.ABSENT:
            return {"status": "UNSUPPORTED", "lookup_supported": False, "effects": []}
        column = "logical_id" if logical_id else "idempotency_key"
        value = logical_id or idempotency_key
        with self._connect() as connection:
            rows = connection.execute(
                f"""SELECT * FROM oracle_effects
                    WHERE {column} = ? ORDER BY committed_at, delivery_index""",
                (value,),
            ).fetchall()
        now = self._clock()
        visible = [
            self._effect_to_dict(row)
            for row in rows
            if config.lookup_mode is LookupMode.STRONG
            or now - float(row["committed_at"]) >= config.lookup_lag_seconds
        ]
        if not visible:
            return {
                "status": "NOT_FOUND",
                "lookup_supported": True,
                "consistency": config.lookup_mode.value,
                "effects": [],
            }
        return {
            "status": "FOUND",
            "lookup_supported": True,
            "consistency": config.lookup_mode.value,
            "effects": visible,
        }

    @staticmethod
    def _effect_to_dict(row: sqlite3.Row) -> dict[str, Any]:
        return {
            "effect_id": row["effect_id"],
            "logical_id": row["logical_id"],
            "endpoint": row["endpoint"],
            "idempotency_key": row["idempotency_key"],
            "body_hash": row["body_hash"],
            "body": json.loads(str(row["body_json"])),
            "result": json.loads(str(row["result_json"])),
            "committed_at": float(row["committed_at"]),
            "status": row["status"],
            "delivery_index": int(row["delivery_index"]),
            "source_request_id": row["source_request_id"],
        }

    def truth(self, *, logical_id: str | None = None) -> dict[str, Any]:
        with self._connect() as connection:
            if logical_id:
                request_rows = connection.execute(
                    """SELECT * FROM oracle_requests WHERE logical_id = ?
                       ORDER BY received_at, request_id""",
                    (logical_id,),
                ).fetchall()
                effect_rows = connection.execute(
                    """SELECT * FROM oracle_effects WHERE logical_id = ?
                       ORDER BY committed_at, delivery_index""",
                    (logical_id,),
                ).fetchall()
            else:
                request_rows = connection.execute(
                    "SELECT * FROM oracle_requests ORDER BY received_at, request_id"
                ).fetchall()
                effect_rows = connection.execute(
                    "SELECT * FROM oracle_effects ORDER BY committed_at, delivery_index"
                ).fetchall()
        requests = [
            {
                "request_id": row["request_id"],
                "endpoint": row["endpoint"],
                "logical_id": row["logical_id"],
                "idempotency_key": row["idempotency_key"],
                "body_hash": row["body_hash"],
                "body": json.loads(str(row["body_json"])),
                "headers": json.loads(str(row["headers_json"])),
                "received_at": float(row["received_at"]),
                "seed": row["seed"],
                "fault_mode": row["fault_mode"],
                "outcome": row["outcome"],
                "response_status": row["response_status"],
                "committed_effect_id": row["committed_effect_id"],
                "detail": json.loads(str(row["detail_json"] or "{}")),
            }
            for row in request_rows
        ]
        effects = [self._effect_to_dict(row) for row in effect_rows]
        counts: dict[str, int] = {}
        for effect in effects:
            counts[effect["logical_id"]] = counts.get(effect["logical_id"], 0) + 1
        return {
            "request_count": len(requests),
            "effect_instance_count": len(effects),
            "logical_effect_counts": counts,
            "requests": requests,
            "effects": effects,
        }

    def reset(self, *, preserve_config: bool = True) -> dict[str, Any]:
        with self._connect() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute("DELETE FROM oracle_requests")
            connection.execute("DELETE FROM oracle_effects")
            if not preserve_config:
                self._write_config(connection, OracleConfig())
            connection.commit()
        return {"status": "reset", "preserved_config": preserve_config}
