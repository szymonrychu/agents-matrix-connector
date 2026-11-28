"""Rules, settings and global messages routes (design D6, D11).

Rule values are personal identifiers: they are never logged, only returned to the caller.
"""

from __future__ import annotations

import logging
from typing import Literal

from agents_common.orchestrator import NotFound, OrchestratorError, OrchestratorUnavailable
from fastapi import APIRouter, Query, Response
from psycopg_pool import AsyncConnectionPool

from agents_matrix_connector.api.rooms import _in_view, _parse_cursor
from agents_matrix_connector.api.schemas import (
    ApiError,
    MessageView,
    RuleIn,
    RulePatch,
    RulesView,
    RuleView,
    SettingsIn,
    SettingsView,
)
from agents_matrix_connector.db import inbound, rules
from agents_matrix_connector.prompt import DEFAULT_PREAMBLE
from agents_matrix_connector.templates import check_preamble

log = logging.getLogger(__name__)


def _rule_view(row: rules.RuleRow) -> RuleView:
    return RuleView(
        id=row.id,
        list=row.list,
        kind=row.kind,
        value=row.value,
        note=row.note,
        preamble=row.preamble,
        created_at=row.created_at,
    )


def build_rules_router(pool: AsyncConnectionPool, orchestrator) -> APIRouter:  # noqa: C901, PLR0915
    router = APIRouter()

    async def _settings_view() -> SettingsView:
        return SettingsView(
            default_preset_id=await rules.get_default_preset(pool),
            preamble=await rules.get_preamble(pool),
            default_preamble=DEFAULT_PREAMBLE,
        )

    def _check(preamble: str | None) -> None:
        error = check_preamble(preamble)
        if error is not None:
            raise ApiError(422, "invalid_template", f"preamble: {error}")

    @router.get("/rules", response_model=RulesView)
    async def list_rules() -> RulesView:
        rows = await rules.list_rule_rows(pool)
        return RulesView(
            allow=[_rule_view(r) for r in rows if r.list == "allow"],
            deny=[_rule_view(r) for r in rows if r.list == "deny"],
        )

    @router.post("/rules", response_model=RuleView, status_code=201)
    async def create_rule(body: RuleIn) -> RuleView:
        _check(body.preamble)
        try:
            rule = await rules.add_rule(
                pool, body.list, body.kind, body.value, body.note, body.preamble
            )
        except ValueError as exc:
            raise ApiError(422, "invalid_rule", str(exc)) from None
        except rules.RuleExists as exc:
            raise ApiError(409, "rule_exists", str(exc)) from None
        for row in await rules.list_rule_rows(pool):
            if row.id == rule.id:
                return _rule_view(row)
        raise ApiError(404, "not_found", f"rule {rule.id} not found")

    @router.patch("/rules/{rule_id}", response_model=RuleView)
    async def patch_rule(rule_id: int, body: RulePatch) -> RuleView:
        _check(body.preamble)
        if not await rules.set_rule_preamble(pool, rule_id, body.preamble):
            raise ApiError(404, "not_found", f"rule {rule_id} not found")
        for row in await rules.list_rule_rows(pool):
            if row.id == rule_id:
                return _rule_view(row)
        raise ApiError(404, "not_found", f"rule {rule_id} not found")

    @router.delete("/rules/{rule_id}", status_code=204)
    async def delete_rule(rule_id: int) -> Response:
        if not await rules.delete_rule(pool, rule_id):
            raise ApiError(404, "not_found", f"rule {rule_id} not found")
        return Response(status_code=204)

    @router.get("/settings", response_model=SettingsView)
    async def get_settings() -> SettingsView:
        return await _settings_view()

    @router.put("/settings", response_model=SettingsView)
    async def put_settings(body: SettingsIn) -> SettingsView:
        if "preamble" in body.model_fields_set:
            _check(body.preamble)
        if "default_preset_id" in body.model_fields_set and body.default_preset_id is not None:
            try:
                await orchestrator.get_preset(body.default_preset_id)
            except NotFound:
                raise ApiError(
                    422,
                    "unknown_preset",
                    f"default_preset_id: unknown preset {body.default_preset_id}",
                ) from None
            except OrchestratorUnavailable:
                raise ApiError(503, "unavailable", "orchestrator unavailable") from None
            except OrchestratorError as exc:
                log.warning("orchestrator get_preset failed: %s", exc)
                raise ApiError(502, "orchestrator_error", "orchestrator request failed") from None
        if "default_preset_id" in body.model_fields_set:
            await rules.set_default_preset(pool, body.default_preset_id)
        if "preamble" in body.model_fields_set:
            await rules.set_preamble(pool, body.preamble)
        return await _settings_view()

    @router.get("/messages", response_model=list[MessageView])
    async def global_messages(
        status: Literal["new", "in-progress", "handled", "ignored", "failed"] | None = None,
        room_id: str | None = None,
        limit: int = Query(50, ge=1, le=200),
        before_id: str | None = None,
    ) -> list[MessageView]:
        before = None
        if before_id is not None:
            direction, before = _parse_cursor(before_id)
            if direction != "in":
                raise ApiError(422, "invalid_request", "before_id: not an inbound message id")
        rows = await inbound.list_messages(
            pool, room_id=room_id, status=status, limit=limit, before_id=before
        )
        return [_in_view(r) for r in rows]

    return router
