"""Rooms, users, messages and meta routes (design D11)."""

from __future__ import annotations

import logging
import re
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Annotated, Literal

from agents_common.orchestrator import (
    NotFound,
    OrchestratorError,
    OrchestratorUnavailable,
    OverridesRefused,
)
from fastapi import APIRouter, Header, Query
from psycopg_pool import AsyncConnectionPool

from agents_matrix_connector import discovery, policy
from agents_matrix_connector.api.history import (
    DEFAULT_LIMIT,
    MAX_LIMIT,
    HistoryPage,
    history_page,
)
from agents_matrix_connector.api.schemas import (
    AccessView,
    AdminRoomSettingsIn,
    ApiError,
    BindingView,
    DeniedSender,
    MemberView,
    MessageView,
    MetaView,
    PendingView,
    RoomAllowIn,
    RoomAllowView,
    RoomDetail,
    RoomSettingsIn,
    RoomView,
    SessionView,
    SyncView,
    UserView,
)
from agents_matrix_connector.db import directory, inbound, room_requests, rules, runs
from agents_matrix_connector.settings import ApiSettings, ConnectorSettings

log = logging.getLogger(__name__)

RoomKind = Literal["dm", "group", "matrix", "infrastructure"]
AccessState = Literal["allowed", "denied", "default"]

_NEUTRAL_ROOM = policy.Subject("", None, None, False, None, None, None)
"""A user outside any room: only the sender rules and the default policy apply."""


def access_view(decision: policy.Decision) -> AccessView:
    if decision.source == "default":
        state = "default"
    else:
        state = "allowed" if decision.allowed else "denied"
    return AccessView(state=state, reason=decision.reason, rule_id=decision.rule_id)


def _room_subject(room: directory.RoomRow) -> policy.Subject:
    return policy.Subject(room.room_id, room.alias, room.kind, room.encrypted, None, None, None)


def _member_subject(room: directory.RoomRow, member: directory.MemberRow) -> policy.Subject:
    return policy.Subject(
        room.room_id,
        room.alias,
        room.kind,
        room.encrypted,
        member.user_id,
        member.facebook_id,
        member.display_name,
    )


def agent_room_decision(
    room: directory.RoomRow, rule_list: list[policy.Rule], settings: ConnectorSettings
) -> policy.Decision:
    """Whether agents may post to the room under the user's rules (design D4).

    Only current non-bot members count: membership `join`, and neither the bot
    user, a self identity nor a bridge bot.
    """
    excluded = settings.self_ids() | set(settings.bridge_bots)
    members = [
        _member_subject(room, m)
        for m in room.members
        if m.membership == "join" and m.user_id not in excluded
    ]
    return policy.evaluate_agent_room(
        _room_subject(room), members, rule_list, settings.default_policy
    )


def _effective_trigger(
    room: directory.RoomRow, setting: rules.RoomSettings | None, group_trigger: str
) -> str:
    if setting is not None and setting.trigger is not None:
        return setting.trigger
    if room.kind == "dm" or (room.kind == "matrix" and room.member_count <= 2):
        return "all"
    return group_trigger


def _stamp(at: datetime, direction: str, row_id: int) -> tuple[datetime, int, int]:
    """Total order of the merged feed: time, then outbound after inbound, then id."""
    return at, 1 if direction == "out" else 0, row_id


def _parse_cursor(raw: str) -> tuple[str, int]:
    direction, _, number = raw.partition("-")
    if direction not in ("in", "out") or not number.isdigit():
        raise ApiError(422, "invalid_request", "before_id: not a message id")
    return direction, int(number)


def _given(body: RoomSettingsIn | RoomAllowIn, field: str):
    """The body's value for `field`; `rules.KEEP` when the client omitted it (null clears)."""
    return getattr(body, field) if field in body.model_fields_set else rules.KEEP


def build_rooms_router(  # noqa: C901, PLR0915
    pool: AsyncConnectionPool, orchestrator, settings: ApiSettings, *, admin: bool = False
) -> APIRouter:
    """`admin` swaps the settings body for `AdminRoomSettingsIn` (unknown fields refused)."""
    router = APIRouter()
    puppet = re.compile(settings.puppet_pattern)
    bridge_server = settings.user_id.split(":", 1)[1]

    def pending_view(
        room: directory.RoomRow, allowed: bool, denied: inbound.DeniedSummary | None
    ) -> PendingView:
        return PendingView(
            allowed=allowed,
            invited=room.membership == "invite",
            inviter=room.inviter,
            message_request=room.message_request,
            denied_count=denied.count if denied else 0,
            last_denied_at=denied.last_at if denied else None,
            denied_senders=[
                DeniedSender(
                    user_id=user_id,
                    display_name=name,
                    facebook_id=discovery.facebook_id(user_id, puppet, bridge_server),
                )
                for user_id, name in (denied.senders if denied else [])
            ],
        )

    def room_view(
        room: directory.RoomRow,
        setting: rules.RoomSettings | None,
        rule_list: list[policy.Rule],
        default_preset: uuid.UUID | None,
        denied: inbound.DeniedSummary | None,
    ) -> dict:
        decision = policy.evaluate(_room_subject(room), rule_list, settings.default_policy)
        access = access_view(decision)
        return {
            "room_id": room.room_id,
            "name": room.name,
            "alias": room.alias,
            "kind": room.kind,
            "encrypted": room.encrypted,
            "message_request": room.message_request,
            "membership": room.membership,
            "member_count": room.member_count,
            "access": access,
            "preset_id": setting.preset_id if setting else None,
            "effective_preset_id": rules.effective_preset(setting, default_preset),
            "trigger": setting.trigger if setting else None,
            "effective_trigger": _effective_trigger(room, setting, settings.group_trigger),
            "agents_may_initiate": setting.agents_may_initiate if setting else False,
            "anonymize_names": setting.anonymize_names if setting else False,
            "agent_aliases": list(setting.agent_aliases) if setting else [],
            "agents_may_send_files": setting.agents_may_send_files if setting else False,
            "overrides": setting.overrides if setting else None,
            "overrides_by": setting.overrides_by if setting else None,
            "session": (
                SessionView(
                    id=room.session.session_id, slug=room.session.slug, status=room.session.status
                )
                if room.session
                else None
            ),
            "binding": (
                BindingView(
                    session_id=room.binding.session_id,
                    slug=room.binding.slug,
                    origin=room.binding.origin,
                    since=room.binding.since,
                )
                if room.binding
                else None
            ),
            "last_event_at": room.last_event_at,
            "queued": room.queued,
            "pending": pending_view(room, access.state == "allowed", denied),
        }

    async def detail(room: directory.RoomRow, rule_list: list[policy.Rule]) -> RoomDetail:
        async with pool.connection() as conn:
            setting = await rules.get_room_settings(conn, room.room_id)
            default_preset = await rules.get_default_preset(conn)
            denied = (await inbound.denied_summary(conn, [room.room_id])).get(room.room_id)
        members = [
            MemberView(
                user_id=m.user_id,
                display_name=m.display_name,
                facebook_id=m.facebook_id,
                membership=m.membership,
                access=access_view(
                    policy.evaluate(_member_subject(room, m), rule_list, settings.default_policy)
                ),
            )
            for m in room.members
        ]
        return RoomDetail(
            **room_view(room, setting, rule_list, default_preset, denied), members=members
        )

    async def require_room(room_id: str) -> directory.RoomRow:
        room = await directory.get_room(pool, room_id)
        if room is None:
            raise ApiError(404, "not_found", f"room {room_id!r} not found")
        return room

    async def check_preset(preset_id: uuid.UUID | None) -> None:
        if preset_id is None:
            return
        try:
            await orchestrator.get_preset(preset_id)
        except NotFound:
            raise ApiError(
                422, "unknown_preset", f"preset_id: unknown preset {preset_id}"
            ) from None
        except OrchestratorUnavailable:
            raise ApiError(503, "unavailable", "orchestrator unavailable") from None
        except OrchestratorError as exc:
            log.warning("orchestrator get_preset failed: %s", exc)
            raise ApiError(502, "orchestrator_error", "orchestrator request failed") from None

    @router.get("/meta", response_model=MetaView)
    async def meta() -> MetaView:
        last = await directory.last_sync_at(pool)
        window = timedelta(seconds=3 * settings.sync_timeout_seconds)
        healthy = last is not None and datetime.now(UTC) - last <= window
        return MetaView(
            user_id=settings.user_id,
            homeserver_url=settings.homeserver_url,
            default_policy=settings.default_policy,
            group_trigger=settings.group_trigger,
            rule_kinds={name: list(kinds) for name, kinds in policy.KINDS.items()},
            sync=SyncView(last_sync_at=last, healthy=healthy),
        )

    @router.get("/rooms", response_model=list[RoomView])
    async def list_rooms(
        kind: RoomKind | None = None, access: AccessState | None = None
    ) -> list[RoomView]:
        rule_list = await rules.list_rules(pool)
        async with pool.connection() as conn:
            default_preset = await rules.get_default_preset(conn)
            denied = await inbound.denied_summary(conn)
        views = []
        for room in await directory.list_rooms(pool, kind):
            setting = await rules.get_room_settings(pool, room.room_id)
            view = RoomView(
                **room_view(room, setting, rule_list, default_preset, denied.get(room.room_id))
            )
            if access is None or view.access.state == access:
                views.append(view)
        return views

    @router.get("/rooms/{room_id}", response_model=RoomDetail)
    async def get_room(room_id: str) -> RoomDetail:
        room = await require_room(room_id)
        return await detail(room, await rules.list_rules(pool))

    async def lock_room(conn, room_id: str) -> None:
        """One settings write or allow per room at a time: the check and the write below see the
        same stored row, and two allows cannot both queue an accept."""
        await conn.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended(%s, 0))",
            (f"agents-matrix-connector:allow:{room_id}",),
        )

    async def check_overrides(preset_id: uuid.UUID, overrides: dict, written_by: str) -> None:
        """Ask the orchestrator whether `preset_id` would accept `overrides` written by
        `written_by`, so a bad binding fails at save and not when a message arrives."""
        try:
            await orchestrator.check_overrides(preset_id, overrides, written_by)
        except OverridesRefused as exc:
            raise ApiError(
                exc.status, exc.code, exc.message, extra={"fields": list(exc.fields)}
            ) from None
        except NotFound:
            raise ApiError(
                422, "unknown_preset", f"preset_id: unknown preset {preset_id}"
            ) from None
        except OrchestratorUnavailable:
            raise ApiError(503, "unavailable", "orchestrator unavailable") from None
        except OrchestratorError as exc:
            log.warning("orchestrator check_overrides failed: %s", exc)
            raise ApiError(502, "orchestrator_error", "orchestrator request failed") from None

    async def guard_overrides(
        conn,
        room_id: str,
        preset: object,
        given: dict | None,
        written_by: str,
    ) -> tuple[dict | None, bool]:
        """Under the room lock, decide the `overrides` to write and whether the orchestrator was
        asked: `given` is the normalized body overrides (None: omitted, `{}`: clear). The
        overrides that would stand after the save are checked as `written_by` against the room's
        new effective preset when they or that preset change, and then `written_by` is stored as
        their writer. Unchanged overrides under an unchanged preset are not re-checked and keep
        their writer (None)."""
        stored = await rules.get_room_settings(conn, room_id)
        default = await rules.get_default_preset(conn)
        old_preset = rules.effective_preset(stored, default)
        new_preset = old_preset if preset is rules.KEEP else (preset or default)
        kept = stored.overrides if stored else None
        wanted = kept if given is None else given
        if not wanted:
            return given, False
        if wanted == kept and new_preset == old_preset:
            return None, False
        if new_preset is None:
            if given:
                raise ApiError(
                    422, "overrides_need_preset", "overrides: the room has no preset and no default"
                )
            return None, False
        await check_overrides(new_preset, wanted, written_by)
        return wanted, True

    async def store_settings(
        room_id: str, body: RoomSettingsIn, written_by: Literal["user", "agent"]
    ) -> RoomDetail:
        """`written_by` is where the write entered: the admin relay is an agent, the web UI a
        user; it is stored with changed overrides and checked as that writer."""
        await require_room(room_id)
        given = body.overrides.normalized() if body.overrides is not None else None
        async with pool.connection() as conn, conn.transaction():
            await lock_room(conn, room_id)
            overrides, checked = await guard_overrides(
                conn, room_id, _given(body, "preset_id"), given, written_by
            )
            if not checked:
                await check_preset(body.preset_id)
            await rules.set_room_settings(
                conn,
                room_id,
                preset_id=_given(body, "preset_id"),
                trigger=_given(body, "trigger"),
                agents_may_initiate=body.agents_may_initiate,
                anonymize_names=body.anonymize_names,
                agent_aliases=body.agent_aliases,
                agents_may_send_files=body.agents_may_send_files,
                overrides=overrides,
                overrides_by=written_by,
            )
        return await detail(await require_room(room_id), await rules.list_rules(pool))

    if admin:

        @router.put("/rooms/{room_id}/settings", response_model=RoomDetail)
        async def put_admin_settings(room_id: str, body: AdminRoomSettingsIn) -> RoomDetail:
            return await store_settings(room_id, body, "agent")

        @router.get(
            "/rooms/{room_id}/messages",
            response_model=HistoryPage,
            response_model_by_alias=True,
        )
        async def admin_room_history(
            room_id: str,
            before: str | None = None,
            after: str | None = None,
            sender: Annotated[str | None, Query(alias="from", max_length=200)] = None,
            limit: Annotated[int, Query(ge=1, le=MAX_LIMIT)] = DEFAULT_LIMIT,
            session: Annotated[str | None, Header(alias="X-Orch-Session")] = None,
        ) -> HistoryPage:
            """The room's history, oldest first, read only (the superleader's view)."""
            await require_room(room_id)
            async with pool.connection() as conn:
                page = await history_page(
                    conn, room_id, settings, before=before, after=after, sender=sender, limit=limit
                )
            log.info(
                "admin history read session=%s room=%s count=%s",
                _session_uuid(session),
                room_id,
                len(page.messages),
            )
            return page

    else:

        @router.put("/rooms/{room_id}/settings", response_model=RoomDetail)
        async def put_settings(room_id: str, body: RoomSettingsIn) -> RoomDetail:
            return await store_settings(room_id, body, "user")

    @router.post("/rooms/{room_id}/allow", response_model=RoomAllowView)
    async def allow_room(
        room_id: str,
        body: RoomAllowIn,
        session: Annotated[str | None, Header(alias="X-Orch-Session")] = None,
        slug: Annotated[str | None, Header(alias="X-Orch-Slug")] = None,
    ) -> RoomAllowView:
        """Allow the room in one transaction: its settings, an `allow/room` rule (reused when it
        exists) and, for a Messenger message request or a room still at `invite`, an accept
        request the bot executes once the room is joined."""
        room = await require_room(room_id)
        note = f"allowed by agent {slug}" if slug else "allowed via api"
        async with pool.connection() as conn, conn.transaction():
            await lock_room(conn, room_id)
            overrides, checked = await guard_overrides(
                conn, room_id, _given(body, "preset_id"), None, "agent" if admin else "user"
            )
            if not checked:
                await check_preset(body.preset_id)
            rule_id = await rules.allow_room(
                conn,
                room_id,
                preset_id=_given(body, "preset_id"),
                trigger=_given(body, "trigger"),
                agents_may_initiate=body.agents_may_initiate,
                note=note,
                agent_aliases=body.agent_aliases,
                overrides=overrides,
                overrides_by="agent" if admin else "user",
            )
            accept_id = await room_requests.open_accept_id(conn, room_id)
            if accept_id is None and (room.message_request or room.membership == "invite"):
                accept_id = (
                    await room_requests.insert(
                        conn,
                        action="accept",
                        status="confirmed",
                        room_id=room_id,
                        requested_by=_session_uuid(session),
                        requested_slug=slug,
                    )
                ).id
        log.info("room allowed room=%s rule=%s accept=%s", room_id, rule_id, accept_id)
        view = await detail(await require_room(room_id), await rules.list_rules(pool))
        return RoomAllowView(**view.model_dump(), rule_id=rule_id, accept_request_id=accept_id)

    async def room_messages(
        room_id: str,
        limit: int = Query(50, ge=1, le=200),
        before_id: str | None = None,
    ) -> list[MessageView]:
        await require_room(room_id)
        cursor = None
        if before_id is not None:
            cursor = await _cursor_stamp(room_id, *_parse_cursor(before_id))

        async def fetch_in(before: int | None, n: int) -> list[inbound.InboundRow]:
            return await inbound.list_messages(pool, room_id=room_id, limit=n, before_id=before)

        async def fetch_out(before: int | None, n: int) -> list[runs.OutboundRow]:
            return await runs.list_outbound(pool, room_id, limit=n, before_id=before)

        ins = await _older(fetch_in, lambda r: _stamp(r.received_at, "in", r.id), cursor, limit)
        outs = await _older(fetch_out, lambda r: _stamp(r.created_at, "out", r.id), cursor, limit)
        feed = [_in_view(r) for r in ins] + [_out_view(r, settings.user_id) for r in outs]
        feed.sort(key=lambda m: _stamp(m.at, m.direction, int(m.id.split("-")[1])), reverse=True)
        return feed[:limit]

    async def _cursor_stamp(room_id: str, direction: str, number: int):
        if direction == "in":
            rows = await inbound.list_messages(pool, room_id=room_id, limit=1, before_id=number + 1)
            if rows and rows[0].id == number:
                return _stamp(rows[0].received_at, "in", number)
        else:
            out_rows = await runs.list_outbound(pool, room_id, limit=1, before_id=number + 1)
            if out_rows and out_rows[0].id == number:
                return _stamp(out_rows[0].created_at, "out", number)
        raise ApiError(422, "invalid_request", "before_id: unknown message")

    if not admin:
        router.get("/rooms/{room_id}/messages", response_model=list[MessageView])(room_messages)

    @router.get("/users", response_model=list[UserView])
    async def list_users(
        q: str | None = None, limit: int = Query(100, ge=1, le=500)
    ) -> list[UserView]:
        rule_list = await rules.list_rules(pool)
        return [
            UserView(
                user_id=u.user_id,
                display_name=u.display_name,
                facebook_id=u.facebook_id,
                rooms=u.room_ids,
                access=access_view(
                    policy.evaluate(
                        policy.Subject(
                            "",
                            None,
                            None,
                            False,
                            u.user_id,
                            u.facebook_id,
                            u.display_name,
                        ),
                        rule_list,
                        settings.default_policy,
                    )
                ),
            )
            for u in await directory.list_users(pool, q, limit)
        ]

    return router


def _session_uuid(raw: str | None) -> uuid.UUID | None:
    """The caller's `X-Orch-Session` for the audit trail; a malformed one is dropped."""
    try:
        return uuid.UUID(raw) if raw else None
    except ValueError:
        return None


async def _older(
    fetch: Callable[[int | None, int], Awaitable[list]],
    stamp_of: Callable,
    cursor: tuple | None,
    limit: int,
) -> list:
    """Up to `limit` newest rows strictly older than `cursor`, paging down by id."""
    found: list = []
    before: int | None = None
    while len(found) < limit:
        rows = await fetch(before, limit)
        for row in rows:
            if cursor is None or stamp_of(row) < cursor:
                found.append(row)
                if len(found) == limit:
                    break
        if len(rows) < limit:
            break
        before = rows[-1].id
    return found


def _in_view(row: inbound.InboundRow) -> MessageView:
    return MessageView(
        direction="in",
        id=f"in-{row.id}",
        at=row.received_at,
        sender=row.sender,
        sender_name=row.sender_name,
        body=row.body,
        status=row.status,
        reason=row.reason,
        run_id=row.run_id,
        media_kind=row.media_kind,
        media_mime=row.media_mime,
        media_size=row.media_size,
        media_status=row.media_status,
        media_reason=row.media_reason,
    )


def _out_view(row: runs.OutboundRow, bot_user_id: str) -> MessageView:
    return MessageView(
        direction="out",
        id=f"out-{row.id}",
        at=row.created_at,
        sender=bot_user_id,
        sender_name=None,
        body=row.body,
        status=row.status,
        reason=row.reason,
        run_id=row.run_id,
    )
