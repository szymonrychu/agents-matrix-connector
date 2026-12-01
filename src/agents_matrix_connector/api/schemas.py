"""Request and response models of the UI API (`/matrix/api/v1`) and its error type."""

from __future__ import annotations

import uuid
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator

from agents_matrix_connector.discovery import normalize_aliases


class ApiError(Exception):
    """An error answered as `{error: {code, message}}`."""

    def __init__(self, status: int, code: str, message: str, extra: dict[str, Any] | None = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.extra = extra


class AccessView(BaseModel):
    state: Literal["allowed", "denied", "default"]
    reason: str | None
    rule_id: int | None


class SessionView(BaseModel):
    id: uuid.UUID | None
    slug: str | None
    status: str


class BindingView(BaseModel):
    """The room's active binding; a reservation by a first run in progress has no session yet."""

    session_id: uuid.UUID | None
    slug: str | None
    origin: Literal["inbound", "agent"]
    since: datetime


class DeniedSender(BaseModel):
    user_id: str
    display_name: str | None
    facebook_id: str | None


class PendingView(BaseModel):
    """Why a room is waiting: not allowed yet, an open invite, a Messenger message request, and
    the messages the policy refused (count and senders, never bodies)."""

    allowed: bool
    invited: bool
    inviter: str | None
    message_request: bool
    denied_count: int
    last_denied_at: datetime | None
    denied_senders: list[DeniedSender]


class RoomView(BaseModel):
    room_id: str
    name: str | None
    alias: str | None
    kind: str | None
    encrypted: bool
    message_request: bool
    membership: str
    member_count: int
    access: AccessView
    preset_id: uuid.UUID | None
    effective_preset_id: uuid.UUID | None
    """The room's preset, else the default preset."""
    trigger: Literal["all", "mention"] | None
    effective_trigger: Literal["all", "mention"]
    agents_may_initiate: bool
    anonymize_names: bool
    """The chat agent sees pseudonyms (`user-<sha>`, `admin-<sha>`) instead of the people's
    names and ids, and may not send a pseudonym to the room."""
    agent_aliases: list[str]
    """Names people use to call the agent in this room, matched as whole words; the bot's own
    tag and replies to it always count."""
    agents_may_send_files: bool
    """Agents may send workdir files (images, documents) to this room; default false."""
    overrides: dict[str, Any] | None
    """The room's session overrides over its preset, or null."""
    overrides_by: Literal["user", "agent"] | None
    """Who last wrote the overrides: the web UI (user) or an agent through the admin relay."""
    session: SessionView | None
    binding: BindingView | None
    last_event_at: datetime | None
    queued: int
    pending: PendingView


class MemberView(BaseModel):
    user_id: str
    display_name: str | None
    facebook_id: str | None
    membership: str
    access: AccessView


class RoomDetail(RoomView):
    members: list[MemberView]


class UsageQuotaOverride(BaseModel):
    model_config = ConfigDict(extra="forbid")

    five_hour_pct: int | None = Field(default=None, ge=1, le=100)
    seven_day_pct: int | None = Field(default=None, ge=1, le=100)
    seven_day_soft_pct: int | None = Field(default=None, ge=1, le=100)


class ResourceListOverride(BaseModel):
    """cpu and memory only; any other key (gpu, ephemeral-storage, ...) is 422
    `override_field_not_allowed`."""

    model_config = ConfigDict(extra="forbid")

    cpu: str | None = None
    memory: str | None = None


class ResourcesOverride(BaseModel):
    model_config = ConfigDict(extra="forbid")

    requests: ResourceListOverride = ResourceListOverride()
    limits: ResourceListOverride = ResourceListOverride()


class RoomOverrides(BaseModel):
    """The session fields a room may override over its preset when a new session is created.

    Any other key is 422 `override_field_not_allowed`. A field left out or null inherits the
    preset; `start_prompt` replaces it (empty: no start message), `start_prompt_append` is joined
    after it; `questions` picks where the session asks the user (S-181); `usage_quota` and
    `resources` replace the preset's object whole. The orchestrator
    stays the authority on the values (ceilings, privileged presets): see the save-time check.
    """

    model_config = ConfigDict(extra="forbid")

    replicas: int | None = Field(default=None, ge=1)
    max_replicas: int | None = Field(default=None, ge=1)
    start_prompt: str | None = None
    start_prompt_append: str | None = None
    model: str | None = Field(default=None, min_length=1)
    effort: str | None = Field(default=None, min_length=1)
    questions: Literal["tasks", "chat"] | None = None
    usage_quota: UsageQuotaOverride | None = None
    resources: ResourcesOverride | None = None

    def normalized(self) -> dict[str, Any]:
        """The set fields only: a nested object left empty (an empty usage_quota, resources with
        no requests and limits, resource quantities given as "") and an empty `start_prompt_append`
        inherit like an absent field, so they are dropped; nothing left is `{}`, which clears the
        room's overrides. An empty `start_prompt` stays: it means no start message."""
        out = self.model_dump(exclude_none=True)
        if "resources" in out:
            out["resources"] = {
                kind: {name: qty for name, qty in quantities.items() if qty != ""}
                for kind, quantities in out["resources"].items()
            }
            out["resources"] = {k: v for k, v in out["resources"].items() if v}
        if out.get("start_prompt_append") == "":
            del out["start_prompt_append"]
        return {k: v for k, v in out.items() if v != {}}


class _RoomSettingsBase(BaseModel):
    preset_id: uuid.UUID | None = None
    """Omitted keeps the stored preset, an explicit null clears it."""
    trigger: Literal["all", "mention"] | None = None
    """Omitted keeps the stored trigger, an explicit null clears it."""
    agents_may_initiate: bool | None = None
    """None (or omitted) keeps the stored value: the flag is an authorisation grant."""
    anonymize_names: bool | None = None
    """None (or omitted) keeps the stored value."""
    agent_aliases: list[str] | None = None
    """None (or omitted) keeps the stored aliases, a list replaces them, `[]` clears them."""
    overrides: RoomOverrides | None = None
    """None (or omitted) keeps the stored overrides, an object replaces them, `{}` clears them.
    They apply only when the room gets a new session (a bound session keeps its spec)."""

    @field_validator("agent_aliases")
    @classmethod
    def _clean_aliases(cls, value: list[str] | None) -> list[str] | None:
        return None if value is None else list(normalize_aliases(value))


class RoomSettingsIn(_RoomSettingsBase):
    agents_may_send_files: bool | None = None
    """None (or omitted) keeps the stored value: the flag is an authorisation grant."""


class AdminRoomSettingsIn(RoomSettingsIn):
    """The agent admin body: as `RoomSettingsIn` (including `agents_may_send_files`, which the
    superleader-only admin route may set since 2026-11-30); unknown fields are refused."""

    model_config = ConfigDict(extra="forbid")


class RoomAllowIn(BaseModel):
    """As `RoomSettingsIn`: an omitted preset or trigger keeps the stored one, null clears; a null
    `agents_may_initiate` keeps the stored flag."""

    preset_id: uuid.UUID | None = None
    trigger: Literal["all", "mention"] | None = None
    agents_may_initiate: bool | None = None
    agent_aliases: list[str] | None = None
    """As `RoomSettingsIn.agent_aliases`."""

    @field_validator("agent_aliases")
    @classmethod
    def _clean_aliases(cls, value: list[str] | None) -> list[str] | None:
        return None if value is None else list(normalize_aliases(value))


class RoomAllowView(RoomDetail):
    rule_id: int
    """The room's `allow/room` rule."""
    accept_request_id: int | None
    """The queued accept of the room's Messenger message request or invite, if any."""


class MessageView(BaseModel):
    direction: Literal["in", "out"]
    id: str
    at: datetime
    sender: str
    sender_name: str | None
    body: str | None
    status: str
    reason: str | None
    run_id: int | None
    media_kind: Literal["image", "video", "audio", "file", "sticker"] | None = None
    """An inbound message's attachment kind; never the media url or the original file name."""
    media_mime: str | None = None
    """The declared mime type (sender text)."""
    media_size: int | None = None
    """The declared size in bytes (sender text)."""
    media_status: Literal["attached", "not_attached"] | None = None
    """Whether the media reached the agent; None until the worker handled it."""
    media_reason: str | None = None
    """Why it was not attached: too_large, unsupported_type, download_failed, batch_limit,
    undecodable or foreign_media."""


class UserView(BaseModel):
    user_id: str
    display_name: str | None
    facebook_id: str | None
    rooms: list[str]
    access: AccessView


class SyncView(BaseModel):
    last_sync_at: datetime | None
    healthy: bool


class MetaView(BaseModel):
    user_id: str
    homeserver_url: str
    default_policy: Literal["allow", "deny"]
    group_trigger: Literal["all", "mention"]
    rule_kinds: dict[str, list[str]]
    sync: SyncView


class RuleIn(BaseModel):
    list: str
    kind: str
    value: str
    note: str | None = None
    preamble: str | None = None


class RuleView(BaseModel):
    id: int
    list: str
    kind: str
    value: str
    note: str | None
    preamble: str | None
    created_at: datetime


class RulesView(BaseModel):
    allow: list[RuleView]
    deny: list[RuleView]


class RulePatch(BaseModel):
    preamble: str | None


class SettingsIn(BaseModel):
    """A field left out keeps its stored value; null clears it."""

    default_preset_id: uuid.UUID | None = None
    preamble: str | None = None


class TemplatePreviewIn(BaseModel):
    template: str
    context: dict[str, Any] | None = None


class TemplatePreviewError(BaseModel):
    line: int | None
    message: str


class TemplatePreviewView(BaseModel):
    rendered: str | None
    error: TemplatePreviewError | None
    variables: list[str]


class SettingsView(BaseModel):
    default_preset_id: uuid.UUID | None
    preamble: str | None
    default_preamble: str
