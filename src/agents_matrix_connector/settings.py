"""MATRIX_* settings of the connector."""

import ipaddress
import re
from pathlib import Path
from typing import Literal
from urllib.parse import urlparse

from agents_common.settings import BaseServiceSettings, CsvList
from pydantic import Field, SecretStr, ValidationInfo, field_validator, model_validator
from pydantic_settings import SettingsConfigDict

USER_ID_RE = re.compile(r"^@[^:\s]+:\S+$")
SHA256_HEX_RE = re.compile(r"[0-9a-f]{64}")


def _var(info: ValidationInfo) -> str:
    return f"MATRIX_{str(info.field_name).upper()}"


class ConnectorSettings(BaseServiceSettings):
    """Environment-driven settings shared by every subcommand."""

    model_config = SettingsConfigDict(env_prefix="MATRIX_", extra="ignore")

    homeserver_url: str
    user_id: str
    device_id: str = "agents-matrix-connector"
    self_identities: CsvList = []
    bridge_bots: CsvList = ["@facebookbot:szymonrichert.pl"]
    puppet_pattern: str = "^@facebook_(?P<id>[0-9]+):"
    default_policy: Literal["deny", "allow"] = "deny"
    group_trigger: Literal["mention", "all"] = "mention"
    max_new_sessions: int = Field(3, ge=1)
    quota_recheck_seconds: int = Field(300, ge=60)
    max_queued_per_room: int = Field(20, ge=1)
    max_inbound_chars: int = Field(8000, ge=100)
    reply_chunk_chars: int = Field(4000, ge=100, le=20000)
    run_timeout_seconds: int = Field(1800, ge=60)
    poll_seconds: float = Field(3, gt=0)
    sync_timeout_seconds: int = Field(30, ge=1, le=120)
    retention_days: int = Field(30, ge=1)
    backfill_max_events: int = Field(500, ge=1)
    history_crawl_max_events: int = Field(2000, ge=0)
    """Max events the one-time history crawl reads per bound room; 0 disables the crawler."""
    api_allowed_cidrs: CsvList = ["127.0.0.1/32"]
    agent_port: int = 8001
    agent_token_sha256: SecretStr = Field(SecretStr(""), repr=False)
    agent_rate_per_minute: int = Field(20, ge=1)
    agent_room_chunks_per_hour: int = Field(60, ge=1)
    room_requests_per_hour: int = Field(10, ge=1)
    room_notes_max_chars: int = Field(20000, ge=100, le=32000)
    """Max characters (code points) of all note sections of one room together."""
    room_notes_section_max_chars: int = Field(4000, ge=100, le=32000)
    """Max characters (code points) of one note section; at most `room_notes_max_chars`."""
    room_memory_rule: str = ""
    """Replaces `prompt.MEMORY_RULE` in first prompts and the notes GET; empty keeps it."""
    inbound_media_max_bytes: int = Field(26214400, ge=1)
    """Max bytes downloaded for one inbound attachment."""
    inbound_image_max_edge: int = Field(2576, ge=1)
    """Long edge in pixels inbound images are downscaled to."""
    inbound_image_max_pixels: int = Field(40_000_000, ge=1)
    """Max width * height of an inbound image; larger is refused before decoding."""
    inbound_attach_max_bytes: int = Field(6291456, ge=1)
    """Max bytes of one prepared attachment handed to the agent."""
    inbound_attach_max_total_bytes: int = Field(8388608, ge=1)
    """Max bytes of all attachments of one message handed to the agent."""
    inbound_attach_max_count: int = Field(8, ge=1)
    """Max attachments of one message handed to the agent."""
    media_mention_window_seconds: int = Field(120, ge=1)
    """Same-sender media within this many seconds of a mention joins that message."""
    agent_files_per_send: int = Field(4, ge=1)
    """Max files in one agent send."""
    agent_image_max_bytes: int = Field(8000000, ge=1)
    """Max bytes of one outbound image (decimal, under the bridge's 8 MB)."""
    agent_file_max_bytes: int = Field(25000000, ge=1)
    """Max bytes of one other outbound file (decimal, under the bridge's 25 MB)."""
    agent_room_file_bytes_per_hour: int = Field(209715200, ge=1)
    """Max file bytes agent sends may put into one room in the last hour."""
    agent_attachment_requests_per_10min: int = Field(10, ge=1)
    """Max attachment requests agents may make for one room in 600 seconds."""
    anonymize_admins: CsvList = []
    """Matrix user ids or numeric Facebook ids shown as `admin-<sha>` in anonymized rooms."""

    @field_validator("homeserver_url")
    @classmethod
    def _homeserver(cls, value: str, info: ValidationInfo) -> str:
        parsed = urlparse(value)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError(f"{_var(info)}::not an http or https URL")
        return value.rstrip("/")

    @field_validator("user_id")
    @classmethod
    def _user_id(cls, value: str, info: ValidationInfo) -> str:
        if not USER_ID_RE.match(value):
            raise ValueError(f"{_var(info)}::not a Matrix user id (@name:server)")
        return value

    @field_validator("self_identities", "bridge_bots")
    @classmethod
    def _user_ids(cls, value: list[str], info: ValidationInfo) -> list[str]:
        for item in value:
            if not USER_ID_RE.match(item):
                raise ValueError(f"{_var(info)}::not a Matrix user id (@name:server)")
        return value

    @field_validator("anonymize_admins")
    @classmethod
    def _anonymize_admins(cls, value: list[str], info: ValidationInfo) -> list[str]:
        for item in value:
            if not (USER_ID_RE.match(item) or (item.isascii() and item.isdigit())):
                raise ValueError(
                    f"{_var(info)}::not a Matrix user id (@name:server) or a numeric Facebook id"
                )
        return value

    @field_validator("puppet_pattern")
    @classmethod
    def _puppet_pattern(cls, value: str, info: ValidationInfo) -> str:
        try:
            compiled = re.compile(value)
        except re.error as exc:
            raise ValueError(f"{_var(info)}::not a valid regex: {exc}") from None
        if "id" not in compiled.groupindex:
            raise ValueError(f"{_var(info)}::must contain a named group 'id'")
        return value

    @field_validator("api_allowed_cidrs")
    @classmethod
    def _cidrs(cls, value: list[str], info: ValidationInfo) -> list[str]:
        for item in value:
            try:
                ipaddress.ip_network(item, strict=False)
            except ValueError:
                raise ValueError(f"{_var(info)}::not a CIDR: {item!r}") from None
        return value

    @field_validator("agent_token_sha256")
    @classmethod
    def _agent_token_sha256(cls, value: SecretStr, info: ValidationInfo) -> SecretStr:
        digest = value.get_secret_value()
        if digest and not SHA256_HEX_RE.fullmatch(digest):
            raise ValueError(f"{_var(info)}::not 64 lowercase hex characters")
        return value

    @model_validator(mode="after")
    def _agent_port_differs(self):
        if self.agent_port == self.http_port:
            raise ValueError("MATRIX_AGENT_PORT::must differ from MATRIX_HTTP_PORT")
        return self

    @model_validator(mode="after")
    def _section_cap_within_total(self):
        if self.room_notes_section_max_chars > self.room_notes_max_chars:
            raise ValueError(
                "MATRIX_ROOM_NOTES_SECTION_MAX_CHARS::must not exceed MATRIX_ROOM_NOTES_MAX_CHARS"
            )
        return self

    def self_ids(self) -> frozenset[str]:
        return frozenset([self.user_id, *self.self_identities])

    def api_networks(self) -> list[ipaddress.IPv4Network | ipaddress.IPv6Network]:
        return [ipaddress.ip_network(c, strict=False) for c in self.api_allowed_cidrs]


ApiSettings = ConnectorSettings
"""The api never talks to Matrix, so it needs no Matrix access token."""


class BotSettings(ConnectorSettings):
    """Settings of the bot subcommand: adds the Matrix access token."""

    access_token: SecretStr = Field(SecretStr(""), repr=False)
    access_token_file: str = ""
    bridge_provisioning_url: str = ""
    """mautrix-meta provisioning base (`.../_matrix/provision`); empty disables Facebook
    targets (`bridge_unconfigured`)."""

    taskboard_url: str = ""
    """agents-taskboard delegate listener base; used only when approvals are on."""
    taskboard_token: SecretStr = Field(SecretStr(""), repr=False)
    approvals_room: str = ""
    """Matrix room id where approvals are posted and answered; empty turns approvals off."""
    approver_ids: CsvList = []
    """Matrix user ids whose reactions and replies answer approvals."""

    @property
    def approvals_enabled(self) -> bool:
        return bool(self.approvals_room)

    @field_validator("approver_ids")
    @classmethod
    def _approver_ids(cls, value: list[str], info: ValidationInfo) -> list[str]:
        for item in value:
            if not USER_ID_RE.match(item):
                raise ValueError(f"{_var(info)}::not a Matrix user id (@name:server)")
        return value

    @field_validator("bridge_provisioning_url")
    @classmethod
    def _bridge_provisioning_url(cls, value: str, info: ValidationInfo) -> str:
        if not value:
            return value
        parsed = urlparse(value)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError(f"{_var(info)}::not an http or https URL")
        return value.rstrip("/")

    @model_validator(mode="after")
    def _access_token_from_file(self):
        if self.access_token_file:
            try:
                text = Path(self.access_token_file).read_text().strip()
            except OSError as exc:
                raise ValueError(f"MATRIX_ACCESS_TOKEN_FILE::cannot read: {exc.strerror}") from None
            self.access_token = SecretStr(text)
        if not self.access_token.get_secret_value():
            raise ValueError("MATRIX_ACCESS_TOKEN::required")
        return self

    @model_validator(mode="after")
    def _approvals(self):
        if not self.approvals_room:
            return self
        if not self.approvals_room.startswith("!"):
            raise ValueError("MATRIX_APPROVALS_ROOM::not a room id")
        parsed = urlparse(self.taskboard_url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            raise ValueError("MATRIX_TASKBOARD_URL::required when MATRIX_APPROVALS_ROOM is set")
        self.taskboard_url = self.taskboard_url.rstrip("/")
        if not self.taskboard_token.get_secret_value().strip():
            raise ValueError("MATRIX_TASKBOARD_TOKEN::required when MATRIX_APPROVALS_ROOM is set")
        if not self.approver_ids:
            raise ValueError("MATRIX_APPROVER_IDS::required when MATRIX_APPROVALS_ROOM is set")
        if set(self.approver_ids) & (self.self_ids() | set(self.bridge_bots)):
            raise ValueError(
                "MATRIX_APPROVER_IDS::must not include MATRIX_USER_ID,"
                " MATRIX_SELF_IDENTITIES or MATRIX_BRIDGE_BOTS"
            )
        return self
