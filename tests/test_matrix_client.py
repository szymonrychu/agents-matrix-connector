import asyncio
import json
import logging
import traceback

import httpx
import pytest
import uvicorn

from agents_matrix_connector import matrix
from agents_matrix_connector.fake_homeserver import FakeHomeserver
from agents_matrix_connector.matrix import (
    MatrixAuthError,
    MatrixClient,
    MatrixError,
    MatrixForbidden,
    MatrixNotFound,
    MatrixUnavailable,
    MediaTooLarge,
)

pytestmark = pytest.mark.critical

BOT = "@bot:hs"
TOKEN = "syt_c2VjcmV0_very_secret_token"
ROOM = "!a:hs"
ALICE = "@facebook_1:hs"
BASE = "http://hs"
API = "/_matrix/client/v3"


class Recorder(httpx.AsyncBaseTransport):
    """Forwards to an inner transport and keeps every request it saw."""

    def __init__(self, inner: httpx.AsyncBaseTransport):
        self.inner = inner
        self.requests: list[httpx.Request] = []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return await self.inner.handle_async_request(request)

    def calls(self) -> list[tuple[str, str]]:
        return [(r.method, r.url.raw_path.decode().split("?")[0]) for r in self.requests]


@pytest.fixture
def fake() -> FakeHomeserver:
    return FakeHomeserver(BOT, TOKEN)


@pytest.fixture
def recorder(fake) -> Recorder:
    return Recorder(httpx.ASGITransport(app=fake.app))


@pytest.fixture
async def client(recorder):
    async with MatrixClient(BASE, TOKEN, transport=recorder) as c:
        yield c


def name_event(name: str) -> dict:
    return {"type": "m.room.name", "state_key": "", "content": {"name": name}}


def bridge_event() -> dict:
    return {
        "type": "m.bridge",
        "state_key": "fb",
        "content": {"com.beeper.room_type.v2": "dm", "channel": {"displayname": "Alice"}},
    }


def types(events: list[dict]) -> list[str]:
    return [e["type"] for e in events]


async def test_calls_and_paths(fake, recorder, client):
    fake.add_room(ROOM, [name_event("Chat"), bridge_event()], {ALICE: "Alice Smith"})
    fake.invite(ROOM, ALICE)

    assert await client.whoami() == BOT
    filter_id = await client.create_filter(
        BOT, {"room": {"timeline": {"types": ["m.room.message"]}}}
    )
    assert isinstance(filter_id, str) and filter_id
    assert await client.join(ROOM) == ROOM
    state = await client.room_state(ROOM)
    assert {(e["type"], e["state_key"]) for e in state} >= {
        ("m.room.name", ""),
        ("m.bridge", "fb"),
        ("m.room.join_rules", ""),
        ("m.room.member", ALICE),
        ("m.room.member", BOT),
    }
    assert next(e for e in state if e["type"] == "m.room.name")["content"] == {"name": "Chat"}
    assert await client.joined_members(ROOM) == {ALICE: "Alice Smith", BOT: None}
    event_id = await client.send_text(ROOM, "txn/1", "hello")
    assert isinstance(event_id, str) and event_id.startswith("$")
    assert fake.sent(ROOM) == [{"msgtype": "m.text", "body": "hello"}]
    await client.typing(BOT, ROOM, True)
    assert fake.typing_state(ROOM) is True
    await client.typing(BOT, ROOM, False)
    assert fake.typing_state(ROOM) is False

    room = "%21a%3Ahs"
    bot = "%40bot%3Ahs"
    assert recorder.calls() == [
        ("GET", f"{API}/account/whoami"),
        ("POST", f"{API}/user/{bot}/filter"),
        ("POST", f"{API}/join/{room}"),
        ("GET", f"{API}/rooms/{room}/state"),
        ("GET", f"{API}/rooms/{room}/joined_members"),
        ("PUT", f"{API}/rooms/{room}/send/m.room.message/txn%2F1"),
        ("PUT", f"{API}/rooms/{room}/typing/{bot}"),
        ("PUT", f"{API}/rooms/{room}/typing/{bot}"),
    ]
    for request in recorder.requests:
        assert request.headers["authorization"] == f"Bearer {TOKEN}"
    send, typing_on, typing_off = recorder.requests[5:]
    assert json.loads(send.content) == {"msgtype": "m.text", "body": "hello"}
    assert json.loads(typing_on.content) == {"typing": True, "timeout": 30000}
    assert json.loads(typing_off.content) == {"typing": False}
    assert json.loads(recorder.requests[1].content) == {
        "room": {"timeline": {"types": ["m.room.message"]}}
    }


async def test_sync_shape_and_long_poll(fake, recorder, client):  # noqa: PLR0915
    fake.add_room(ROOM, [name_event("Chat")], {ALICE: "Alice Smith"})
    fake.invite(ROOM, ALICE)

    first = await client.sync(None, 30000, None)
    assert set(first) >= {"next_batch", "rooms"}
    assert set(first["rooms"]) == {"invite", "join", "leave"}
    assert first["rooms"]["join"] == {} and first["rooms"]["leave"] == {}
    invite_state = first["rooms"]["invite"][ROOM]["invite_state"]["events"]
    assert "m.room.name" in types(invite_state)
    member = next(e for e in invite_state if e["type"] == "m.room.member")
    assert member["state_key"] == BOT and member["sender"] == ALICE
    assert member["content"]["membership"] == "invite"
    request = recorder.requests[-1]
    assert request.url.params.get("timeout") == "30000"
    assert "since" not in request.url.params and "filter" not in request.url.params
    assert request.extensions["timeout"]["read"] == 40.0

    await client.join(ROOM)
    filter_id = await client.create_filter(
        BOT, {"room": {"timeline": {"types": ["m.room.message", "m.room.member"]}}}
    )
    joined = await client.sync(first["next_batch"], 0, filter_id)
    request = recorder.requests[-1]
    assert request.url.params["since"] == first["next_batch"]
    assert request.url.params["filter"] == filter_id
    assert request.extensions["timeout"]["read"] == 10.0
    assert joined["next_batch"] != first["next_batch"]
    assert joined["rooms"]["invite"] == {}
    room = joined["rooms"]["join"][ROOM]
    assert ("m.room.name", "") in {(e["type"], e["state_key"]) for e in room["state"]["events"]}
    assert room["timeline"]["limited"] is False
    assert [(e["type"], e["state_key"]) for e in room["timeline"]["events"]] == [
        ("m.room.member", BOT)
    ]

    message_id = fake.post(ROOM, ALICE, {"msgtype": "m.text", "body": "hi"})
    fake.set_state(ROOM, "m.room.topic", "", {"topic": "filtered out"})
    later = await client.sync(joined["next_batch"], 0, filter_id)
    room = later["rooms"]["join"][ROOM]
    assert room["state"]["events"] == []
    [event] = room["timeline"]["events"]
    assert event["event_id"] == message_id
    assert event["sender"] == ALICE
    assert event["content"] == {"msgtype": "m.text", "body": "hi"}
    assert isinstance(event["origin_server_ts"], int)

    full = await client.sync(later["next_batch"], 0, filter_id, full_state=True)
    assert recorder.requests[-1].url.params["full_state"] == "true"
    full_state = full["rooms"]["join"][ROOM]["state"]["events"]
    assert ("m.room.member", ALICE) in {(e["type"], e["state_key"]) for e in full_state}

    poll = asyncio.create_task(client.sync(later["next_batch"], 5000, filter_id))
    for _ in range(20):
        await asyncio.sleep(0)
    assert not poll.done()
    woke_id = fake.post(ROOM, ALICE, {"msgtype": "m.text", "body": "wake"})
    woke = await asyncio.wait_for(poll, 2)
    assert [e["event_id"] for e in woke["rooms"]["join"][ROOM]["timeline"]["events"]] == [woke_id]

    empty = await client.sync(woke["next_batch"], 20, filter_id)
    assert empty["rooms"] == {"invite": {}, "join": {}, "leave": {}}
    assert empty["next_batch"] == woke["next_batch"]

    fake.set_member(ROOM, BOT, "leave")
    left = await client.sync(woke["next_batch"], 0, filter_id)
    assert ROOM not in left["rooms"]["join"]
    leave_timeline = left["rooms"]["leave"][ROOM]["timeline"]["events"]
    assert leave_timeline[-1]["state_key"] == BOT
    assert leave_timeline[-1]["content"]["membership"] == "leave"


async def test_error_mapping(fake, client):
    cases = [
        (401, None, MatrixAuthError, "M_UNKNOWN_TOKEN"),
        (403, "M_UNKNOWN_TOKEN", MatrixAuthError, "M_UNKNOWN_TOKEN"),
        (403, "M_MISSING_TOKEN", MatrixAuthError, "M_MISSING_TOKEN"),
        (403, None, MatrixForbidden, "M_FORBIDDEN"),
        (404, None, MatrixNotFound, "M_NOT_FOUND"),
        (400, "M_BAD_JSON", MatrixError, "M_BAD_JSON"),
        (500, None, MatrixUnavailable, "M_UNKNOWN"),
        (502, None, MatrixUnavailable, "M_UNKNOWN"),
    ]
    for status, errcode, cls, expected_errcode in cases:
        fake.fail_next("whoami", status, errcode)
        with pytest.raises(MatrixError) as exc:
            await client.whoami()
        assert type(exc.value) is cls, (status, errcode)
        assert exc.value.status == status
        assert exc.value.errcode == expected_errcode
        assert exc.value.error
    for cls in (MatrixAuthError, MatrixForbidden, MatrixNotFound, MatrixUnavailable):
        assert issubclass(cls, MatrixError)

    with pytest.raises(MatrixNotFound) as missing:
        await client.room_state("!nowhere:hs")
    assert missing.value.errcode == "M_NOT_FOUND"

    fake.revoke_token()
    with pytest.raises(MatrixAuthError) as revoked:
        await client.whoami()
    assert (revoked.value.status, revoked.value.errcode) == (401, "M_UNKNOWN_TOKEN")

    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    async with MatrixClient(BASE, TOKEN, transport=httpx.MockTransport(refuse)) as down:
        with pytest.raises(MatrixUnavailable) as transport:
            await down.whoami()
    assert transport.value.status is None
    assert transport.value.errcode is None
    assert "connection refused" in transport.value.error


async def test_rate_limit_retry_once(fake, monkeypatch, client):
    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(matrix, "_sleep", fake_sleep)
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})

    fake.fail_next("send_text", 429, retry_after_ms=1500)
    event_id = await client.send_text(ROOM, "t1", "hi")
    assert event_id
    assert slept == [1.5]
    assert fake.sent(ROOM) == [{"msgtype": "m.text", "body": "hi"}]

    slept.clear()
    fake.fail_next("send_text", 429, retry_after_ms=60000)
    fake.fail_next("send_text", 429, retry_after_ms=60000)
    with pytest.raises(MatrixUnavailable) as exc:
        await client.send_text(ROOM, "t2", "again")
    assert slept == [10.0]
    assert (exc.value.status, exc.value.errcode) == (429, "M_LIMIT_EXCEEDED")
    assert fake.sent(ROOM) == [{"msgtype": "m.text", "body": "hi"}]


async def test_txn_id_dedupe(fake, client):
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})
    first = await client.send_text(ROOM, "mxc-1-0", "hello")
    again = await client.send_text(ROOM, "mxc-1-0", "hello")
    assert again == first
    assert fake.sent(ROOM) == [{"msgtype": "m.text", "body": "hello"}]
    other = await client.send_text(ROOM, "mxc-1-1", "second")
    assert other != first
    assert fake.sent(ROOM) == [
        {"msgtype": "m.text", "body": "hello"},
        {"msgtype": "m.text", "body": "second"},
    ]
    sync = await client.sync(None, 0, None)
    bodies = [
        e["content"]["body"]
        for e in sync["rooms"]["join"][ROOM]["timeline"]["events"]
        if e["type"] == "m.room.message"
    ]
    assert bodies == ["hello", "second"]


async def test_send_event_type_and_content(fake, recorder, client):
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})
    reply = {
        "msgtype": "m.text",
        "body": "answer",
        "m.relates_to": {"m.in_reply_to": {"event_id": "$target"}},
    }
    reaction = {
        "m.relates_to": {"rel_type": "m.annotation", "event_id": "$target", "key": "\U0001f44d"}
    }

    reply_id = await client.send_event(ROOM, "m.room.message", "txn/r", reply)
    reaction_id = await client.send_event(ROOM, "m.reaction", "txn/e", reaction)
    assert reply_id.startswith("$") and reaction_id.startswith("$") and reply_id != reaction_id
    assert fake.sent(ROOM) == [reply, reaction]

    room = "%21a%3Ahs"
    assert recorder.calls() == [
        ("PUT", f"{API}/rooms/{room}/send/m.room.message/txn%2Fr"),
        ("PUT", f"{API}/rooms/{room}/send/m.reaction/txn%2Fe"),
    ]
    assert [json.loads(r.content) for r in recorder.requests] == [reply, reaction]
    sync = await client.sync(None, 0, None)
    timeline = sync["rooms"]["join"][ROOM]["timeline"]["events"]
    assert [(e["type"], e["event_id"]) for e in timeline if e["type"] != "m.room.member"][-2:] == [
        ("m.room.message", reply_id),
        ("m.reaction", reaction_id),
    ]

    again = await client.send_event(ROOM, "m.reaction", "txn/e", reaction)
    assert again == reaction_id
    assert fake.sent(ROOM) == [reply, reaction]

    recorder.requests.clear()
    text_id = await client.send_text(ROOM, "txn/t", "plain")
    assert text_id.startswith("$")
    assert recorder.calls() == [("PUT", f"{API}/rooms/{room}/send/m.room.message/txn%2Ft")]
    assert json.loads(recorder.requests[0].content) == {"msgtype": "m.text", "body": "plain"}


async def test_send_event_errors(fake, client):
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})
    content = {"m.relates_to": {"rel_type": "m.annotation", "event_id": "$e", "key": "x"}}
    cases = [
        (401, None, MatrixAuthError, "M_UNKNOWN_TOKEN"),
        (403, "M_UNKNOWN_TOKEN", MatrixAuthError, "M_UNKNOWN_TOKEN"),
        (403, None, MatrixForbidden, "M_FORBIDDEN"),
        (404, None, MatrixNotFound, "M_NOT_FOUND"),
        (400, "M_BAD_JSON", MatrixError, "M_BAD_JSON"),
        (500, None, MatrixUnavailable, "M_UNKNOWN"),
    ]
    for status, errcode, cls, expected_errcode in cases:
        fake.fail_next("send_text", status, errcode)
        with pytest.raises(MatrixError) as exc:
            await client.send_event(ROOM, "m.reaction", "t1", content)
        assert type(exc.value) is cls, (status, errcode)
        assert exc.value.status == status
        assert exc.value.errcode == expected_errcode
    assert fake.sent(ROOM) == []

    fake.add_room("!other:hs", [], {ALICE: "Alice"})
    with pytest.raises(MatrixForbidden):
        await client.send_event("!other:hs", "m.reaction", "t2", content)
    with pytest.raises(MatrixNotFound):
        await client.send_event("!nowhere:hs", "m.reaction", "t3", content)

    def refuse(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    async with MatrixClient(BASE, TOKEN, transport=httpx.MockTransport(refuse)) as down:
        with pytest.raises(MatrixUnavailable) as transport:
            await down.send_event(ROOM, "m.reaction", "t4", content)
    assert transport.value.status is None


async def test_join_needs_invite(fake, client):
    fake.add_room(ROOM, [], {ALICE: "Alice"})
    with pytest.raises(MatrixForbidden) as exc:
        await client.join(ROOM)
    assert (exc.value.status, exc.value.errcode) == (403, "M_FORBIDDEN")
    with pytest.raises(MatrixForbidden):
        await client.send_text(ROOM, "t1", "not a member")
    assert fake.sent(ROOM) == []

    fake.invite(ROOM, ALICE)
    assert await client.join(ROOM) == ROOM
    assert BOT in await client.joined_members(ROOM)

    fake.add_room("!public:hs", [], {ALICE: "Alice"}, join_rule="public")
    assert await client.join("!public:hs") == "!public:hs"
    with pytest.raises(MatrixNotFound):
        await client.join("!nowhere:hs")


async def test_token_redacted(fake, client, monkeypatch, caplog):
    async def no_sleep(seconds: float) -> None:
        return None

    monkeypatch.setattr(matrix, "_sleep", no_sleep)
    caplog.set_level(logging.DEBUG)
    assert TOKEN not in repr(client)
    assert TOKEN not in str(client)

    errors: list[MatrixError] = []
    fake.fail_next("whoami", 429, retry_after_ms=1)
    fake.fail_next("whoami", 429, retry_after_ms=1)
    with pytest.raises(MatrixUnavailable) as limited:
        await client.whoami()
    errors.append(limited.value)
    fake.revoke_token()
    with pytest.raises(MatrixAuthError) as revoked:
        await client.whoami()
    errors.append(revoked.value)

    def echo_token(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"errcode": "M_UNKNOWN", "error": f"bad {TOKEN}"})

    def leak_in_transport(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"refused with {TOKEN}", request=request)

    for handler in (echo_token, leak_in_transport):
        async with MatrixClient(BASE, TOKEN, transport=httpx.MockTransport(handler)) as other:
            assert TOKEN not in repr(other)
            with pytest.raises(MatrixUnavailable) as exc:
                await other.whoami()
            errors.append(exc.value)

    for error in errors:
        assert TOKEN not in str(error)
        assert TOKEN not in repr(error)
        assert TOKEN not in error.error
        assert TOKEN not in "".join(traceback.format_exception(error))
    assert TOKEN not in caplog.text


def test_fake_app_is_asgi3_for_uvicorn(fake):
    config = uvicorn.Config(fake.app, lifespan="on")
    config.load()
    assert config.interface == "asgi3"


async def test_room_messages(fake, recorder, client, monkeypatch):
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})
    ids = [fake.post(ROOM, ALICE, {"msgtype": "m.text", "body": f"m{n}"}) for n in range(5)]
    head = (await client.sync(None, 0, None))["next_batch"]

    page = await client.room_messages(ROOM, head, limit=2)
    request = recorder.requests[-1]
    assert recorder.calls()[-1] == ("GET", f"{API}/rooms/%21a%3Ahs/messages")
    assert dict(request.url.params) == {"from": head, "dir": "b", "limit": "2"}
    assert request.headers["authorization"] == f"Bearer {TOKEN}"
    assert page["start"] == head
    assert [e["event_id"] for e in page["chunk"]] == [ids[4], ids[3]]
    assert page["chunk"][0]["content"] == {"msgtype": "m.text", "body": "m4"}

    only_messages = {"types": ["m.room.message"]}
    rest = await client.room_messages(ROOM, page["end"], filter=only_messages)
    params = recorder.requests[-1].url.params
    assert params["limit"] == "100" and params["dir"] == "b"
    assert json.loads(params["filter"]) == only_messages
    assert [e["event_id"] for e in rest["chunk"]] == [ids[2], ids[1], ids[0]]
    assert "end" not in rest

    forward = await client.room_messages(ROOM, page["end"], direction="f", filter=only_messages)
    assert recorder.requests[-1].url.params["dir"] == "f"
    assert [e["event_id"] for e in forward["chunk"]] == [ids[3], ids[4]]

    for status, cls in (
        (401, MatrixAuthError),
        (403, MatrixForbidden),
        (404, MatrixNotFound),
        (500, MatrixUnavailable),
    ):
        fake.fail_next("room_messages", status)
        with pytest.raises(cls):
            await client.room_messages(ROOM, head)
    with pytest.raises(MatrixNotFound):
        await client.room_messages("!nowhere:hs", head)
    fake.add_room("!other:hs", [], {ALICE: "Alice"})
    with pytest.raises(MatrixForbidden):
        await client.room_messages("!other:hs", head)
    with pytest.raises(MatrixError) as invalid:
        await client.room_messages(ROOM, "not-a-token")
    assert (invalid.value.status, invalid.value.errcode) == (400, "M_INVALID_PARAM")

    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(matrix, "_sleep", fake_sleep)
    fake.fail_next("room_messages", 429, retry_after_ms=250)
    assert len((await client.room_messages(ROOM, head, limit=1))["chunk"]) == 1
    assert slept == [0.25]

    def echo_token(request: httpx.Request) -> httpx.Response:
        return httpx.Response(502, json={"errcode": "M_UNKNOWN", "error": f"bad {TOKEN}"})

    async with MatrixClient(BASE, TOKEN, transport=httpx.MockTransport(echo_token)) as other:
        with pytest.raises(MatrixUnavailable) as leaked:
            await other.room_messages(ROOM, head)
    assert TOKEN not in str(leaked.value)
    assert TOKEN not in "".join(traceback.format_exception(leaked.value))


async def test_limited_sync_prev_batch(fake, client):
    fake.add_room(ROOM, [name_event("Chat")], {BOT: "Bot", ALICE: "Alice"})
    first = await client.sync(None, 0, None)
    assert first["rooms"]["join"][ROOM]["timeline"]["limited"] is False

    ids = [fake.post(ROOM, ALICE, {"msgtype": "m.text", "body": f"m{n}"}) for n in range(5)]
    fake.limit_timeline(2)
    later = await client.sync(first["next_batch"], 0, None)
    timeline = later["rooms"]["join"][ROOM]["timeline"]
    assert timeline["limited"] is True
    assert [e["event_id"] for e in timeline["events"]] == ids[3:]
    older = await client.room_messages(
        ROOM, timeline["prev_batch"], filter={"types": ["m.room.message"]}
    )
    assert [e["event_id"] for e in older["chunk"]] == [ids[2], ids[1], ids[0]]

    # State changed inside the gap arrives in the state block of a limited sync.
    fake.set_state(ROOM, "m.room.name", "", {"name": "Renamed"})
    fake.set_member(ROOM, BOT, "join", "Bot renamed")
    for n in range(3):
        fake.post(ROOM, ALICE, {"msgtype": "m.text", "body": f"gap {n}"})
    gap = (await client.sync(later["next_batch"], 0, None))["rooms"]["join"][ROOM]
    assert gap["timeline"]["limited"] is True
    state = {(e["type"], e["state_key"]): e for e in gap["state"]["events"]}
    assert state[("m.room.name", "")]["content"] == {"name": "Renamed"}
    rename = state[("m.room.member", BOT)]
    assert rename["unsigned"]["prev_content"] == {"membership": "join", "displayname": "Bot"}
    create = next(e for e in await client.room_state(ROOM) if e["type"] == "m.room.create")
    assert "prev_content" not in create["unsigned"]

    # Without the override the filter's own timeline limit applies.
    fake.limit_timeline(None)
    filter_id = await client.create_filter(BOT, {"room": {"timeline": {"limit": 1}}})
    since = (await client.sync(None, 0, None))["next_batch"]
    fake.post(ROOM, ALICE, {"msgtype": "m.text", "body": "a"})
    last = fake.post(ROOM, ALICE, {"msgtype": "m.text", "body": "b"})
    capped = (await client.sync(since, 0, filter_id))["rooms"]["join"][ROOM]["timeline"]
    assert capped["limited"] is True
    assert [e["event_id"] for e in capped["events"]] == [last]
    whole = (await client.sync(since, 0, None))["rooms"]["join"][ROOM]["timeline"]
    assert whole["limited"] is False and len(whole["events"]) == 2


async def test_resolve_alias(fake, recorder, client, monkeypatch, caplog):
    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(matrix, "_sleep", fake_sleep)
    caplog.set_level(logging.DEBUG)
    fake.add_room(ROOM, [], {ALICE: "Alice"})
    fake.add_alias("#chat:hs", ROOM)

    assert await client.resolve_alias("#chat:hs") == ROOM
    assert await client.resolve_alias("#missing:hs") is None
    assert recorder.calls() == [
        ("GET", f"{API}/directory/room/%23chat%3Ahs"),
        ("GET", f"{API}/directory/room/%23missing%3Ahs"),
    ]
    for request in recorder.requests:
        assert request.headers["authorization"] == f"Bearer {TOKEN}"

    fake.fail_next("resolve_alias", 429, retry_after_ms=1500)
    assert await client.resolve_alias("#chat:hs") == ROOM
    assert slept == [1.5]

    errors: list[MatrixError] = []
    fake.fail_next("resolve_alias", 403)
    with pytest.raises(MatrixForbidden) as forbidden:
        await client.resolve_alias("#chat:hs")
    errors.append(forbidden.value)
    fake.fail_next("resolve_alias", 502)
    with pytest.raises(MatrixUnavailable) as unavailable:
        await client.resolve_alias("#chat:hs")
    errors.append(unavailable.value)

    def echo_token(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"errcode": "M_UNKNOWN", "error": f"bad {TOKEN}"})

    def leak_in_transport(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"refused with {TOKEN}", request=request)

    for handler in (echo_token, leak_in_transport):
        async with MatrixClient(BASE, TOKEN, transport=httpx.MockTransport(handler)) as other:
            with pytest.raises(MatrixUnavailable) as exc:
                await other.resolve_alias("#chat:hs")
            errors.append(exc.value)

    fake.revoke_token()
    with pytest.raises(MatrixAuthError) as revoked:
        await client.resolve_alias("#chat:hs")
    errors.append(revoked.value)

    for error in errors:
        assert TOKEN not in str(error)
        assert TOKEN not in repr(error)
        assert TOKEN not in "".join(traceback.format_exception(error))
    assert TOKEN not in caplog.text


async def test_send_receipt(fake, recorder, client):
    fake.add_room(ROOM, [], {ALICE: "Alice Smith"})
    fake.invite(ROOM, ALICE)
    await client.join(ROOM)
    recorder.requests.clear()

    await client.send_receipt(ROOM, "$ev/1:hs")

    [request] = recorder.requests
    assert request.method == "POST"
    assert request.url.raw_path.decode() == f"{API}/rooms/%21a%3Ahs/receipt/m.read/%24ev%2F1%3Ahs"
    assert json.loads(request.content) == {}
    assert fake.receipts(ROOM) == ["$ev/1:hs"]

    fake.fail_next("receipt", 403, "M_FORBIDDEN")
    with pytest.raises(MatrixForbidden) as exc:
        await client.send_receipt(ROOM, "$ev2:hs")
    assert (exc.value.status, exc.value.errcode) == (403, "M_FORBIDDEN")
    assert TOKEN not in str(exc.value) and TOKEN not in repr(exc.value)
    assert fake.receipts(ROOM) == ["$ev/1:hs"]

    with pytest.raises(MatrixNotFound):
        await client.send_receipt("!nope:hs", "$ev3:hs")


async def test_create_room_sends_direct_invite(fake, recorder, client):
    room_id = await client.create_room(invite=[ALICE], is_direct=True)
    [request] = recorder.requests
    assert request.method == "POST"
    assert request.url.raw_path.decode() == f"{API}/createRoom"
    assert json.loads(request.content) == {
        "invite": [ALICE],
        "is_direct": True,
        "preset": "trusted_private_chat",
    }
    assert room_id.startswith("!") and room_id.endswith(":hs")
    assert fake.created_rooms() == [
        {"room_id": room_id, "invite": [ALICE], "is_direct": True, "preset": "trusted_private_chat"}
    ]
    assert fake.membership_of(room_id, BOT) == "join"
    assert fake.membership_of(room_id, ALICE) == "invite"

    fake.fail_next("create_room", 400, "M_UNKNOWN")
    with pytest.raises(MatrixError) as exc:
        await client.create_room(invite=[ALICE], is_direct=True)
    assert exc.value.status == 400


async def test_invite(fake, recorder, client):
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})
    recorder.requests.clear()
    await client.invite(ROOM, "@carol:hs")
    [request] = recorder.requests
    assert request.method == "POST"
    assert request.url.raw_path.decode() == f"{API}/rooms/%21a%3Ahs/invite"
    assert json.loads(request.content) == {"user_id": "@carol:hs"}
    assert fake.invites() == [(ROOM, "@carol:hs")]
    assert fake.membership_of(ROOM, "@carol:hs") == "invite"
    with pytest.raises(MatrixNotFound):
        await client.invite("!nope:hs", "@carol:hs")
    fake.fail_next("invite", 403, "M_FORBIDDEN")
    with pytest.raises(MatrixForbidden):
        await client.invite(ROOM, "@dave:hs")


async def test_account_data_roundtrip(fake, recorder, client):
    await client.set_account_data(BOT, "m.direct", {ALICE: ["!a:hs"]})
    request = recorder.requests[-1]
    assert request.method == "PUT"
    assert request.url.raw_path.decode() == f"{API}/user/%40bot%3Ahs/account_data/m.direct"
    assert await client.get_account_data(BOT, "m.direct") == {ALICE: ["!a:hs"]}
    assert fake.account_data("m.direct") == {ALICE: ["!a:hs"]}


async def test_account_data_missing_is_none(fake, client):
    assert await client.get_account_data(BOT, "m.direct") is None
    fake.fail_next("get_account_data", 502)
    with pytest.raises(MatrixUnavailable):
        await client.get_account_data(BOT, "m.direct")


MEDIA = "/_matrix/client/v1/media"


async def test_download_media_authenticated(fake, client, recorder):
    fake.put_media("hs", "abc", b"bytes")
    assert await client.download_media("hs", "abc", 100) == b"bytes"
    request = recorder.requests[-1]
    assert request.url.raw_path.decode() == f"{MEDIA}/download/hs/abc"
    assert request.headers["authorization"] == f"Bearer {TOKEN}"
    assert fake.media_downloads == ["abc"]


async def test_download_media_cap_content_length(fake, client):
    fake.put_media("hs", "big", b"x" * 11)
    with pytest.raises(MediaTooLarge) as err:
        await client.download_media("hs", "big", 10)
    assert err.value.errcode == "too_large"
    assert await client.download_media("hs", "big", 11) == b"x" * 11


async def test_download_media_cap_streamed():
    async def body():
        for _ in range(5):
            yield b"x" * 4

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=body())

    async with MatrixClient(BASE, TOKEN, transport=httpx.MockTransport(handler)) as c:
        with pytest.raises(MediaTooLarge):
            await c.download_media("hs", "abc", 10)
        assert len(await c.download_media("hs", "abc", 20)) == 20


async def test_download_media_not_found(fake, client):
    with pytest.raises(MatrixError) as err:
        await client.download_media("hs", "nope", 10)
    assert err.value.status == 404 and err.value.errcode == "M_NOT_FOUND"
    fake.put_media("hs", "bad", b"x")
    fake.fail_media("bad", 500)
    with pytest.raises(MatrixUnavailable):
        await client.download_media("hs", "bad", 10)
    fake.revoke_token()
    with pytest.raises(MatrixAuthError):
        await client.download_media("hs", "abc", 10)


async def test_upload_media_returns_content_uri(fake, client, recorder):
    uri = await client.upload_media(b"data", "image/png", "My Chart (1).png")
    assert uri == "mxc://hs/up1"
    assert fake.uploads == [("My Chart (1).png", "image/png", b"data")]
    request = recorder.requests[-1]
    assert request.method == "POST"
    raw = request.url.raw_path.decode()
    assert raw == "/_matrix/media/v3/upload?filename=My%20Chart%20%281%29.png"
    assert request.headers["content-type"] == "image/png"
    assert await client.upload_media(b"d2", "text/plain", "a.txt") == "mxc://hs/up2"


async def test_media_config_upload_size(fake, client):
    assert await client.media_config() == 52428800
    fake.upload_size = 1000
    assert await client.media_config() == 1000
    fake.upload_size = None
    assert await client.media_config() is None


async def test_media_token_redacted_in_errors(caplog):
    def echo_token(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"errcode": "M_UNKNOWN", "error": f"bad {TOKEN}"})

    def leak_in_transport(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError(f"refused with {TOKEN}", request=request)

    caplog.set_level(logging.DEBUG)
    errors: list[MatrixError] = []
    for handler in (echo_token, leak_in_transport):
        async with MatrixClient(BASE, TOKEN, transport=httpx.MockTransport(handler)) as c:
            for call in (
                c.download_media("hs", "abc", 10),
                c.upload_media(b"x", "text/plain", "a.txt"),
                c.media_config(),
            ):
                with pytest.raises(MatrixUnavailable) as err:
                    await call
                errors.append(err.value)
    for err in errors:
        assert TOKEN not in str(err) and TOKEN not in repr(err.args)
        assert TOKEN not in "".join(traceback.format_exception(err))
    assert TOKEN not in caplog.text


async def test_room_messages_without_from(fake, recorder, client):
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})
    fake.post(ROOM, ALICE, {"msgtype": "m.text", "body": "hi"})
    page = await client.room_messages(ROOM, None, limit=5)
    assert [e["content"]["body"] for e in page["chunk"] if e["type"] == "m.room.message"] == ["hi"]
    request = [r for r in recorder.requests if r.url.path.endswith("/messages")][-1]
    assert "from" not in request.url.params
    assert request.url.params["dir"] == "b"


async def test_event_context_start_token(fake, recorder, client):
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})
    first = fake.post(ROOM, ALICE, {"msgtype": "m.text", "body": "one"})
    second = fake.post(ROOM, ALICE, {"msgtype": "m.text", "body": "two"})
    one = await client.event_context(ROOM, first)
    two = await client.event_context(ROOM, second)
    assert one["event"]["event_id"] == first
    assert int(two["start"][1:]) == int(one["start"][1:]) + 1
    assert two["end"] == f"t{int(two['start'][1:]) + 1}"
    request = [r for r in recorder.requests if "/context/" in r.url.path][0]
    assert request.url.params["limit"] == "0"
    with pytest.raises(MatrixNotFound):
        await client.event_context(ROOM, "$missing:hs")


async def test_retry_after_header_preferred(fake, monkeypatch, client):
    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(matrix, "_sleep", fake_sleep)
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})
    fake.fail_next("send_text", 429, retry_after_ms=9000, retry_after_header="3")
    assert await client.send_text(ROOM, "t1", "hi")
    assert slept == [3.0]


async def test_retry_after_http_date(fake, monkeypatch, client):
    from datetime import UTC, datetime, timedelta
    from email.utils import format_datetime

    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(matrix, "_sleep", fake_sleep)
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})
    when = format_datetime(datetime.now(UTC) + timedelta(seconds=6), usegmt=True)
    fake.fail_next("send_text", 429, retry_after_header=when)
    assert await client.send_text(ROOM, "t1", "hi")
    assert len(slept) == 1
    assert 3.0 <= slept[0] <= 6.0


def test_retry_after_non_ascii_digits_ignored():
    response = httpx.Response(429, headers={"Retry-After": "\u00b2".encode()}, json={})
    assert matrix.retry_after_seconds(response) is None
    fallback = httpx.Response(
        429, headers={"Retry-After": "\u0661\u0662".encode()}, json={"retry_after_ms": 4000}
    )
    assert matrix.retry_after_seconds(fallback) == 4.0


async def test_persistent_429_carries_retry_after(fake, monkeypatch, client):
    slept: list[float] = []

    async def fake_sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(matrix, "_sleep", fake_sleep)
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})
    fake.fail_next("send_text", 429, retry_after_header="120")
    fake.fail_next("send_text", 429, retry_after_header="120")
    with pytest.raises(MatrixUnavailable) as exc:
        await client.send_text(ROOM, "t1", "hi")
    assert slept == [10.0]
    assert exc.value.retry_after == 120.0
    fake.fail_next("send_text", 500)
    with pytest.raises(MatrixUnavailable) as other:
        await client.send_text(ROOM, "t2", "hi")
    assert other.value.retry_after is None


async def test_redact_helper_strips_content(fake, client):
    fake.add_room(ROOM, [], {BOT: "Bot", ALICE: "Alice"})
    target = fake.post(ROOM, ALICE, {"msgtype": "m.text", "body": "secret"})
    redaction = fake.redact(ROOM, target, ALICE)
    page = await client.room_messages(ROOM, None, limit=10)
    by_id = {e["event_id"]: e for e in page["chunk"]}
    assert by_id[target]["content"] == {}
    assert by_id[target]["unsigned"]["redacted_because"]["event_id"] == redaction
    assert by_id[redaction]["type"] == "m.room.redaction"
    assert by_id[redaction]["content"] == {"redacts": target}
