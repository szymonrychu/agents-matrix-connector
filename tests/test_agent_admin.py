"""The admin surface on the token-gated agent listener: rules and rooms for the superleader."""

import json
import uuid

import httpx
import pytest
from api_helpers import DM, make_settings, seed
from test_agent_gate import bearer, make_token

from agents_matrix_connector.api.agent import ADMIN_PREFIX, CHAT_PREFIX, create_agent_app
from agents_matrix_connector.db import rules

ROOM_X = "!x:szymonrichert.pl"
PRESET = uuid.UUID("00000000-0000-0000-0000-0000000000aa")


@pytest.fixture
async def admin(pool, orchestrator):
    token, digest = make_token()
    app = create_agent_app(pool, orchestrator, make_settings(agent_token_sha256=digest))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://agents" + ADMIN_PREFIX
    ) as client:
        yield client, bearer(token)


def test_admin_prefix_is_under_chat():
    assert ADMIN_PREFIX == CHAT_PREFIX + "/admin"


async def test_admin_routes_need_the_bearer(admin):
    client, _ = admin
    calls = [
        ("GET", "/rooms", None),
        ("PUT", f"/rooms/{DM}/settings", {"trigger": "all"}),
        ("GET", "/rules", None),
        ("POST", "/rules", {"list": "allow", "kind": "room", "value": ROOM_X}),
        ("DELETE", "/rules/1", None),
        ("GET", f"/rooms/{DM}", None),
        ("GET", "/users", None),
        ("POST", f"/rooms/{DM}/allow", {}),
    ]
    for method, path, body in calls:
        r = await client.request(method, path, json=body)
        assert r.status_code == 401, (method, path)
        assert r.json()["error"]["code"] == "unauthorized"
        wrong = await client.request(
            method, path, json=body, headers={"Authorization": "Bearer nope"}
        )
        assert wrong.status_code == 401, (method, path)


async def test_rules_and_rooms_with_the_bearer(admin, conn):
    client, headers = admin
    await seed(conn)
    created = await client.post(
        "/rules", json={"list": "allow", "kind": "room", "value": ROOM_X}, headers=headers
    )
    assert created.status_code == 201
    rule_id = created.json()["id"]
    listed = await client.get("/rules", headers=headers)
    assert rule_id in [r["id"] for r in listed.json()["allow"]]
    assert (await client.delete(f"/rules/{rule_id}", headers=headers)).status_code == 204
    after = await client.get("/rules", headers=headers)
    assert rule_id not in [r["id"] for r in after.json()["allow"]]

    rooms = await client.get("/rooms", headers=headers)
    assert rooms.status_code == 200 and DM in {r["room_id"] for r in rooms.json()}
    put = await client.put(
        f"/rooms/{DM}/settings",
        json={"trigger": "all", "agents_may_initiate": True},
        headers=headers,
    )
    assert put.status_code == 200
    assert put.json()["trigger"] == "all" and put.json()["agents_may_initiate"] is True
    anonymized = await client.put(
        f"/rooms/{DM}/settings", json={"anonymize_names": True}, headers=headers
    )
    assert anonymized.status_code == 200 and anonymized.json()["anonymize_names"] is True
    rooms = await client.get("/rooms", headers=headers)
    assert {r["room_id"]: r["name"] for r in rooms.json()}[DM] == "Alice"
    missing = await client.put("/rooms/!nope:x/settings", json={}, headers=headers)
    assert missing.status_code == 404


async def test_admin_room_settings_aliases(admin, conn):
    client, headers = admin
    await seed(conn)
    put = await client.put(
        f"/rooms/{DM}/settings", json={"agent_aliases": ["bot"]}, headers=headers
    )
    assert put.status_code == 200 and put.json()["agent_aliases"] == ["bot"]


async def test_admin_overrides_are_checked_and_stored_as_agent(admin, conn, fake):
    client, headers = admin
    await seed(conn)
    preset = fake.add_preset("chat")
    body = {"preset_id": str(preset.id), "overrides": {"usage_quota": {"five_hour_pct": 90}}}

    fake.refuse_overrides(403, "override_not_tighter", ["usage_quota"])
    refused = await client.put(f"/rooms/{DM}/settings", json=body, headers=headers)
    assert refused.status_code == 403
    assert refused.json()["error"]["code"] == "override_not_tighter"
    assert refused.json()["error"]["fields"] == ["usage_quota"]
    assert fake.override_checks[-1]["written_by"] == "agent"
    cur = await conn.execute("SELECT count(*) FROM room_settings WHERE room_id = %s", (DM,))
    assert (await cur.fetchone())[0] == 0

    fake.accept_overrides()
    saved = await client.put(f"/rooms/{DM}/settings", json=body, headers=headers)
    assert saved.status_code == 200
    assert saved.json()["overrides_by"] == "agent"
    assert saved.json()["overrides"] == {"usage_quota": {"five_hour_pct": 90}}


async def test_unknown_preset_goes_through_the_orchestrator(admin, conn):
    client, headers = admin
    await seed(conn)
    r = await client.put(
        f"/rooms/{DM}/settings",
        json={"preset_id": "00000000-0000-0000-0000-000000000001"},
        headers=headers,
    )
    assert r.status_code == 422 and r.json()["error"]["code"] == "unknown_preset"


async def test_only_the_admin_routes_are_served(admin):
    client, headers = admin
    for method, path in [
        ("PATCH", "/rules/1"),
        ("GET", "/settings"),
        ("PUT", "/settings"),
        ("GET", "/messages"),
        ("GET", "/meta"),
    ]:
        r = await client.request(method, path, headers=headers)
        assert r.status_code in (404, 405), (method, path, r.status_code)


async def test_admin_room_detail_and_users_routes(admin, conn):
    client, headers = admin
    await seed(conn)
    room = await client.get(f"/rooms/{DM}", headers=headers)
    assert room.status_code == 200
    body = room.json()
    assert body["room_id"] == DM and body["members"] and "pending" in body
    assert "effective_preset_id" in body
    assert (await client.get("/rooms/!nope:x", headers=headers)).status_code == 404
    users = await client.get("/users", params={"q": "bob"}, headers=headers)
    assert users.status_code == 200
    assert [u["display_name"] for u in users.json()] == ["Bob B"]
    assert (await client.get(f"/rooms/{DM}")).status_code == 401
    assert (await client.get("/users")).status_code == 401


async def test_admin_allow_needs_bearer(admin, conn):
    client, headers = admin
    await seed(conn)
    assert (await client.post(f"/rooms/{DM}/allow", json={})).status_code == 401
    r = await client.post(
        "/rooms/!grp:x/allow", json={"trigger": "all"}, headers={**headers, "X-Orch-Slug": "s-1"}
    )
    assert r.status_code == 200
    assert r.json()["access"]["state"] == "allowed" and r.json()["rule_id"] > 0


@pytest.mark.parametrize("value", [True, False])
async def test_admin_settings_accept_agents_may_send_files(admin, conn, value):
    client, headers = admin
    await seed(conn)
    r = await client.put(
        f"/rooms/{DM}/settings", json={"agents_may_send_files": value}, headers=headers
    )
    assert r.status_code == 200, r.text
    assert r.json()["agents_may_send_files"] is value
    detail = await client.get(f"/rooms/{DM}", headers=headers)
    assert detail.json()["agents_may_send_files"] is value


async def test_admin_settings_keep_agents_may_send_files(admin, conn, pool):
    client, headers = admin
    await seed(conn)
    await rules.set_room_settings(
        pool, DM, preset_id=None, trigger=None, agents_may_send_files=True
    )
    saved = await client.put(f"/rooms/{DM}/settings", json={"trigger": "all"}, headers=headers)
    assert saved.status_code == 200
    assert saved.json()["agents_may_send_files"] is True
    assert (await client.get(f"/rooms/{DM}", headers=headers)).json()["agents_may_send_files"]


def test_admin_openapi_body_has_files_flag():
    from agents_matrix_connector.api import openapi

    schema = json.loads(openapi.export_agent())["components"]["schemas"]
    assert "agents_may_send_files" in schema["AdminRoomSettingsIn"]["properties"]


@pytest.mark.parametrize("route", ["settings", "allow"])
@pytest.mark.parametrize(
    ("sent", "preset_kept", "trigger_kept"),
    [
        ({}, True, True),
        ({"trigger": "mention"}, True, False),
        ({"preset_id": None}, False, True),
        ({"preset_id": None, "trigger": None}, False, False),
    ],
)
async def test_admin_settings_and_allow_keep_omitted_preset_and_trigger(
    admin, conn, pool, route, sent, preset_kept, trigger_kept
):
    client, headers = admin
    await seed(conn)
    stored = await rules.set_room_settings(pool, DM, preset_id=PRESET, trigger="all")
    assert stored.preset_id == PRESET
    if route == "settings":
        r = await client.put(f"/rooms/{DM}/settings", json=sent, headers=headers)
    else:
        r = await client.post(f"/rooms/{DM}/allow", json=sent, headers=headers)
    assert r.status_code == 200, r.text
    after = await rules.get_room_settings(pool, DM)
    assert (after.preset_id == PRESET) is preset_kept
    assert (after.trigger == "all") is trigger_kept


async def test_admin_notes_get_without_binding(admin, conn):
    client, headers = admin
    await seed(conn)
    r = await client.get(f"/rooms/{DM}/notes", headers=headers)
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["room_id"] == DM and body["body"] == "" and len(body["sections"]) == 5
    assert body["rule"] and body["max_chars"] > 0 and body["section_max_chars"] > 0


async def test_admin_notes_section_update(admin, conn, caplog):
    client, headers = admin
    await seed(conn)
    slug = {"X-Orch-Slug": "cron-dream"}
    path = f"/rooms/{DM}/notes/sections/preferences"
    with caplog.at_level("INFO", logger="agents_matrix_connector.api.agent"):
        put = await client.put(
            path, json={"body": "- likes tea", "expected_version": 0}, headers={**headers, **slug}
        )
    assert put.status_code == 200, put.text
    assert put.json()["body"] == "## Preferences\n- likes tea"
    got = await client.get(f"/rooms/{DM}/notes", params={"section": "preferences"}, headers=headers)
    assert [(s["key"], s["version"]) for s in got.json()["sections"]] == [("preferences", 1)]
    stale = await client.put(path, json={"body": "x", "expected_version": 0}, headers=headers)
    assert stale.status_code == 409
    assert stale.json()["error"]["code"] == "version_conflict"
    lines = [x.getMessage() for x in caplog.records if "admin notes update" in x.getMessage()]
    assert lines == [f"admin notes update session=cron-dream room={DM} section=preferences"]
    assert "likes tea" not in caplog.text


async def test_admin_notes_unknown_room_404(admin, conn):
    client, headers = admin
    await seed(conn)
    assert (await client.get("/rooms/!nope:x/notes", headers=headers)).status_code == 404
    r = await client.put(
        "/rooms/!nope:x/notes/sections/requests",
        json={"body": "x", "expected_version": 0},
        headers=headers,
    )
    assert r.status_code == 404
    assert r.json()["error"]["code"] == "not_found"


async def test_admin_notes_need_bearer(admin, conn):
    client, _ = admin
    await seed(conn)
    assert (await client.get(f"/rooms/{DM}/notes")).status_code == 401
    r = await client.put(
        f"/rooms/{DM}/notes/sections/requests", json={"body": "x", "expected_version": 0}
    )
    assert r.status_code == 401


@pytest.mark.parametrize("route", ["settings", "allow"])
async def test_agent_preset_move_rechecks_user_overrides_as_agent(admin, conn, fake, route):
    client, headers = admin
    await seed(conn)
    old, new = fake.add_preset("old"), fake.add_preset("new")
    await conn.execute(
        "INSERT INTO room_settings (room_id, preset_id, overrides, overrides_by)"
        " VALUES (%s, %s, '{\"replicas\": 2}', 'user')",
        (DM, old.id),
    )
    call = client.put if route == "settings" else client.post
    fake.refuse_overrides(403, "override_not_tighter", ["replicas"])
    refused = await call(f"/rooms/{DM}/{route}", json={"preset_id": str(new.id)}, headers=headers)
    assert refused.status_code == 403
    assert refused.json()["error"]["code"] == "override_not_tighter"
    assert fake.override_checks[-1]["written_by"] == "agent"
    cur = await conn.execute("SELECT overrides_by FROM room_settings WHERE room_id = %s", (DM,))
    assert (await cur.fetchone())[0] == "user"

    fake.accept_overrides()
    ok = await call(f"/rooms/{DM}/{route}", json={"preset_id": str(new.id)}, headers=headers)
    assert ok.status_code == 200 and ok.json()["overrides_by"] == "agent"
