import uuid

import psycopg
import pytest
from agents_common.db.pool import open_pool

from agents_matrix_connector.db import rules
from agents_matrix_connector.policy import Rule

pytestmark = pytest.mark.critical

PACKAGE = "agents_matrix_connector"


@pytest.fixture
def url(migrated_db):
    return migrated_db(PACKAGE)


@pytest.fixture
async def pool(url):
    p = await open_pool(url)
    yield p
    await p.close()


async def count(pool) -> int:
    async with pool.connection() as conn:
        cur = await conn.execute("SELECT count(*) FROM access_rules")
        return (await cur.fetchone())[0]


async def test_add_and_list_rules(pool, url):
    first = await rules.add_rule(pool, "allow", "user", "  @facebook_1:hs  ", "alice")
    second = await rules.add_rule(pool, "deny", "display_name", "Spam Bot", None)
    assert first == Rule(first.id, "allow", "user", "@facebook_1:hs")
    assert second.id > first.id
    assert await rules.list_rules(pool) == [first, second]

    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
        assert await rules.list_rules(conn) == [first, second]

    rows = await rules.list_rule_rows(pool)
    assert [r.id for r in rows] == [first.id, second.id]
    assert rows[0].note == "alice"
    assert rows[1].note is None
    assert rows[0].created_at is not None
    assert (rows[0].list, rows[0].kind, rows[0].value) == ("allow", "user", "@facebook_1:hs")


async def test_duplicate_and_invalid_rules(pool):
    await rules.add_rule(pool, "allow", "user", "@a:hs", None)
    with pytest.raises(rules.RuleExists):
        await rules.add_rule(pool, "allow", "user", " @a:hs ", "again")
    with pytest.raises(ValueError, match="display_name"):
        await rules.add_rule(pool, "allow", "display_name", "Eve", None)
    with pytest.raises(ValueError, match="value"):
        await rules.add_rule(pool, "allow", "user", "not-a-user", None)
    assert await count(pool) == 1


async def test_delete_rule(pool):
    rule = await rules.add_rule(pool, "deny", "room", "!r:hs", None)
    assert await rules.delete_rule(pool, rule.id) is True
    assert await rules.list_rules(pool) == []
    assert await rules.delete_rule(pool, rule.id) is False
    assert await rules.delete_rule(pool, 987654) is False


async def test_room_settings_and_default_preset(pool, url):
    assert await rules.get_room_settings(pool, "!r:hs") is None
    preset = uuid.uuid4()
    saved = await rules.set_room_settings(pool, "!r:hs", preset_id=preset, trigger="mention")
    assert saved == rules.RoomSettings(preset_id=preset, trigger="mention")
    assert await rules.get_room_settings(pool, "!r:hs") == saved
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
        assert await rules.get_room_settings(conn, "!r:hs") == saved

    cleared = await rules.set_room_settings(pool, "!r:hs", preset_id=None, trigger=None)
    assert cleared == rules.RoomSettings(preset_id=None, trigger=None)
    assert await rules.get_room_settings(pool, "!r:hs") == cleared

    assert await rules.get_default_preset(pool) is None
    await rules.set_default_preset(pool, preset)
    assert await rules.get_default_preset(pool) == preset
    async with await psycopg.AsyncConnection.connect(url, autocommit=True) as conn:
        assert await rules.get_default_preset(conn) == preset
    await rules.set_default_preset(pool, None)
    assert await rules.get_default_preset(pool) is None


async def test_allow_room_rule_and_settings_idempotent(pool):
    preset = uuid.uuid4()
    async with pool.connection() as conn, conn.transaction():
        first = await rules.allow_room(
            conn,
            "!r:x",
            preset_id=preset,
            trigger="all",
            agents_may_initiate=True,
            note="allowed via api",
        )
    async with pool.connection() as conn, conn.transaction():
        second = await rules.allow_room(
            conn,
            "!r:x",
            preset_id=preset,
            trigger=None,
            agents_may_initiate=None,
            note="again",
        )
    assert first == second
    assert await rules.list_rules(pool) == [Rule(first, "allow", "room", "!r:x")]
    assert await rules.get_room_settings(pool, "!r:x") == rules.RoomSettings(preset, None, True)


async def test_anonymize_names_flag_kept_unless_named(pool):
    fresh = await rules.set_room_settings(pool, "!r:x", preset_id=None, trigger=None)
    assert fresh.anonymize_names is False
    on = await rules.set_room_settings(
        pool, "!r:x", preset_id=None, trigger="all", anonymize_names=True
    )
    assert on == rules.RoomSettings(None, "all", False, True)
    assert await rules.get_room_settings(pool, "!r:x") == on
    kept = await rules.set_room_settings(pool, "!r:x", preset_id=None, trigger=None)
    assert kept.anonymize_names is True
    async with pool.connection() as conn, conn.transaction():
        await rules.allow_room(
            conn, "!r:x", preset_id=None, trigger=None, agents_may_initiate=None, note="n"
        )
    assert (await rules.get_room_settings(pool, "!r:x")).anonymize_names is True
    off = await rules.set_room_settings(
        pool, "!r:x", preset_id=None, trigger=None, anonymize_names=False
    )
    assert off.anonymize_names is False
    new = await rules.set_room_settings(
        pool, "!new:x", preset_id=None, trigger=None, anonymize_names=True
    )
    assert new.anonymize_names is True and new.agents_may_initiate is False


async def test_room_settings_aliases_round_trip(pool):
    fresh = await rules.set_room_settings(pool, "!r:x", preset_id=None, trigger=None)
    assert fresh.agent_aliases == ()
    assert (await rules.get_room_settings(pool, "!r:x")).agent_aliases == ()
    stored = await rules.set_room_settings(
        pool, "!r:x", preset_id=None, trigger=None, agent_aliases=["bot", "Agent"]
    )
    assert stored.agent_aliases == ("bot", "Agent")
    kept = await rules.set_room_settings(
        pool, "!r:x", preset_id=None, trigger="all", agent_aliases=None
    )
    assert kept.agent_aliases == ("bot", "Agent")
    assert (await rules.get_room_settings(pool, "!r:x")).agent_aliases == ("bot", "Agent")
    cleared = await rules.set_room_settings(
        pool, "!r:x", preset_id=None, trigger="all", agent_aliases=[]
    )
    assert cleared.agent_aliases == ()
    assert (await rules.get_room_settings(pool, "!r:x")).agent_aliases == ()


async def test_allow_room_aliases_keep_and_replace(pool):
    async with pool.connection() as conn, conn.transaction():
        await rules.allow_room(
            conn,
            "!r:x",
            preset_id=None,
            trigger=None,
            agents_may_initiate=None,
            note="n",
            agent_aliases=["bot"],
        )
    assert (await rules.get_room_settings(pool, "!r:x")).agent_aliases == ("bot",)
    async with pool.connection() as conn, conn.transaction():
        await rules.allow_room(
            conn, "!r:x", preset_id=None, trigger=None, agents_may_initiate=None, note="n"
        )
    assert (await rules.get_room_settings(pool, "!r:x")).agent_aliases == ("bot",)
    async with pool.connection() as conn, conn.transaction():
        await rules.allow_room(
            conn,
            "!r:x",
            preset_id=None,
            trigger=None,
            agents_may_initiate=None,
            note="n",
            agent_aliases=["Agent"],
        )
    assert (await rules.get_room_settings(pool, "!r:x")).agent_aliases == ("Agent",)


async def test_send_files_flag_round_trip(pool):
    fresh = await rules.set_room_settings(pool, "!r:x", preset_id=None, trigger=None)
    assert fresh.agents_may_send_files is False
    on = await rules.set_room_settings(
        pool, "!r:x", preset_id=None, trigger="all", agents_may_send_files=True
    )
    assert on.agents_may_send_files is True
    assert await rules.get_room_settings(pool, "!r:x") == on
    kept = await rules.set_room_settings(pool, "!r:x", preset_id=None, trigger=None)
    assert kept.agents_may_send_files is True
    async with pool.connection() as conn, conn.transaction():
        await rules.allow_room(
            conn, "!r:x", preset_id=None, trigger=None, agents_may_initiate=True, note="n"
        )
    assert (await rules.get_room_settings(pool, "!r:x")).agents_may_send_files is True
    off = await rules.set_room_settings(
        pool, "!r:x", preset_id=None, trigger=None, agents_may_send_files=False
    )
    assert off.agents_may_send_files is False
    assert (await rules.get_room_settings(pool, "!r:x")).agents_may_send_files is False
