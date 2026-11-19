import asyncio
from unittest.mock import AsyncMock

import pytest

from sprites_devin_outposts.__main__ import renew_claims
from sprites_devin_outposts.config import Settings
from sprites_devin_outposts.devin import DevinClient, NetworkPolicy, QueueEntry
from sprites_devin_outposts.orchestrator import (
    GC_GRACE_SECONDS,
    Action,
    Orchestrator,
    expired,
    plan,
)
from sprites_devin_outposts.sandbox import SERVICE, network_rules, sprite_name
from sprites_devin_outposts.sprites import SpritesClient

US = "sprites-us"
NOW = 1_800_000_000.0
OUTPOST = "outpost_env-1"
SESSION = "devin-test"


def entry(
    session_id,
    phase="pending",
    status="pending",
    *,
    acceptor=None,
    deadline=None,
    created=0.0,
    updated=0.0,
    kind="new",
    outpost=OUTPOST,
) -> QueueEntry:
    return QueueEntry.model_validate(
        {
            "metadata": {
                "session_id": session_id,
                "outpost_id": outpost,
                "created_at": created,
                "updated_at": updated,
            },
            "spec": {"kind": kind, "platform": "linux"},
            "status": {
                "phase": phase,
                "acceptor_id": acceptor,
                "claim_deadline": deadline,
                "session_status": status,
                "connect_token": "fixture-token",
            },
        }
    )


def ours(session_id, status="running", deadline=NOW + 300) -> QueueEntry:
    return entry(session_id, "claimed", status, acceptor=US, deadline=deadline)


def run_plan(entries, max_concurrent=10, skip=frozenset()):
    return plan(
        entries,
        acceptor_id=US,
        max_concurrent=max_concurrent,
        skip=skip,
    )


def test_claims_oldest_pending_up_to_free_slots():
    entries = [
        ours("devin-a"),
        entry("devin-new", created=30),
        entry("devin-old", created=10),
        entry("devin-mid", created=20),
    ]
    assert run_plan(entries, max_concurrent=3) == [
        Action("serve", "devin-a"),
        Action("claim", "devin-old"),
        Action("claim", "devin-mid"),
    ]


def test_suspended_and_terminated_sessions_do_not_hold_slots():
    entries = [
        ours("devin-s", "suspended"),
        ours("devin-t", "terminated"),
        entry("devin-p"),
    ]
    assert run_plan(entries, max_concurrent=1) == [
        Action("suspend", "devin-s"),
        Action("terminate", "devin-t"),
        Action("claim", "devin-p"),
    ]


def test_never_claims_released_suspended_or_terminated_rows():
    entries = [
        entry("devin-s", status="suspended"),
        entry("devin-t", status="terminated"),
        entry("devin-r", status="running"),  # queued before any worker claimed it
    ]
    assert run_plan(entries) == [Action("claim", "devin-r")]


def test_leaves_other_acceptors_claims_and_skipped_sessions_alone():
    entries = [
        entry("devin-x", "claimed", "running", acceptor="someone-else", deadline=NOW),
        entry("devin-gave-up"),
    ]
    assert run_plan(entries, skip={"devin-gave-up"}) == []


def sprite(name, created=NOW - 2 * GC_GRACE_SECONDS, updated=None):
    return {
        "name": name,
        "created_at_ms": int(created * 1000),
        "updated_at_ms": int((updated if updated is not None else created) * 1000),
    }


def test_retention_uses_latest_activity_and_protects_new_sprites():
    stale = sprite("outpost-devin-stale", created=NOW - 10**7, updated=NOW - 3601)
    recently_suspended = entry("devin-stale", status="suspended", updated=NOW - 100)
    fresh = sprite("outpost-devin-fresh", created=NOW - 60)
    assert expired(stale, None, now=NOW, idle_ttl_seconds=3600)
    assert not expired(stale, recently_suspended, now=NOW, idle_ttl_seconds=3600)
    assert not expired(fresh, None, now=NOW, idle_ttl_seconds=1)


def test_ttl_zero_keeps_everything_but_terminated():
    sprite_data = sprite("outpost-devin-done")
    terminated = entry("devin-done", status="terminated")
    assert expired(sprite_data, terminated, now=NOW, idle_ttl_seconds=0)
    assert not expired(sprite_data, None, now=NOW, idle_ttl_seconds=0)


@pytest.fixture
def clients(monkeypatch):
    monkeypatch.setattr("sprites_devin_outposts.orchestrator.time.time", lambda: NOW)
    devin = AsyncMock(spec=DevinClient, acceptor_id=US)
    devin.list_all.return_value = ([], None)
    devin.get.return_value = None
    sprites = AsyncMock(spec=SpritesClient)
    sprites.list_sprites.return_value = []
    sprites.get.return_value = None
    settings = Settings(
        outpost=OUTPOST,
        devin_outposts_token="fixture",
        sprite_token="fixture",
        acceptor_id=US,
        idle_sprite_ttl_hours=1,
    )
    orchestrator = Orchestrator(settings, devin, sprites, OUTPOST, "checkpoint")
    return orchestrator, devin, sprites


def managed_sprite(orchestrator, session_id=SESSION, *, has_worker=False):
    return {
        **sprite(orchestrator.name(session_id), created=NOW - 7200),
        "external_group_id": orchestrator.group_prefix + session_id,
        "services": {SERVICE: {}} if has_worker else {},
    }


def test_collection_checks_ownership_and_rechecks_session_before_deleting(clients):
    orchestrator, devin, sprites = clients
    resumed = managed_sprite(orchestrator, "devin-resumed")
    expired_sprite = managed_sprite(orchestrator, "devin-expired")
    foreign = {
        **managed_sprite(orchestrator, "devin-foreign"),
        "external_group_id": "devin-outposts:outpost_env-2:devin-foreign",
    }
    unmarked = sprite(orchestrator.name("devin-unmarked"), created=NOW - 7200)
    sprites.list_sprites.return_value = [foreign, unmarked, resumed, expired_sprite]
    sprites.get.side_effect = [resumed, expired_sprite]
    devin.get.side_effect = [entry("devin-resumed", kind="resume"), None]

    asyncio.run(orchestrator.reconcile())

    assert [call.args for call in devin.get.await_args_list] == [
        ("devin-resumed",),
        ("devin-expired",),
    ]
    sprites.delete.assert_awaited_once_with(expired_sprite["name"])


def test_collection_rechecks_after_stopping_a_worker(clients):
    orchestrator, devin, sprites = clients
    owned = managed_sprite(orchestrator, has_worker=True)
    sprites.list_sprites.return_value = [owned]
    sprites.get.return_value = owned
    devin.get.side_effect = [None, entry(SESSION, kind="resume")]

    asyncio.run(orchestrator.reconcile())

    sprites.delete_service.assert_awaited_once_with(owned["name"], SERVICE)
    sprites.delete.assert_not_awaited()


def test_disappeared_session_stops_worker_even_with_retention_disabled(clients):
    orchestrator, devin, sprites = clients
    orchestrator.settings.idle_sprite_ttl_hours = 0
    owned = managed_sprite(orchestrator, has_worker=True)
    sprites.list_sprites.return_value = [owned]
    sprites.get.return_value = owned

    asyncio.run(orchestrator.reconcile())

    sprites.delete_service.assert_awaited_once_with(owned["name"], SERVICE)
    sprites.release_keep_awake.assert_awaited_once_with(owned["name"])
    sprites.delete.assert_not_awaited()
    devin.release.assert_not_awaited()


@pytest.mark.parametrize("stopped", ["suspended", "terminated", None])
def test_clean_exit_waits_for_the_queue_to_catch_up(clients, monkeypatch, stopped):
    orchestrator, devin, sprites = clients
    monkeypatch.setattr(
        "sprites_devin_outposts.orchestrator.CLEAN_EXIT_INTERVAL_SECONDS", 0
    )
    running = ours(SESSION)
    devin.list_all.return_value = ([running], None)
    devin.get.side_effect = [running, ours(SESSION, stopped) if stopped else None]
    owned = managed_sprite(orchestrator, has_worker=True)
    sprites.get.return_value = owned
    sprites.get_service.return_value = {
        "runtime": {"running": False, "last_exit_status": 0}
    }

    asyncio.run(orchestrator.reconcile())

    assert devin.get.await_count == 2
    devin.claim.assert_not_awaited()
    sprites.put_service.assert_not_awaited()
    if stopped == "terminated":
        sprites.delete.assert_awaited_once_with(owned["name"])
    else:
        sprites.delete_service.assert_awaited_once_with(owned["name"], SERVICE)
        sprites.delete.assert_not_awaited()
    if stopped is None:
        devin.release.assert_not_awaited()
    else:
        devin.release.assert_awaited_once_with(SESSION)


def test_worker_failure_still_restarts_a_live_session(clients):
    orchestrator, devin, sprites = clients
    running = ours(SESSION)
    devin.list_all.return_value = ([running], None)
    devin.claim.return_value = running
    sprites.get.return_value = managed_sprite(orchestrator, has_worker=True)
    sprites.get_service.return_value = {
        "runtime": {"running": False, "last_exit_status": 1}
    }

    asyncio.run(orchestrator.reconcile())

    devin.claim.assert_awaited_once_with(SESSION)
    sprites.put_service.assert_awaited_once()


@pytest.mark.parametrize("message_fails", [False, True])
def test_missing_resume_reports_to_devin_and_releases_without_forking(
    clients, message_fails
):
    orchestrator, devin, sprites = clients
    if message_fails:
        devin.operator_message.side_effect = RuntimeError("429 Too Many Requests")
    pending = entry(SESSION, kind="resume")
    devin.list_all.return_value = ([pending], None)
    devin.claim.return_value = entry(
        SESSION, phase="claimed", acceptor=US, kind="resume"
    )

    async def reconcile_twice():
        await orchestrator.reconcile()
        await orchestrator.reconcile()

    asyncio.run(reconcile_twice())

    devin.claim.assert_awaited_once_with(SESSION)
    devin.operator_message.assert_awaited_once()
    assert devin.operator_message.await_args.args[0] == SESSION
    assert "Start a new session" in devin.operator_message.await_args.args[1]
    devin.release.assert_awaited_once_with(SESSION)
    sprites.fork.assert_not_awaited()
    sprites.delete.assert_not_awaited()
    sprites.put_service.assert_not_awaited()


def test_resume_adopts_and_reuses_a_legacy_template_fork(clients):
    orchestrator, devin, sprites = clients
    devin.list_all.return_value = ([entry(SESSION, kind="resume")], None)
    devin.claim.return_value = entry(
        SESSION, phase="claimed", acceptor=US, kind="resume"
    )
    name = orchestrator.name(SESSION)
    sprites.get.return_value = {
        **sprite(name),
        "fork_origin": {
            "source_compute_ref": f"default/{orchestrator.settings.template_name}",
            "checkpoint_id": "outpost-template-1234",
        },
    }

    asyncio.run(orchestrator.reconcile())

    sprites.set_external_group_id.assert_awaited_once_with(
        name, orchestrator.group_prefix + SESSION
    )
    sprites.fork.assert_not_awaited()
    sprites.put_service.assert_awaited_once()


def test_provisioning_leaves_an_unrelated_sprite_with_the_same_name_alone(clients):
    orchestrator, devin, sprites = clients
    devin.list_all.return_value = ([entry(SESSION)], None)
    devin.claim.return_value = ours(SESSION)
    sprites.get.return_value = sprite(orchestrator.name(SESSION))

    async def reconcile_twice():
        await orchestrator.reconcile()
        await orchestrator.reconcile()

    asyncio.run(reconcile_twice())

    # Given up after the first claim, rather than reclaimed every pass.
    devin.claim.assert_awaited_once_with(SESSION)
    devin.release.assert_awaited_once_with(SESSION)
    sprites.set_external_group_id.assert_not_awaited()
    sprites.delete_service.assert_not_awaited()
    sprites.put_service.assert_not_awaited()
    sprites.delete.assert_not_awaited()


def test_serving_next_to_an_unrelated_sprite_releases_the_claim(clients):
    orchestrator, devin, sprites = clients
    devin.list_all.return_value = ([ours(SESSION)], None)
    sprites.get.return_value = sprite(orchestrator.name(SESSION))

    asyncio.run(orchestrator.reconcile())

    devin.release.assert_awaited_once_with(SESSION)
    assert not orchestrator.renewal_due(ours(SESSION, deadline=NOW))
    devin.claim.assert_not_awaited()
    sprites.get_service.assert_not_awaited()
    sprites.delete.assert_not_awaited()


def test_claims_renew_while_sprite_operations_are_blocked(clients):
    orchestrator, devin, sprites = clients
    near = ours(SESSION, deadline=NOW + 25)
    far = ours("devin-far", deadline=NOW + 200)
    pending = entry("devin-new")
    devin.list_all.side_effect = lambda _outpost, owned_claims=False: (
        [near, far] if owned_claims else [near, far, pending],
        None,
    )
    devin.get.return_value = near

    async def check():
        keep_awake_started = asyncio.Event()
        fork_started = asyncio.Event()
        release_sprite_calls = asyncio.Event()
        renewed = asyncio.Event()

        async def claim(session_id):
            if session_id == near.session_id:
                renewed.set()
                return near
            assert session_id == pending.session_id
            return ours(session_id)

        async def keep_awake(*_args):
            keep_awake_started.set()
            await release_sprite_calls.wait()

        async def fork(*_args):
            fork_started.set()
            await release_sprite_calls.wait()

        devin.claim.side_effect = claim
        sprites.get.side_effect = lambda name: next(
            (
                managed_sprite(orchestrator, s.session_id)
                for s in (near, far)
                if orchestrator.name(s.session_id) == name
            ),
            None,
        )
        sprites.get_service.return_value = {"runtime": {"running": True}}
        sprites.keep_awake.side_effect = keep_awake
        sprites.fork.side_effect = fork

        reconcile = asyncio.create_task(orchestrator.reconcile())
        async with asyncio.timeout(2):
            await keep_awake_started.wait()
            await fork_started.wait()
            renewer = asyncio.create_task(renew_claims(orchestrator))
            try:
                await renewed.wait()
                assert not reconcile.done()
                devin.get.assert_awaited_once_with(near.session_id)
            finally:
                renewer.cancel()
                await asyncio.gather(renewer, return_exceptions=True)
                release_sprite_calls.set()
                await reconcile

        sprites.set_external_group_id.assert_awaited_once_with(
            orchestrator.name(pending.session_id),
            orchestrator.group_prefix + pending.session_id,
        )

    asyncio.run(check())


def test_renewal_does_not_reclaim_an_entry_released_since_the_list(clients):
    orchestrator, devin, _sprites = clients
    devin.list_all.return_value = ([ours(SESSION, deadline=NOW + 25)], None)
    devin.get.return_value = entry(SESSION)

    asyncio.run(orchestrator.renew_claims())

    devin.get.assert_awaited_once_with(SESSION)
    devin.claim.assert_not_awaited()


def rules(allow, enabled=True):
    return network_rules(
        NetworkPolicy(enabled=enabled, allow=allow),
        gateway_url="wss://outpost-gateway.devin.ai",
        static_base_url="https://static.devin.ai/devin-rs/remote",
    )


def test_unrestricted_policy_sets_no_rules():
    assert rules([{"hostname": "example.com"}], enabled=False) is None


def test_restricted_policy_always_allows_worker_infrastructure():
    assert rules([]) == [
        {"domain": "outpost-gateway.devin.ai", "action": "allow"},
        {"domain": "static.devin.ai", "action": "allow"},
        {"domain": "api.devin.ai", "action": "allow"},
    ]


def test_destinations_map_or_fail_closed():
    got = rules(
        [
            {"hostname": "GitHub.com."},
            {"hostname": "*.npmjs.org"},
            {"hostname": "api.*.example.com"},  # mid-label glob: not expressible
            {"hostname": "10.0.0.1"},  # an address is not a domain
            {"ipv4": "192.0.2.7"},
            {"ipv4": "198.51.100.0/24"},
            {"ipv6": "2001:db8::/32"},
            {"something": "new"},
        ]
    )
    assert got is not None
    assert got[3:] == [
        {"domain": "github.com", "action": "allow"},
        {"domain": "*.npmjs.org", "action": "allow"},
        {"address": "192.0.2.7", "protocol": "tcp", "port": 443},
        {"address": "192.0.2.7", "protocol": "tcp", "port": 80},
        {"address": "198.51.100.0/24", "protocol": "tcp", "port": 443},
        {"address": "198.51.100.0/24", "protocol": "tcp", "port": 80},
    ]


def test_sprite_names_are_valid_and_unique():
    assert sprite_name("outpost-", "devin-0A1b_2c") == "outpost-devin-0a1b-2c"
    long_a = "devin-" + "a" * 80 + "1"
    long_b = "devin-" + "a" * 80 + "2"
    a, b = sprite_name("outpost-", long_a), sprite_name("outpost-", long_b)
    assert a != b
    for name in (a, b, sprite_name("outpost-", "x--y__z")):
        assert len(name) <= 64 and "--" not in name and name == name.lower()
