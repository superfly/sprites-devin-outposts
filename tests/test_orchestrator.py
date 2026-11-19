from sprites_devin_outposts.devin import NetworkPolicy, QueueEntry
from sprites_devin_outposts.orchestrator import (
    GC_GRACE_SECONDS,
    Action,
    collectable,
    plan,
)
from sprites_devin_outposts.sandbox import network_rules, sprite_name

US = "sprites-us"
NOW = 1_800_000_000.0


def entry(
    session_id,
    phase="pending",
    status="pending",
    *,
    acceptor=None,
    deadline=None,
    created=0.0,
    updated=0.0,
) -> QueueEntry:
    return QueueEntry.model_validate(
        {
            "metadata": {
                "session_id": session_id,
                "outpost_id": "outpost_env-1",
                "created_at": created,
                "updated_at": updated,
            },
            "spec": {"kind": "new", "platform": "linux"},
            "status": {
                "phase": phase,
                "acceptor_id": acceptor,
                "claim_deadline": deadline,
                "session_status": status,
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
        now=NOW,
        renew_margin=90,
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


def test_renews_only_inside_the_margin():
    entries = [
        ours("devin-soon", deadline=NOW + 89),
        ours("devin-later", deadline=NOW + 91),
    ]
    assert run_plan(entries) == [
        Action("serve", "devin-soon", renew=True),
        Action("serve", "devin-later", renew=False),
    ]


def sprite(name, created=NOW - 2 * GC_GRACE_SECONDS, updated=None):
    return {
        "name": name,
        "created_at_ms": int(created * 1000),
        "updated_at_ms": int((updated if updated is not None else created) * 1000),
    }


def test_collects_terminated_at_once_and_idle_unknown_after_ttl():
    p = "outpost-"
    entries = [
        entry("devin-done", status="terminated", updated=NOW),
        entry("devin-live", "claimed", "running", acceptor=US, updated=NOW - 10**7),
        entry("devin-asleep", status="suspended", updated=NOW - 100),
    ]
    sprites = [
        sprite("outpost-devin-done", updated=NOW),
        sprite("outpost-devin-live", updated=NOW - 10**7),
        sprite("outpost-devin-asleep", updated=NOW - 10**7),
        sprite("outpost-devin-gone-stale", created=NOW - 10**7, updated=NOW - 3601),
        sprite("outpost-devin-gone-fresh", created=NOW - 10**7, updated=NOW - 3599),
        sprite("outpost-devin-just-forked", created=NOW - 60),
        sprite("outpost-template", updated=NOW - 10**7),
        sprite("someone-else", updated=NOW - 10**7),
    ]
    doomed = collectable(
        sprites,
        entries,
        prefix=p,
        template="outpost-template",
        now=NOW,
        idle_ttl_seconds=3600,
    )
    # A running session's Sprite is never idle-collected however old, and a
    # suspended one counts its queue entry's last change as use.
    assert doomed == ["outpost-devin-done", "outpost-devin-gone-stale"]


def test_ttl_zero_keeps_everything_but_terminated():
    entries = [entry("devin-done", status="terminated")]
    sprites = [sprite("outpost-devin-done"), sprite("outpost-devin-gone", updated=0)]
    assert collectable(
        sprites, entries, prefix="outpost-", template="t", now=NOW, idle_ttl_seconds=0
    ) == ["outpost-devin-done"]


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
