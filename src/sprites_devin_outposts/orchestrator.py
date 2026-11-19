"""The reconcile loop: one Sprite per claimed Devin session.

Every pass re-lists the outpost's queue. Devin tracks claim ownership, and
Sprite metadata records the owning outpost and session across restarts.

- A pending session (not suspended or terminated) is claimed, up to
  ``MAX_CONCURRENT_SESSIONS``. Its Sprite is forked from the template, or
  reused when it already exists (a resume), and ``devin-remote`` starts in
  it as a service.
- A running session of ours has its claim renewed before the deadline and
  its Sprite held awake with a keep-awake lease. A worker that exited while
  the session is live is restarted with a fresh connect token, up to
  ``WORKER_START_LIMIT`` starts.
- A suspended session loses its service and its claim, but keeps its Sprite,
  which idles to sleep. A resume claims it again and finds its files.
- A terminated session's claim is released and its Sprite deleted.
- Sprites of sessions no longer in the queue are deleted once they have sat
  unused for ``IDLE_SPRITE_TTL_HOURS``.
"""

import asyncio
import logging
import time
from dataclasses import dataclass, field
from time import monotonic
from typing import Literal
from weakref import WeakValueDictionary

from . import sandbox
from .config import Settings
from .devin import DevinClient, QueueEntry
from .sprites import SpritesClient

logger = logging.getLogger(__name__)

KEEP_AWAKE_MS = 10 * 60 * 1000
GC_GRACE_SECONDS = 15 * 60
CLEAN_EXIT_CHECKS = 5
CLEAN_EXIT_INTERVAL_SECONDS = 1
SPRITE_CONFLICT_RECHECK_SECONDS = 60
STOPPED_SESSION_STATES = ("suspended", "terminated")
GROUP_PREFIX = "devin-outposts:"


class NotOwnedError(RuntimeError):
    """A Sprite has the session's name but belongs to something else."""


ActionKind = Literal["claim", "serve", "suspend", "terminate"]


@dataclass(frozen=True)
class Action:
    kind: ActionKind
    session_id: str


def plan(
    entries: list[QueueEntry],
    *,
    acceptor_id: str,
    max_concurrent: int,
    skip: set[str] | frozenset[str] = frozenset(),
) -> list[Action]:
    """The actions for one pass, from the queue alone."""
    actions: list[Action] = []
    active = 0
    for entry in entries:
        status = entry.status
        if status.phase != "claimed" or status.acceptor_id != acceptor_id:
            continue
        if status.session_status == "terminated":
            actions.append(Action("terminate", entry.session_id))
        elif status.session_status == "suspended":
            actions.append(Action("suspend", entry.session_id))
        else:
            active += 1
            actions.append(Action("serve", entry.session_id))

    # A released suspended or terminated session leaves a pending row behind
    # until the queue sweeps it; claiming one would loop forever.
    pending = sorted(
        (
            entry
            for entry in entries
            if entry.status.phase == "pending"
            and entry.status.session_status not in STOPPED_SESSION_STATES
            and entry.session_id not in skip
        ),
        key=lambda entry: (entry.metadata.created_at or 0, entry.session_id),
    )
    slots = max(0, max_concurrent - active)
    actions.extend(Action("claim", entry.session_id) for entry in pending[:slots])
    return actions


def expired(
    sprite: dict,
    entry: QueueEntry | None,
    *,
    now: float,
    idle_ttl_seconds: float,
) -> bool:
    """Apply retention to a Sprite whose session is stopped or absent."""
    if entry is not None and entry.status.session_status == "terminated":
        return True
    created_ms = sprite.get("created_at_ms")
    if not created_ms or now - created_ms / 1000 < GC_GRACE_SECONDS:
        return False
    last_used = max(
        created_ms / 1000,
        (sprite.get("updated_at_ms") or 0) / 1000,
        (entry.metadata.updated_at or 0) if entry is not None else 0,
    )
    return idle_ttl_seconds > 0 and now - last_used > idle_ttl_seconds


@dataclass
class Orchestrator:
    settings: Settings
    devin: DevinClient
    sprites: SpritesClient
    outpost_id: str
    template_checkpoint: str
    # Worker starts per session, and sessions given up on. Losing these on
    # restart only resets the limit.
    starts: dict[str, int] = field(default_factory=dict)
    given_up: set[str] = field(default_factory=set)
    sprite_conflict_retry_at: dict[str, float] = field(default_factory=dict, init=False)
    claim_locks: WeakValueDictionary[str, asyncio.Lock] = field(
        default_factory=WeakValueDictionary, init=False
    )

    def name(self, session_id: str) -> str:
        return sandbox.sprite_name(self.settings.sprite_prefix, session_id)

    @property
    def group_prefix(self) -> str:
        return f"{GROUP_PREFIX}{self.outpost_id}:"

    def sprite_session(self, sprite: dict) -> str | None:
        group_id = sprite.get("external_group_id") or ""
        if not group_id.startswith(self.group_prefix):
            return None
        session_id = group_id.removeprefix(self.group_prefix)
        name = sprite.get("name")
        if session_id and name != self.settings.template_name:
            try:
                if name == self.name(session_id):
                    return session_id
            except ValueError:
                pass
        return None

    def owns_claim(self, entry: QueueEntry) -> bool:
        return (
            entry.metadata.outpost_id == self.outpost_id
            and entry.status.phase == "claimed"
            and entry.status.acceptor_id == self.devin.acceptor_id
        )

    def renewal_due(self, entry: QueueEntry) -> bool:
        deadline = entry.status.claim_deadline
        return (
            self.owns_claim(entry)
            and entry.session_id not in self.given_up
            and entry.session_id not in self.sprite_conflict_retry_at
            and entry.status.session_status not in STOPPED_SESSION_STATES
            and (
                deadline is None
                or deadline - time.time() <= self.settings.claim_renew_margin_seconds
            )
        )

    async def renew_claims(self) -> None:
        """Run independently of the Sprite API and the reconcile loop."""
        entries, _ = await self.devin.list_all(self.outpost_id, owned_claims=True)
        await asyncio.gather(
            *(
                self._renew_claim(entry.session_id)
                for entry in entries
                if self.renewal_due(entry)
            )
        )

    async def _renew_claim(self, session_id: str) -> None:
        try:
            async with self.claim_locks.setdefault(session_id, asyncio.Lock()):
                # A local release may have completed since the queue listing.
                current = await self.devin.get(session_id)
                if (
                    current is not None
                    and self.renewal_due(current)
                    and await self.devin.claim(session_id) is None
                ):
                    logger.warning("lost the claim on %s", session_id)
        except Exception:
            logger.exception("could not renew the claim on %s", session_id)

    async def _release(self, session_id: str) -> None:
        async with self.claim_locks.setdefault(session_id, asyncio.Lock()):
            await self.devin.release(session_id)

    async def reconcile(self) -> None:
        entries, _ = await self.devin.list_all(self.outpost_id)
        by_id = {entry.session_id: entry for entry in entries}
        for session_id in self.sprite_conflict_retry_at.keys() - by_id.keys():
            del self.sprite_conflict_retry_at[session_id]
        now = monotonic()
        await asyncio.gather(
            *(
                self._recheck_sprite_conflict(entry)
                for session_id, retry_at in self.sprite_conflict_retry_at.items()
                if retry_at <= now
                and (entry := by_id[session_id]).status.phase == "pending"
                and entry.status.session_status not in STOPPED_SESSION_STATES
            )
        )
        actions = plan(
            entries,
            acceptor_id=self.devin.acceptor_id,
            max_concurrent=self.settings.max_concurrent_sessions,
            skip=self.given_up.union(self.sprite_conflict_retry_at),
        )
        results = await asyncio.gather(
            *(self._apply(action, by_id[action.session_id]) for action in actions),
            self.collect(by_id, busy={action.session_id for action in actions}),
            return_exceptions=True,
        )
        for action, result in zip(actions, results[:-1], strict=True):
            if isinstance(result, BaseException):
                logger.error(
                    "%s %s failed: %s",
                    action.kind,
                    action.session_id,
                    result,
                    exc_info=result,
                )
        if isinstance(results[-1], BaseException):
            raise results[-1]

    async def _apply(self, action: Action, entry: QueueEntry) -> None:
        match action.kind:
            case "claim":
                await self.claim(entry)
            case "serve":
                await self.serve(entry)
            case "suspend" | "terminate":
                current = await self.devin.get(entry.session_id)
                await self._finish(entry.session_id, current)

    async def claim(self, entry: QueueEntry) -> None:
        async with self.claim_locks.setdefault(entry.session_id, asyncio.Lock()):
            claimed = await self.devin.claim(entry.session_id)
        if claimed is None:
            logger.info("session %s is no longer available to claim", entry.session_id)
            return
        if (
            not self.owns_claim(claimed)
            or claimed.status.session_status in STOPPED_SESSION_STATES
        ):
            return
        logger.info("claimed %s (%s)", entry.session_id, claimed.spec.kind)
        await self.start_worker(claimed)

    async def _session_sprite(
        self, entry: QueueEntry, *, adopt_legacy: bool = True
    ) -> dict | None:
        """Read an owned Sprite, migrating legacy template forks for known sessions."""
        name = self.name(entry.session_id)
        sprite = await self.sprites.get(name)
        if sprite is None or self.sprite_session(sprite) == entry.session_id:
            return sprite
        origin = sprite.get("fork_origin") or {}
        if (
            entry.metadata.outpost_id == self.outpost_id
            and name != self.settings.template_name
            and not (sprite.get("external_group_id") or "").startswith(GROUP_PREFIX)
            and origin.get("source_compute_ref")
            == f"default/{self.settings.template_name}"
            and (origin.get("checkpoint_id") or "").startswith("outpost-template-")
        ):
            if adopt_legacy:
                await self.sprites.set_external_group_id(
                    name, self.group_prefix + entry.session_id
                )
            return sprite
        raise NotOwnedError(f"Sprite {name} is not owned by session {entry.session_id}")

    async def _release_conflicting_claim(
        self, session_id: str, conflict: NotOwnedError
    ) -> None:
        logger.warning("releasing %s: %s", session_id, conflict)
        self.sprite_conflict_retry_at[session_id] = (
            monotonic() + SPRITE_CONFLICT_RECHECK_SECONDS
        )
        await self._release(session_id)

    async def _recheck_sprite_conflict(self, entry: QueueEntry) -> None:
        try:
            await self._session_sprite(entry, adopt_legacy=False)
        except NotOwnedError:
            pass
        except Exception:
            logger.exception("could not recheck the Sprite for %s", entry.session_id)
        else:
            self.sprite_conflict_retry_at.pop(entry.session_id, None)
            return
        self.sprite_conflict_retry_at[entry.session_id] = (
            monotonic() + SPRITE_CONFLICT_RECHECK_SECONDS
        )

    async def start_worker(self, claimed: QueueEntry) -> None:
        """Provision the session's Sprite and start devin-remote in it. On
        failure, release the claim, and delete the Sprite if this call made
        it."""
        session_id = claimed.session_id
        name = self.name(session_id)
        starts = self.starts.get(session_id, 0) + 1
        self.starts[session_id] = starts
        created = False
        try:
            sprite = await self._session_sprite(claimed)
            if starts > self.settings.worker_start_limit:
                logger.error(
                    "giving up on %s after %d worker starts", session_id, starts - 1
                )
                self.given_up.add(session_id)
                if sprite is not None:
                    await self._stop_worker(name)
                await self._release(session_id)
                return
            if sprite is None:
                if claimed.spec.kind == "resume":
                    logger.error("cannot resume %s: its Sprite is missing", session_id)
                    # Keep message retries independent of session claims.
                    self.given_up.add(session_id)
                    await self.devin.operator_message(
                        session_id,
                        "This session cannot resume because its Sprite and saved files "
                        "are missing. Start a new session to continue.",
                    )
                    await self._release(session_id)
                    return
                await self.sprites.fork(
                    self.settings.template_name, self.template_checkpoint, name
                )
                created = True
                await self.sprites.set_external_group_id(
                    name, self.group_prefix + session_id
                )
            await self._provision(name, claimed)
            logger.info("serving %s in Sprite %s", session_id, name)
        except NotOwnedError as conflict:
            self.starts[session_id] = starts - 1
            await self._release_conflicting_claim(session_id, conflict)
        except Exception:
            try:
                if created:
                    await self.sprites.delete(name)
            finally:
                await self._release(session_id)
            raise

    async def _provision(self, name: str, claimed: QueueEntry) -> None:
        status = claimed.status
        if not status.connect_token:
            raise RuntimeError(
                f"claim of {claimed.session_id} carried no connect token"
            )
        gateway = status.gateway_url or sandbox.DEFAULT_GATEWAY_URL
        rules = sandbox.network_rules(
            claimed.spec.network_policy,
            gateway_url=gateway,
            static_base_url=self.settings.devin_static_base_url,
        )
        # Adding the first rules restarts the Sprite, so the policy goes on
        # before anything starts in it.
        if rules is None:
            await self.sprites.delete_network_policy(name)
        else:
            await self.sprites.set_network_policy(name, rules)

        await self.sprites.run(
            name,
            sandbox.WRITE_INPUTS,
            env={
                "STATE_DIR": f"{sandbox.DATA_DIR}/sessions/{claimed.session_id}",
                "LAUNCH_PATH": sandbox.LAUNCH_PATH,
                "LAUNCH_SCRIPT": sandbox.LAUNCH_SCRIPT,
                "GATEWAY_URL": gateway,
                "CONNECT_TOKEN": status.connect_token,
            },
        )
        await self.sprites.keep_awake(name, KEEP_AWAKE_MS)
        # Delete first so the service restarts even when its definition is
        # unchanged, and reads the new token.
        await self.sprites.delete_service(name, sandbox.SERVICE)
        await self.sprites.put_service(
            name,
            sandbox.SERVICE,
            sandbox.service_definition(
                claimed.session_id,
                claimed.spec.remote_binary_sha,
                self.settings.devin_static_base_url,
            ),
        )

    async def serve(self, entry: QueueEntry) -> None:
        """Keep a running session of ours served."""
        session_id = entry.session_id
        if session_id in self.given_up or session_id in self.sprite_conflict_retry_at:
            await self._release(session_id)
            return
        name = self.name(session_id)
        service = None
        try:
            sprite = await self._session_sprite(entry)
        except NotOwnedError as conflict:
            await self._release_conflicting_claim(session_id, conflict)
            return
        if sprite is not None:
            service = await self.sprites.get_service(name, sandbox.SERVICE)
        runtime = (service or {}).get("runtime") or {}
        if runtime.get("running"):
            await self.sprites.keep_awake(name, KEEP_AWAKE_MS)
            return
        if runtime.get("error") == "vm_not_running" and runtime.get("status") is None:
            # Asleep despite the lease (an orchestrator outage): wake it and
            # let its service come back.
            logger.info("waking Sprite %s", name)
            await self.sprites.keep_awake(name, KEEP_AWAKE_MS)
            return
        if runtime.get("last_exit_status") == 0:
            for attempt in range(CLEAN_EXIT_CHECKS):
                if attempt:
                    await asyncio.sleep(CLEAN_EXIT_INTERVAL_SECONDS)
                current = await self.devin.get(session_id)
                if (
                    current is None
                    or current.status.session_status in STOPPED_SESSION_STATES
                ):
                    await self._finish(session_id, current)
                    return
                if not self.owns_claim(current):
                    return
        # No Sprite, no service, or a worker that exited while the session
        # is live: start it again with a fresh connect token.
        if service is not None:
            logger.info(
                "worker for %s is %s (exit %s); restarting",
                session_id,
                runtime.get("status"),
                runtime.get("last_exit_status"),
            )
        await self.claim(entry)

    async def _finish(self, session_id: str, current: QueueEntry | None) -> None:
        """Stop a worker for a confirmed suspend, termination, or disappearance."""
        name = self.name(session_id)
        if current is None:
            sprite = await self.sprites.get(name)
            if sprite is not None and self.sprite_session(sprite) == session_id:
                await self._stop_worker(name)
            self.starts.pop(session_id, None)
            self.given_up.discard(session_id)
            self.sprite_conflict_retry_at.pop(session_id, None)
            return
        if not self.inactive(current) and not (
            self.owns_claim(current)
            and current.status.session_status in STOPPED_SESSION_STATES
        ):
            return
        try:
            sprite = await self._session_sprite(current)
        except NotOwnedError:
            sprite = None
        if current.status.session_status == "terminated":
            if sprite is not None:
                await self.sprites.delete(name)
            self.given_up.discard(session_id)
            self.sprite_conflict_retry_at.pop(session_id, None)
        elif sprite is not None:
            await self._stop_worker(name)
        if self.owns_claim(current):
            await self._release(session_id)
        self.starts.pop(session_id, None)

    async def _stop_worker(self, name: str) -> None:
        """Remove the service, so a later wake does not start it with a
        stale token, and let the Sprite idle."""
        try:
            await self.sprites.delete_service(name, sandbox.SERVICE)
        finally:
            await self.sprites.release_keep_awake(name)

    def inactive(self, entry: QueueEntry | None) -> bool:
        return entry is None or (
            entry.metadata.outpost_id == self.outpost_id
            and entry.status.phase == "pending"
            and entry.status.session_status in STOPPED_SESSION_STATES
        )

    async def collect(self, entries: dict[str, QueueEntry], *, busy: set[str]) -> None:
        sprites = await self.sprites.list_sprites(self.settings.sprite_prefix)
        ttl = self.settings.idle_sprite_ttl_hours * 3600
        for sprite in sprites:
            session_id = self.sprite_session(sprite)
            if session_id is None or session_id in busy:
                continue
            entry = entries.get(session_id)
            if not self.inactive(entry):
                continue
            if sandbox.SERVICE not in (sprite.get("services") or {}) and not expired(
                sprite, entry, now=time.time(), idle_ttl_seconds=ttl
            ):
                continue
            try:
                await self._collect_sprite(session_id, ttl)
            except Exception:
                logger.exception("could not clean up Sprite for %s", session_id)

    async def _collect_sprite(self, session_id: str, ttl: float) -> None:
        name = self.name(session_id)
        sprite = await self.sprites.get(name)
        if sprite is None or self.sprite_session(sprite) != session_id:
            return
        # A fresh read protects sessions queued since the list, including a
        # resume that is pending and has not claimed a worker yet.
        current = await self.devin.get(session_id)
        if not self.inactive(current):
            return
        if sandbox.SERVICE in (sprite.get("services") or {}):
            await self._stop_worker(name)
            # Removing the service updates the Sprite's last-use timestamp.
            sprite = await self.sprites.get(name)
            if sprite is None or self.sprite_session(sprite) != session_id:
                return
            current = await self.devin.get(session_id)
        if self.inactive(current) and expired(
            sprite, current, now=time.time(), idle_ttl_seconds=ttl
        ):
            logger.info("deleting unused Sprite %s", name)
            await self.sprites.delete(name)


async def ensure_template(
    settings: Settings, sprites: SpritesClient, checkpoint_id: str
) -> None:
    """Make sure the template Sprite has its checkpoint."""
    name = settings.template_name
    if await sprites.get(name) is None:
        logger.info("creating template Sprite %s", name)
        await sprites.create(name)
    elif checkpoint_id in await sprites.checkpoints(name):
        return

    logger.info("preparing template %s for checkpoint %s", name, checkpoint_id)
    env = {
        "OUTPOST_WORKDIR": sandbox.WORKDIR,
        "DEVIN_DATA_DIR": sandbox.DATA_DIR,
        "OUTPOST_STATIC_BASE_URL": settings.devin_static_base_url.rstrip("/"),
    }
    await sprites.run(name, sandbox.TEMPLATE_PREPARE, env=env, timeout_ms=600_000)
    if settings.template_setup.strip():
        await sprites.run(
            name,
            "set -euo pipefail\n" + settings.template_setup,
            cwd=sandbox.WORKDIR,
            timeout_ms=600_000,
        )
    await sprites.checkpoint(name, checkpoint_id, "Devin Outposts session template")
