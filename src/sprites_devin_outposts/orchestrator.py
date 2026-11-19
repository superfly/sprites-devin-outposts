"""The reconcile loop: one Sprite per claimed Devin session.

Every pass re-lists the outpost's queue and converges, so a missed watch
event or an orchestrator restart only costs latency. Which sessions are ours
comes from the queue filtered by our acceptor id, and each session's Sprite
has a name derived from its id, so the orchestrator keeps no state it cannot
rebuild.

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
from typing import Literal

from . import sandbox
from .config import Settings
from .devin import DevinClient, QueueEntry
from .sprites import SpritesClient, SpritesError

logger = logging.getLogger(__name__)

KEEP_AWAKE_MS = 10 * 60 * 1000
# Sprites younger than this are never collected, so a list that raced a
# fork cannot delete the new Sprite.
GC_GRACE_SECONDS = 15 * 60

ActionKind = Literal["claim", "serve", "suspend", "terminate"]


@dataclass(frozen=True)
class Action:
    kind: ActionKind
    session_id: str
    # For serve: our claim's deadline is close, renew it.
    renew: bool = False


def plan(
    entries: list[QueueEntry],
    *,
    acceptor_id: str,
    max_concurrent: int,
    now: float,
    renew_margin: float,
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
            renew = (
                status.claim_deadline is None
                or status.claim_deadline - now < renew_margin
            )
            actions.append(Action("serve", entry.session_id, renew=renew))

    # A released suspended or terminated session leaves a pending row behind
    # until the queue sweeps it; claiming one would loop forever.
    pending = sorted(
        (
            entry
            for entry in entries
            if entry.status.phase == "pending"
            and entry.status.session_status not in ("suspended", "terminated")
            and entry.session_id not in skip
        ),
        key=lambda entry: (entry.metadata.created_at or 0, entry.session_id),
    )
    slots = max(0, max_concurrent - active)
    actions.extend(Action("claim", entry.session_id) for entry in pending[:slots])
    return actions


def collectable(
    sprites: list[dict],
    entries: list[QueueEntry],
    *,
    prefix: str,
    template: str,
    now: float,
    idle_ttl_seconds: float,
) -> list[str]:
    """Session Sprites to delete: those of terminated sessions at once, and
    those of sessions out of the queue or suspended once idle past the TTL.
    A TTL of 0 keeps them."""
    by_name = {
        sandbox.sprite_name(prefix, entry.session_id): entry for entry in entries
    }
    doomed = []
    for sprite in sprites:
        name = sprite.get("name", "")
        if not name.startswith(prefix) or name == template:
            continue
        created = (sprite.get("created_at_ms") or 0) / 1000
        if now - created < GC_GRACE_SECONDS:
            continue
        entry = by_name.get(name)
        if entry is not None and entry.status.session_status == "terminated":
            doomed.append(name)
            continue
        if idle_ttl_seconds <= 0:
            continue
        if entry is not None and entry.status.session_status != "suspended":
            continue
        last_used = max(
            created,
            (sprite.get("updated_at_ms") or 0) / 1000,
            (entry.metadata.updated_at or 0) if entry is not None else 0,
        )
        if now - last_used > idle_ttl_seconds:
            doomed.append(name)
    return doomed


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

    def name(self, session_id: str) -> str:
        return sandbox.sprite_name(self.settings.sprite_prefix, session_id)

    async def reconcile(self) -> None:
        entries, _ = await self.devin.list_all(self.outpost_id)
        by_id = {entry.session_id: entry for entry in entries}
        actions = plan(
            entries,
            acceptor_id=self.devin.acceptor_id,
            max_concurrent=self.settings.max_concurrent_sessions,
            now=time.time(),
            renew_margin=self.settings.claim_renew_margin_seconds,
            skip=self.given_up,
        )
        results = await asyncio.gather(
            *(self._apply(action, by_id[action.session_id]) for action in actions),
            return_exceptions=True,
        )
        for action, result in zip(actions, results, strict=True):
            if isinstance(result, BaseException):
                logger.error(
                    "%s %s failed: %s",
                    action.kind,
                    action.session_id,
                    result,
                    exc_info=result,
                )
        await self.collect(entries)

    async def _apply(self, action: Action, entry: QueueEntry) -> None:
        match action.kind:
            case "claim":
                await self.claim(entry)
            case "serve":
                await self.serve(entry, renew=action.renew)
            case "suspend":
                await self.suspend(entry.session_id)
            case "terminate":
                await self.terminate(entry.session_id)

    async def claim(self, entry: QueueEntry) -> None:
        claimed = await self.devin.claim(entry.session_id)
        if claimed is None:
            logger.info("session %s was claimed by another worker", entry.session_id)
            return
        logger.info("claimed %s (%s)", entry.session_id, claimed.spec.kind)
        await self.start_worker(claimed)

    async def start_worker(self, claimed: QueueEntry) -> None:
        """Provision the session's Sprite and start devin-remote in it. On
        failure, release the claim, and delete the Sprite if this call made
        it."""
        session_id = claimed.session_id
        name = self.name(session_id)
        starts = self.starts.get(session_id, 0) + 1
        self.starts[session_id] = starts
        if starts > self.settings.worker_start_limit:
            logger.error(
                "giving up on %s after %d worker starts", session_id, starts - 1
            )
            self.given_up.add(session_id)
            await self._stop_worker(name)
            await self.devin.release(session_id)
            return
        created = False
        try:
            if await self.sprites.get(name) is None:
                if claimed.spec.kind == "resume":
                    logger.warning(
                        "resuming %s without its Sprite: its files are gone", session_id
                    )
                await self.sprites.fork(
                    self.settings.template_name, self.template_checkpoint, name
                )
                created = True
            await self._provision(name, claimed)
            logger.info("serving %s in Sprite %s", session_id, name)
        except Exception:
            await self.devin.release(session_id)
            if created:
                await self.sprites.delete(name)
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

    async def serve(self, entry: QueueEntry, *, renew: bool) -> None:
        """Keep a running session of ours served."""
        session_id = entry.session_id
        name = self.name(session_id)
        service = None
        if await self.sprites.get(name) is not None:
            service = await self.sprites.get_service(name, sandbox.SERVICE)
        runtime = (service or {}).get("runtime") or {}
        if runtime.get("running"):
            await self.sprites.keep_awake(name, KEEP_AWAKE_MS)
            if renew and await self.devin.claim(session_id) is None:
                logger.warning("lost the claim on %s", session_id)
            return
        if runtime.get("error") == "vm_not_running" and runtime.get("status") is None:
            # Asleep despite the lease (an orchestrator outage): wake it and
            # let its service come back.
            logger.info("waking Sprite %s", name)
            await self.sprites.keep_awake(name, KEEP_AWAKE_MS)
            if renew:
                await self.devin.claim(session_id)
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
        claimed = await self.devin.claim(session_id)
        if claimed is None:
            logger.warning("lost the claim on %s", session_id)
            return
        await self.start_worker(claimed)

    async def suspend(self, session_id: str) -> None:
        """Release the claim but keep the Sprite and its files."""
        name = self.name(session_id)
        await self._stop_worker(name)
        await self.devin.release(session_id)
        self.starts.pop(session_id, None)
        logger.info("session %s suspended; Sprite %s kept", session_id, name)

    async def terminate(self, session_id: str) -> None:
        await self.devin.release(session_id)
        await self.sprites.delete(self.name(session_id))
        self.starts.pop(session_id, None)
        self.given_up.discard(session_id)
        logger.info("session %s terminated; Sprite deleted", session_id)

    async def _stop_worker(self, name: str) -> None:
        """Remove the service, so a later wake does not start it with a
        stale token, and let the Sprite idle."""
        if await self.sprites.get(name) is None:
            return
        await self.sprites.delete_service(name, sandbox.SERVICE)
        await self.sprites.release_keep_awake(name)

    async def collect(self, entries: list[QueueEntry]) -> None:
        sprites = await self.sprites.list_sprites(self.settings.sprite_prefix)
        for name in collectable(
            sprites,
            entries,
            prefix=self.settings.sprite_prefix,
            template=self.settings.template_name,
            now=time.time(),
            idle_ttl_seconds=self.settings.idle_sprite_ttl_hours * 3600,
        ):
            logger.info("deleting unused Sprite %s", name)
            try:
                await self.sprites.delete(name)
            except SpritesError as e:
                logger.warning("could not delete %s: %s", name, e)


async def ensure_template(settings: Settings, sprites: SpritesClient) -> str:
    """Make sure the template Sprite has its checkpoint; return its id."""
    name = settings.template_name
    checkpoint_id = sandbox.template_checkpoint_id(settings.template_setup)
    if await sprites.get(name) is None:
        logger.info("creating template Sprite %s", name)
        await sprites.create(name)
    elif checkpoint_id in await sprites.checkpoints(name):
        return checkpoint_id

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
    return checkpoint_id
