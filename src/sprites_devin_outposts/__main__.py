"""Entry point: resolve the outpost, prepare the template, then reconcile
on every queue change and at least every ``RECONCILE_INTERVAL_SECONDS``."""

import asyncio
import contextlib
import logging

from . import sandbox
from .config import get_settings
from .devin import DevinClient
from .orchestrator import Orchestrator, ensure_template
from .sprites import SpritesClient

logger = logging.getLogger("sprites_devin_outposts")


async def watch(devin: DevinClient, outpost_id: str, wake: asyncio.Event) -> None:
    """Wake the reconcile loop on every queue change. Streams end every few
    minutes; reconnect from the last cursor."""
    cursor: str | None = None
    while True:
        try:
            if cursor is None:
                _, cursor = await devin.list_all(outpost_id)
            async for event in devin.watch(outpost_id, cursor):
                cursor = event.cursor or cursor
                if event.object.metadata.outpost_id in ("", outpost_id):
                    wake.set()
        except Exception as e:
            logger.warning("queue watch failed: %s", e)
            await asyncio.sleep(5)


async def renew_claims(orchestrator: Orchestrator) -> None:
    settings = orchestrator.settings
    interval = min(
        settings.reconcile_interval_seconds, settings.claim_renew_margin_seconds / 3
    )
    while True:
        try:
            await orchestrator.renew_claims()
        except Exception:
            logger.exception("claim renewal pass failed")
        await asyncio.sleep(interval)


async def run() -> None:
    settings = get_settings()
    logging.basicConfig(
        level=settings.log_level, format="%(levelname)s %(name)s: %(message)s"
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)

    devin = DevinClient(
        settings.devin_api_url, settings.devin_outposts_token, settings.acceptor_id
    )
    sprites = SpritesClient(settings.sprites_api_url, settings.sprite_token)
    try:
        outpost_id = await devin.resolve_outpost(settings.outpost)
        checkpoint = sandbox.template_checkpoint_id(settings.template_setup)
        orchestrator = Orchestrator(settings, devin, sprites, outpost_id, checkpoint)
        renewer = asyncio.create_task(renew_claims(orchestrator))
        try:
            await ensure_template(settings, sprites, checkpoint)
            logger.info(
                "serving outpost %s as %s from %s@%s",
                outpost_id,
                settings.acceptor_id,
                settings.template_name,
                checkpoint,
            )
            wake = asyncio.Event()
            watcher = asyncio.create_task(watch(devin, outpost_id, wake))
            try:
                while True:
                    wake.clear()
                    try:
                        await orchestrator.reconcile()
                    except Exception:
                        logger.exception("reconcile failed")
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(
                            wake.wait(), settings.reconcile_interval_seconds
                        )
            finally:
                watcher.cancel()
                await asyncio.gather(watcher, return_exceptions=True)
        finally:
            renewer.cancel()
            await asyncio.gather(renewer, return_exceptions=True)
    finally:
        await devin.aclose()
        await sprites.aclose()


def main() -> None:
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run())


if __name__ == "__main__":
    main()
