"""Orchestrator configuration, read from the environment."""

import os
from functools import cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings

LogLevels = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]


def _default_acceptor_id() -> str:
    # Fly sets FLY_APP_NAME, which is stable across deploys and restarts.
    app = os.environ.get("FLY_APP_NAME")
    return f"sprites-{app}" if app else ""


class Settings(BaseSettings):
    log_level: LogLevels = "INFO"

    # The outpost to serve, by name or id (outpost_env-...).
    outpost: str
    # A v3 service-user token with the Outposts write scope.
    devin_outposts_token: str
    devin_api_url: str = "https://api.devin.ai"
    devin_static_base_url: str = "https://static.devin.ai/devin-rs/remote"

    # Identity for claims and renewals. It must be unique within the Devin
    # account and stable for this install: renewals and restart recovery
    # match on it. Defaults to sprites-$FLY_APP_NAME on Fly.io.
    acceptor_id: str = Field(default_factory=_default_acceptor_id, min_length=1)

    sprite_token: str
    sprites_api_url: str = "https://api.sprites.dev"

    # Session Sprites are named <prefix><session id>. Scope the Sprites token
    # to this prefix so the orchestrator cannot touch any other Sprite.
    sprite_prefix: str = "outpost-"
    # The prepared Sprite that session Sprites are forked from. Empty creates
    # every session Sprite from the default image instead.
    template_sprite: str | None = None
    # Shell commands run once in the template, from the worker directory,
    # before it is checkpointed: install tools, clone repos into repos/.
    template_setup: str = ""

    # Most sessions served at once. The rest wait in the queue.
    max_concurrent_sessions: int = Field(default=10, ge=1)
    reconcile_interval_seconds: float = Field(default=30, gt=0)
    claim_renew_margin_seconds: int = Field(default=90, ge=10)
    # Give up on a session (release it) after this many worker starts.
    worker_start_limit: int = Field(default=5, ge=1)
    # Delete Sprites of sessions this orchestrator no longer holds (suspended
    # and never resumed, or lost) once they sit unused this long. 0 keeps them.
    # A session terminated while asleep has left the queue, so this is the only
    # cleanup its Sprite gets.
    idle_sprite_ttl_hours: float = Field(default=24, ge=0)

    @property
    def template_name(self) -> str:
        if self.template_sprite is None:
            return f"{self.sprite_prefix}template"
        return self.template_sprite


@cache
def get_settings() -> Settings:
    return Settings()  # pyrefly: ignore[missing-argument]
