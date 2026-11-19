"""Client for the Devin Outposts fleet API (``/opbeta/outposts``).

See https://docs.devin.ai/cloud/outposts/reference#fleet-api. Fields the
server adds later are ignored, and enum-like fields stay plain strings so an
unknown value never breaks the loop.
"""

import json
import logging
from asyncio import sleep
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx
from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)

PREFIX = "/opbeta/outposts"
OPERATOR_MESSAGE_MAX_RETRY_DELAY_SECONDS = 10


def _retry_after_seconds(value: str) -> float:
    try:
        return max(0, int(value))
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(value)
        except ValueError, OverflowError:
            return 0
    if retry_at.tzinfo is None:
        return 0
    return max(0, (retry_at - datetime.now(UTC)).total_seconds())


class Metadata(BaseModel):
    session_id: str
    outpost_id: str = ""
    created_at: float | None = None
    updated_at: float | None = None


class NetworkPolicy(BaseModel):
    enabled: bool = False
    # Each entry is {"hostname": ...}, {"ipv4": ...} or {"ipv6": ...}.
    allow: list[dict[str, Any]] = Field(default_factory=list)


class Spec(BaseModel):
    kind: str = "new"
    platform: str = "linux"
    remote_binary_sha: str | None = None
    network_policy: NetworkPolicy = Field(default_factory=NetworkPolicy)
    image: str | None = None
    image_build: bool = False


class Status(BaseModel):
    phase: str
    acceptor_id: str | None = None
    claim_deadline: float | None = None
    session_status: str = "pending"
    connect_token: str | None = None
    gateway_url: str | None = None


class QueueEntry(BaseModel):
    metadata: Metadata
    spec: Spec = Field(default_factory=Spec)
    status: Status

    @property
    def session_id(self) -> str:
        return self.metadata.session_id


class WatchEvent(BaseModel):
    type: str
    object: QueueEntry
    cursor: str | None = None


class DevinClient:
    def __init__(self, base_url: str, token: str, acceptor_id: str) -> None:
        self.acceptor_id = acceptor_id
        self._http = httpx.AsyncClient(
            base_url=base_url.rstrip("/"),
            headers={
                "Authorization": f"Bearer {token}",
                "User-Agent": "sprites-devin-outposts",
            },
            timeout=httpx.Timeout(30, connect=10),
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def resolve_outpost(self, outpost: str) -> str:
        """The id of the outpost named ``outpost`` (ids pass through)."""
        if outpost.startswith("outpost_env-"):
            return outpost
        params: dict[str, str] = {}
        while True:
            response = await self._http.get(PREFIX, params=params)
            response.raise_for_status()
            page = response.json()
            for item in page.get("items", []):
                if item.get("spec", {}).get("name") == outpost:
                    return item["metadata"]["outpost_id"]
            if not page.get("has_next_page"):
                raise LookupError(
                    f"no outpost named {outpost!r} is visible to the token"
                )
            params = {"after": page["end_cursor"]}

    async def list_all(
        self, outpost_id: str, *, owned_claims: bool = False
    ) -> tuple[list[QueueEntry], str | None]:
        """Every queue entry of the outpost, and the cursor to watch from.

        Pages can repeat an entry at their boundary; later pages win.
        """
        entries: dict[str, QueueEntry] = {}
        params = {"outpost": outpost_id, "first": "200"}
        if owned_claims:
            params.update(phase="claimed", acceptor_id=self.acceptor_id)
        while True:
            response = await self._http.get(f"{PREFIX}/devins", params=params)
            response.raise_for_status()
            page = response.json()
            for raw in page.get("items", []):
                entry = QueueEntry.model_validate(raw)
                entries[entry.session_id] = entry
            cursor = page.get("cursor")
            if not page.get("has_next_page"):
                return list(entries.values()), cursor
            params["cursor"] = cursor

    async def watch(
        self, outpost_id: str, cursor: str | None
    ) -> AsyncIterator[WatchEvent]:
        """Stream queue changes after ``cursor``. The server ends a stream
        after at most five minutes; the caller reconnects."""
        params = {"outpost": outpost_id, "watch": "true"}
        if cursor:
            params["cursor"] = cursor
        timeout = httpx.Timeout(30, connect=10, read=360)
        async with self._http.stream(
            "GET", f"{PREFIX}/devins", params=params, timeout=timeout
        ) as response:
            response.raise_for_status()
            async for line in response.aiter_lines():
                if not line.startswith("data:"):
                    continue
                try:
                    yield WatchEvent.model_validate(json.loads(line[5:]))
                except ValueError:
                    logger.warning("skipping unreadable watch event: %.200s", line)

    async def get(self, session_id: str) -> QueueEntry | None:
        response = await self._http.get(f"{PREFIX}/devins/{session_id}")
        if response.status_code == 404:
            return None
        response.raise_for_status()
        return QueueEntry.model_validate(response.json())

    async def claim(self, session_id: str) -> QueueEntry | None:
        """Claim or renew a session. None if it disappeared or we lost the race."""
        response = await self._http.post(
            f"{PREFIX}/devins/{session_id}/claim",
            json={"acceptor_id": self.acceptor_id},
        )
        if response.status_code in (404, 409):
            return None
        response.raise_for_status()
        return QueueEntry.model_validate(response.json())

    async def release(self, session_id: str) -> None:
        """Return a session to the queue. A claim that already expired or
        moved on (409) or a session that is gone (404) counts as released."""
        response = await self._http.post(
            f"{PREFIX}/devins/{session_id}/release",
            json={"acceptor_id": self.acceptor_id},
        )
        if response.status_code in (404, 409):
            return
        response.raise_for_status()

    async def operator_message(self, session_id: str, message: str) -> None:
        for backoff in (1, 2, None):
            response = await self._http.post(
                f"{PREFIX}/devins/{session_id}/operator-message",
                json={"message": message},
            )
            # A 429 explicitly rejects the write. A timeout can mean it landed.
            if response.status_code != httpx.codes.TOO_MANY_REQUESTS or backoff is None:
                response.raise_for_status()
                return
            delay = max(
                backoff, _retry_after_seconds(response.headers.get("Retry-After", ""))
            )
            if delay > OPERATOR_MESSAGE_MAX_RETRY_DELAY_SECONDS:
                response.raise_for_status()
            await sleep(delay)
