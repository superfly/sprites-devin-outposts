"""A small async client for the Sprites API on the S2 runtime.

See https://api.sprites.dev/v1/openapi.json. Lifecycle calls and other
changes answer 200 with an NDJSON stream whose last line holds the result or
an ``error`` event, so every streamed call is read to the end and checked.
"""

import contextlib
import json
from typing import Any

import httpx


class SpritesError(Exception):
    def __init__(
        self, message: str, *, status: int | None = None, code: str | None = None
    ):
        super().__init__(message)
        self.status = status
        self.code = code


def _error_code(error: object) -> str | None:
    if isinstance(error, dict):
        code = error.get("code")
        return code if isinstance(code, str) else None
    return error if isinstance(error, str) else None


def _events(response: httpx.Response) -> list[dict[str, Any]]:
    """The NDJSON events of a streamed response, raising on an error event."""
    events = []
    for line in response.text.splitlines():
        if not line.strip():
            continue
        event = json.loads(line)
        if event.get("type") == "error":
            code = _error_code(event.get("error")) or event.get("code")
            raise SpritesError(f"{response.request.url.path}: {line[:300]}", code=code)
        events.append(event)
    return events


class SpritesClient:
    def __init__(self, base_url: str, token: str) -> None:
        self._http = httpx.AsyncClient(
            base_url=base_url.rstrip("/") + "/v1",
            headers={"Authorization": f"Bearer {token}"},
            timeout=httpx.Timeout(300, connect=10),
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def _request(self, method: str, path: str, **kwargs: Any) -> httpx.Response:
        response = await self._http.request(method, path, **kwargs)
        if response.is_error:
            code = None
            with contextlib.suppress(ValueError, AttributeError):
                code = _error_code(response.json().get("error"))
            raise SpritesError(
                f"{method} {path}: HTTP {response.status_code}: {response.text[:300]}",
                status=response.status_code,
                code=code,
            )
        return response

    async def _stream(self, method: str, path: str, **kwargs: Any) -> dict[str, Any]:
        """Call a streamed operation and return its last event."""
        events = _events(await self._request(method, path, **kwargs))
        return events[-1] if events else {}

    # Sprites

    async def get(self, name: str) -> dict[str, Any] | None:
        """The Sprite, or None when it does not exist or is being deleted."""
        try:
            sprite = (await self._request("GET", f"/sprites/{name}")).json()
        except SpritesError as e:
            if e.status == 404:
                return None
            raise
        return None if sprite.get("status") in ("deleting", "deleted") else sprite

    async def list_sprites(self, prefix: str) -> list[dict[str, Any]]:
        sprites: list[dict[str, Any]] = []
        params = {"prefix": prefix, "page_size": "100"}
        while True:
            response = await self._request(
                "GET", "/clusters/default/sprites", params=params
            )
            page = response.json()
            sprites.extend(page["data"])
            cursor = page["pagination"].get("next_page_token")
            if not cursor:
                return sprites
            params["page_token"] = cursor

    async def create(self, name: str, config: dict[str, Any] | None = None) -> None:
        body: dict[str, Any] = {"name": name}
        if config:
            body["config"] = config
        await self._request("POST", "/sprites", json=body)

    async def set_external_group_id(self, name: str, group_id: str) -> None:
        result = await self._stream(
            "PUT", f"/sprites/{name}", json={"external_group_id": group_id}
        )
        if (
            result.get("type") != "sprite"
            or result.get("external_group_id") != group_id
        ):
            raise SpritesError(f"ownership update for Sprite {name} was not confirmed")

    async def delete(self, name: str) -> None:
        """Delete a Sprite and wait until it is gone."""
        try:
            await self._stream(
                "DELETE", f"/sprites/{name}", headers={"Accept": "application/x-ndjson"}
            )
        except SpritesError as e:
            if e.status != 404:
                raise

    async def start(self, name: str) -> None:
        await self._stream("POST", f"/sprites/{name}/start")

    async def fork(self, source: str, checkpoint_id: str, new_name: str) -> None:
        result = await self._stream(
            "POST",
            f"/sprites/{source}/fork",
            json={"id": checkpoint_id, "new_sprite_name": new_name},
        )
        if result.get("type") != "fork":
            raise SpritesError(f"fork of {source}@{checkpoint_id} ended with {result}")

    # Checkpoints

    async def checkpoints(self, name: str) -> list[str]:
        response = await self._request("GET", f"/sprites/{name}/checkpoints")
        return [checkpoint["id"] for checkpoint in response.json()]

    async def checkpoint(
        self, name: str, checkpoint_id: str, comment: str = ""
    ) -> None:
        await self._stream(
            "POST",
            f"/sprites/{name}/checkpoint",
            json={"id": checkpoint_id, "comment": comment[:512]},
        )

    # Exec and files

    async def exec(
        self,
        name: str,
        argv: list[str],
        *,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        timeout_ms: int = 30_000,
    ) -> dict[str, Any]:
        """Run a command and return its final ``exec`` event."""
        body: dict[str, Any] = {"argv": argv, "timeout_ms": timeout_ms, "stream": False}
        if cwd:
            body["cwd"] = cwd
        if env:
            body["env"] = env
        result = await self._stream(
            "POST",
            f"/sprites/{name}/exec",
            json=body,
            timeout=httpx.Timeout(timeout_ms / 1000 + 30, connect=10),
        )
        if result.get("type") != "exec":
            raise SpritesError(f"exec in {name} ended with {result}")
        return result

    async def run(self, name: str, script: str, **kwargs: Any) -> str:
        """Run a bash script, raising unless it exits 0. Returns stdout."""
        result = await self.exec(name, ["bash", "-c", script], **kwargs)
        if result.get("exit_status") != 0:
            raise SpritesError(
                f"script in {name} exited {result.get('exit_status')}: "
                f"{(result.get('stderr') or result.get('stdout') or '')[-1000:]}"
            )
        return result.get("stdout", "")

    # Services

    async def get_service(self, name: str, service: str) -> dict[str, Any] | None:
        try:
            response = await self._request("GET", f"/sprites/{name}/services/{service}")
        except SpritesError as e:
            if e.status == 404:
                return None
            raise
        body = response.json()
        return body.get("data", body)

    async def put_service(
        self, name: str, service: str, definition: dict[str, Any]
    ) -> None:
        await self._stream(
            "PUT", f"/sprites/{name}/services/{service}", json=definition
        )

    async def delete_service(self, name: str, service: str) -> None:
        try:
            await self._stream("DELETE", f"/sprites/{name}/services/{service}")
        except SpritesError as e:
            if e.status != 404:
                raise

    # Policy and idling

    async def set_network_policy(self, name: str, rules: list[dict[str, Any]]) -> None:
        await self._request(
            "POST", f"/sprites/{name}/policy/network", json={"rules": rules}
        )

    async def delete_network_policy(self, name: str) -> None:
        try:
            await self._request("DELETE", f"/sprites/{name}/policy/network")
        except SpritesError as e:
            if e.status != 404:
                raise

    async def keep_awake(self, name: str, duration_ms: int) -> None:
        await self._request(
            "POST", f"/sprites/{name}/keep-awake", json={"duration_ms": duration_ms}
        )

    async def release_keep_awake(self, name: str) -> None:
        try:
            await self._request("DELETE", f"/sprites/{name}/keep-awake")
        except SpritesError as e:
            if e.status != 404:
                raise
