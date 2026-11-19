import asyncio
import json

import httpx

from sprites_devin_outposts.devin import DevinClient
from sprites_devin_outposts.sprites import SpritesClient


def test_sprites_2_inventory_and_ownership_update(monkeypatch):
    async def check():
        sprites = SpritesClient("https://sprites.example", "fixture")
        await sprites.aclose()
        requests = []
        owned = {
            "name": "outpost-devin-test",
            "external_group_id": "devin-outposts:outpost_env-1:devin-test",
            "services": {"devin-remote": {}},
        }

        def respond(request):
            requests.append(request)
            if request.method == "PUT":
                return httpx.Response(200, text=json.dumps({"type": "sprite", **owned}))
            if "page_token" not in request.url.params:
                return httpx.Response(
                    200,
                    json={"data": [owned], "pagination": {"next_page_token": "next"}},
                )
            return httpx.Response(200, json={"data": [], "pagination": {}})

        async with httpx.AsyncClient(
            base_url="https://sprites.example/v1",
            transport=httpx.MockTransport(respond),
        ) as http:
            monkeypatch.setattr(sprites, "_http", http)
            assert await sprites.list_sprites("outpost-") == [owned]
            await sprites.set_external_group_id(
                owned["name"], owned["external_group_id"]
            )

        first, second, update = requests
        assert first.url.path == "/v1/clusters/default/sprites"
        assert first.url.params["prefix"] == "outpost-"
        assert second.url.params["page_token"] == "next"
        assert update.url.path == "/v1/sprites/outpost-devin-test"
        assert json.loads(update.content) == {
            "external_group_id": owned["external_group_id"]
        }

    asyncio.run(check())


def test_devin_renewal_filters_and_operator_message(monkeypatch):
    async def check():
        devin = DevinClient("https://devin.example", "fixture", "acceptor")
        await devin.aclose()
        requests = []

        def respond(request):
            requests.append(request)
            if request.method == "GET":
                return httpx.Response(200, json={"items": [], "has_next_page": False})
            return httpx.Response(200, json={})

        async with httpx.AsyncClient(
            base_url="https://devin.example",
            transport=httpx.MockTransport(respond),
        ) as http:
            monkeypatch.setattr(devin, "_http", http)
            await devin.list_all("outpost_env-1", owned_claims=True)
            await devin.operator_message("devin-test", "Start a new session.")

        queue, message = requests
        assert queue.url.path == "/opbeta/outposts/devins"
        assert queue.url.params["outpost"] == "outpost_env-1"
        assert queue.url.params["phase"] == "claimed"
        assert queue.url.params["acceptor_id"] == "acceptor"
        assert message.url.path == "/opbeta/outposts/devins/devin-test/operator-message"
        assert json.loads(message.content) == {"message": "Start a new session."}

    asyncio.run(check())
