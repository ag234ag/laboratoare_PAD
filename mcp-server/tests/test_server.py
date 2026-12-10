import json

import httpx
import pytest
from fastmcp import Client
from fastmcp.exceptions import ToolError

from books_client import BooksClient
from config import Settings
from server import build_server

SETTINGS = Settings(api_key="secret-key", base_url="http://gateway.test")
BOOK_ID = "0123456789abcdef01234567"
TOOL_NAMES = {
    "list_books",
    "get_book",
    "create_book",
    "replace_book",
    "update_book",
    "delete_book",
}


def server_with(handler):
    client = BooksClient(SETTINGS, transport=httpx.MockTransport(handler))
    return build_server(client)


def payload(result):
    return json.loads(result.content[0].text)


def ok(request):
    return httpx.Response(200, json={"id": BOOK_ID})


async def test_exposes_six_tools_with_hints():
    async with Client(server_with(ok)) as client:
        tools = {tool.name: tool for tool in await client.list_tools()}
    assert set(tools) == TOOL_NAMES
    assert tools["list_books"].annotations.readOnlyHint is True
    assert tools["get_book"].annotations.readOnlyHint is True
    assert tools["replace_book"].annotations.idempotentHint is True
    assert tools["delete_book"].annotations.destructiveHint is True


async def test_replace_book_description_states_isbn_is_kept():
    async with Client(server_with(ok)) as client:
        tools = {tool.name: tool for tool in await client.list_tools()}
    assert "se pastreaza" in tools["replace_book"].description


async def test_create_book_forwards_payload_and_returns_result():
    seen = {}

    def handler(request):
        seen["request"] = request
        return httpx.Response(
            201, json={"id": BOOK_ID, "title": "Dune", "author": "Frank Herbert"}
        )

    async with Client(server_with(handler)) as client:
        result = await client.call_tool(
            "create_book",
            {
                "title": "Dune",
                "author": "Frank Herbert",
                "house": "house-2",
                "priority": "high",
            },
        )
    request = seen["request"]
    assert json.loads(request.content) == {"title": "Dune", "author": "Frank Herbert"}
    assert request.headers["X-Data-House"] == "house-2"
    assert request.headers["X-Priority"] == "high"
    assert request.headers["X-API-Key"] == "secret-key"
    assert payload(result)["id"] == BOOK_ID


async def test_get_book_returns_book():
    async with Client(server_with(ok)) as client:
        result = await client.call_tool("get_book", {"book_id": BOOK_ID})
    assert payload(result) == {"id": BOOK_ID}


async def test_list_books_returns_list():
    def handler(request):
        return httpx.Response(200, json=[{"title": "Dune"}])

    async with Client(server_with(handler)) as client:
        result = await client.call_tool("list_books", {})
    assert "Dune" in result.content[0].text


async def test_update_book_sends_only_given_fields():
    seen = {}

    def handler(request):
        seen["request"] = request
        return httpx.Response(200, json={"id": BOOK_ID})

    async with Client(server_with(handler)) as client:
        await client.call_tool(
            "update_book", {"book_id": BOOK_ID, "title": "Dune Messiah"}
        )
    assert seen["request"].method == "PATCH"
    assert json.loads(seen["request"].content) == {"title": "Dune Messiah"}


async def test_delete_book_calls_delete():
    seen = {}

    def handler(request):
        seen["request"] = request
        return httpx.Response(200, json={"deleted": True})

    async with Client(server_with(handler)) as client:
        await client.call_tool("delete_book", {"book_id": BOOK_ID})
    assert seen["request"].method == "DELETE"


async def test_api_failure_becomes_tool_error():
    def handler(request):
        return httpx.Response(404, json={"error": "Book not found"})

    async with Client(server_with(handler)) as client:
        with pytest.raises(ToolError, match="house-1"):
            await client.call_tool("get_book", {"book_id": BOOK_ID})


async def test_unauthorized_becomes_clear_tool_error():
    def handler(request):
        return httpx.Response(401, json={"error": "unauthorized"})

    async with Client(server_with(handler)) as client:
        with pytest.raises(ToolError, match="API key"):
            await client.call_tool("list_books", {})


async def test_invalid_book_id_becomes_tool_error():
    async with Client(server_with(ok)) as client:
        with pytest.raises(ToolError, match="24"):
            await client.call_tool("get_book", {"book_id": "abc"})


async def test_update_without_fields_becomes_tool_error():
    async with Client(server_with(ok)) as client:
        with pytest.raises(ToolError, match="cel putin"):
            await client.call_tool("update_book", {"book_id": BOOK_ID})
