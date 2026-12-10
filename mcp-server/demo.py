import asyncio
import json
import os
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from fastmcp import Client
from fastmcp.client.transports import PythonStdioTransport
from fastmcp.exceptions import ToolError

SERVER = Path(__file__).resolve().parent / "server.py"
CONFIG_KEYS = ("LAB_API_KEY", "BOOKS_API_URL", "DEFAULT_HOUSE")
SYNC_WAIT_SECONDS = 15
SLOW_CALL_SECONDS = 2.0
MISSING_ID = "0" * 24


def server_env(environ: Mapping[str, str] = os.environ) -> dict[str, str]:
    return {key: environ[key] for key in CONFIG_KEYS if key in environ}


def payload(result: Any) -> Any:
    return json.loads(result.content[0].text)


def book_id_of(book: Any) -> str:
    book_id = book.get("id") or book.get("_id") if isinstance(book, dict) else None
    if not book_id:
        raise RuntimeError(f"raspunsul nu contine id: {book!r}")
    return book_id


async def call(client: Client, label: str, tool: str, arguments: dict[str, Any]) -> Any:
    started = time.perf_counter()
    result = await client.call_tool(tool, arguments)
    elapsed = time.perf_counter() - started
    data = payload(result)
    slow = "  <-- PESTE 2 s" if elapsed > SLOW_CALL_SECONDS else ""
    print(f"[{elapsed:.2f}s] {label}: {json.dumps(data, ensure_ascii=False)[:300]}{slow}")
    return data


async def read_after_sync(client: Client, book_id: str, house: str) -> Any:
    deadline = time.monotonic() + SYNC_WAIT_SECONDS
    while True:
        try:
            return await call(
                client,
                f"get_book din {house}",
                "get_book",
                {"book_id": book_id, "house": house},
            )
        except ToolError as error:
            if time.monotonic() >= deadline:
                raise
            print(f"  asteptam sincronizarea in {house}: {error}")
            await asyncio.sleep(1)


async def main() -> None:
    transport = PythonStdioTransport(str(SERVER), env=server_env())
    async with Client(transport) as client:
        tools = await client.list_tools()
        print("tool-uri:", ", ".join(tool.name for tool in tools))

        created = await call(
            client,
            "create_book in house-1",
            "create_book",
            {
                "title": "MCP Demo Book",
                "author": "Demo Author",
                "isbn": "9780000000001",
                "house": "house-1",
                "priority": "high",
            },
        )
        book_id = book_id_of(created)

        await read_after_sync(client, book_id, "house-2")

        await call(
            client,
            "update_book in house-1",
            "update_book",
            {
                "book_id": book_id,
                "title": "MCP Demo Book (editata)",
                "house": "house-1",
                "priority": "high",
            },
        )
        await call(
            client, "list_books din house-1", "list_books", {"house": "house-1"}
        )
        await call(
            client,
            "delete_book din house-1",
            "delete_book",
            {"book_id": book_id, "house": "house-1", "priority": "high"},
        )

        try:
            await client.call_tool(
                "get_book", {"book_id": MISSING_ID, "house": "house-1"}
            )
        except ToolError as error:
            print(f"eroare asteptata pentru ID inexistent: {error}")
        else:
            raise RuntimeError("ID inexistent ar fi trebuit sa dea eroare")


if __name__ == "__main__":
    asyncio.run(main())
