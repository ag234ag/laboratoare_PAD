from collections.abc import Awaitable
from typing import Any

from fastmcp import FastMCP
from fastmcp.exceptions import ToolError

from books_client import BooksClient
from config import ENV_FILE, load_settings
from errors import BooksApiError, ConfigError


async def _guard(call: Awaitable[Any]) -> Any:
    try:
        return await call
    except BooksApiError as error:
        raise ToolError(str(error)) from error


def build_server(client: BooksClient) -> FastMCP:
    mcp = FastMCP("Books API")

    @mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True})
    async def list_books(house: str | None = None) -> Any:
        """Listeaza cartile dintr-un house.

        Args:
            house: house-1 sau house-2; implicit house-ul din configurare.
        """
        return await _guard(client.list_books(house))

    @mcp.tool(annotations={"readOnlyHint": True, "idempotentHint": True})
    async def get_book(book_id: str, house: str | None = None) -> Any:
        """Citeste o carte dupa ID.

        Args:
            book_id: ID de 24 de caractere hexazecimale.
            house: house-1 sau house-2; implicit house-ul din configurare.
        """
        return await _guard(client.get_book(book_id, house))

    @mcp.tool()
    async def create_book(
        title: str,
        author: str,
        isbn: str | None = None,
        house: str | None = None,
        priority: str | None = None,
    ) -> Any:
        """Creeaza o carte noua; scrierea se sincronizeaza in celalalt house.

        Args:
            title: titlul cartii (obligatoriu).
            author: autorul (obligatoriu).
            isbn: ISBN optional.
            house: house-1 sau house-2; implicit house-ul din configurare.
            priority: high sau normal: prioritatea evenimentului de sincronizare.
        """
        return await _guard(
            client.create_book(title, author, isbn, house, priority)
        )

    @mcp.tool(annotations={"idempotentHint": True})
    async def replace_book(
        book_id: str,
        title: str,
        author: str,
        isbn: str | None = None,
        house: str | None = None,
        priority: str | None = None,
    ) -> Any:
        """Creeaza sau inlocuieste cartea cu ID-ul indicat (PUT).

        title si author se inlocuiesc; daca isbn lipseste, se pastreaza
        ISBN-ul anterior al cartii.

        Args:
            book_id: ID de 24 de caractere hexazecimale.
            title: titlul cartii (obligatoriu).
            author: autorul (obligatoriu).
            isbn: ISBN optional.
            house: house-1 sau house-2; implicit house-ul din configurare.
            priority: high sau normal: prioritatea evenimentului de sincronizare.
        """
        return await _guard(
            client.replace_book(book_id, title, author, isbn, house, priority)
        )

    @mcp.tool()
    async def update_book(
        book_id: str,
        title: str | None = None,
        author: str | None = None,
        isbn: str | None = None,
        house: str | None = None,
        priority: str | None = None,
    ) -> Any:
        """Modifica partial o carte existenta (PATCH); cere cel putin un camp.

        Args:
            book_id: ID de 24 de caractere hexazecimale.
            title: titlu nou.
            author: autor nou.
            isbn: ISBN nou.
            house: house-1 sau house-2; implicit house-ul din configurare.
            priority: high sau normal: prioritatea evenimentului de sincronizare.
        """
        return await _guard(
            client.update_book(book_id, title, author, isbn, house, priority)
        )

    @mcp.tool(annotations={"destructiveHint": True})
    async def delete_book(
        book_id: str,
        house: str | None = None,
        priority: str | None = None,
    ) -> Any:
        """Sterge logic o carte si sincronizeaza modificarea.

        Args:
            book_id: ID de 24 de caractere hexazecimale.
            house: house-1 sau house-2; implicit house-ul din configurare.
            priority: high sau normal: prioritatea evenimentului de sincronizare.
        """
        return await _guard(client.delete_book(book_id, house, priority))

    return mcp


def main() -> None:
    try:
        settings = load_settings(env_file=ENV_FILE)
    except ConfigError as error:
        raise SystemExit(f"Configurare invalida: {error}") from error
    build_server(BooksClient(settings)).run()


if __name__ == "__main__":
    main()
