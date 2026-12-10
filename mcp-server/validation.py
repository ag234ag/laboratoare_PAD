import re

from errors import BooksApiError

HOUSES = ("house-1", "house-2")
PRIORITIES = ("high", "normal")
_BOOK_ID = re.compile(r"[0-9a-fA-F]{24}")


def check_house(house: str) -> str:
    if house not in HOUSES:
        raise BooksApiError(
            f"house invalid: {house!r}, valori permise: {', '.join(HOUSES)}"
        )
    return house


def check_priority(priority: str) -> str:
    if priority not in PRIORITIES:
        raise BooksApiError(
            f"priority invalid: {priority!r}, valori permise: {', '.join(PRIORITIES)}"
        )
    return priority


def check_book_id(book_id: str) -> str:
    if not _BOOK_ID.fullmatch(book_id):
        raise BooksApiError(
            "book_id invalid: trebuie sa aiba 24 de caractere hexazecimale"
        )
    return book_id


def check_required_text(value: str, field: str) -> str:
    stripped = value.strip()
    if not stripped:
        raise BooksApiError(f"{field} nu poate fi gol")
    return stripped


def build_book_body(title: str, author: str, isbn: str | None) -> dict[str, str]:
    body = {
        "title": check_required_text(title, "title"),
        "author": check_required_text(author, "author"),
    }
    if isbn is not None:
        body["isbn"] = isbn.strip()
    return body


def build_patch(
    title: str | None, author: str | None, isbn: str | None
) -> dict[str, str]:
    fields: dict[str, str] = {}
    if title is not None:
        fields["title"] = check_required_text(title, "title")
    if author is not None:
        fields["author"] = check_required_text(author, "author")
    if isbn is not None:
        fields["isbn"] = isbn.strip()
    if not fields:
        raise BooksApiError(
            "update_book cere cel putin unul dintre: title, author, isbn"
        )
    return fields
