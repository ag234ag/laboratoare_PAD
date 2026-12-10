from typing import Any

import httpx

from config import Settings
from errors import BooksApiError
from validation import (
    build_book_body,
    build_patch,
    check_book_id,
    check_house,
    check_priority,
)


class BooksClient:
    def __init__(
        self,
        settings: Settings,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._default_house = settings.default_house
        self._http = httpx.AsyncClient(
            base_url=settings.base_url,
            timeout=settings.timeout_seconds,
            transport=transport,
            headers={"X-API-Key": settings.api_key, "Accept": "application/json"},
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def list_books(self, house: str | None = None) -> Any:
        return await self._request("GET", "/books", house)

    async def get_book(self, book_id: str, house: str | None = None) -> Any:
        return await self._request("GET", f"/books/{check_book_id(book_id)}", house)

    async def create_book(
        self,
        title: str,
        author: str,
        isbn: str | None = None,
        house: str | None = None,
        priority: str | None = None,
    ) -> Any:
        body = build_book_body(title, author, isbn)
        return await self._request("POST", "/books", house, priority, body)

    async def replace_book(
        self,
        book_id: str,
        title: str,
        author: str,
        isbn: str | None = None,
        house: str | None = None,
        priority: str | None = None,
    ) -> Any:
        body = build_book_body(title, author, isbn)
        path = f"/books/{check_book_id(book_id)}"
        return await self._request("PUT", path, house, priority, body)

    async def update_book(
        self,
        book_id: str,
        title: str | None = None,
        author: str | None = None,
        isbn: str | None = None,
        house: str | None = None,
        priority: str | None = None,
    ) -> Any:
        body = build_patch(title, author, isbn)
        path = f"/books/{check_book_id(book_id)}"
        return await self._request("PATCH", path, house, priority, body)

    async def delete_book(
        self,
        book_id: str,
        house: str | None = None,
        priority: str | None = None,
    ) -> Any:
        path = f"/books/{check_book_id(book_id)}"
        return await self._request("DELETE", path, house, priority)

    async def _request(
        self,
        method: str,
        path: str,
        house: str | None,
        priority: str | None = None,
        body: dict[str, str] | None = None,
    ) -> Any:
        resolved_house = check_house(house or self._default_house)
        headers = {"X-Data-House": resolved_house}
        if priority is not None:
            headers["X-Priority"] = check_priority(priority)
        try:
            response = await self._http.request(
                method, path, headers=headers, json=body
            )
        except httpx.TimeoutException as error:
            raise BooksApiError("Gateway-ul nu a raspuns la timp") from error
        except httpx.HTTPError as error:
            raise BooksApiError("Nu pot contacta gateway-ul") from error
        if response.is_success:
            return _parse_json(response)
        raise BooksApiError(_describe_failure(response, resolved_house))


def _parse_json(response: httpx.Response) -> Any:
    if not response.content:
        return {}
    try:
        return response.json()
    except ValueError as error:
        raise BooksApiError("Raspuns invalid de la gateway: nu e JSON") from error


def _describe_failure(response: httpx.Response, house: str) -> str:
    status = response.status_code
    if status == 401:
        return "API key lipsa sau invalida (verifica LAB_API_KEY)"
    if status == 404:
        return f"Cartea nu exista in {house}"
    if status == 400:
        return f"Cerere invalida: {_error_text(response)}"
    return f"Gateway-ul a raspuns {status}"


def _error_text(response: httpx.Response) -> str:
    try:
        payload = response.json()
    except ValueError:
        return response.text[:200]
    if isinstance(payload, dict) and isinstance(payload.get("error"), str):
        return payload["error"]
    return response.text[:200]
