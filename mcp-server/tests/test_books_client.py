import json

import httpx
import pytest

from books_client import BooksClient
from config import Settings
from errors import BooksApiError

SETTINGS = Settings(api_key="secret-key", base_url="http://gateway.test")
BOOK_ID = "0123456789abcdef01234567"


def client_with(handler):
    return BooksClient(SETTINGS, transport=httpx.MockTransport(handler))


def recording(response):
    seen = {}

    def handler(request):
        seen["request"] = request
        return response

    return handler, seen


async def test_list_books_sends_auth_headers_and_default_house():
    handler, seen = recording(httpx.Response(200, json=[{"title": "Dune"}]))
    books = await client_with(handler).list_books()
    request = seen["request"]
    assert books == [{"title": "Dune"}]
    assert request.method == "GET"
    assert request.url.path == "/books"
    assert request.headers["X-API-Key"] == "secret-key"
    assert request.headers["X-Data-House"] == "house-1"
    assert request.headers["Accept"] == "application/json"
    assert "X-Priority" not in request.headers


async def test_explicit_house_overrides_default():
    handler, seen = recording(httpx.Response(200, json=[]))
    await client_with(handler).list_books(house="house-2")
    assert seen["request"].headers["X-Data-House"] == "house-2"


async def test_get_book_uses_id_in_path():
    handler, seen = recording(httpx.Response(200, json={"id": BOOK_ID}))
    await client_with(handler).get_book(BOOK_ID)
    assert seen["request"].url.path == f"/books/{BOOK_ID}"


async def test_create_book_posts_body_and_priority():
    handler, seen = recording(httpx.Response(201, json={"id": BOOK_ID}))
    result = await client_with(handler).create_book(
        "Dune", "Frank Herbert", isbn="9780441172719", priority="high"
    )
    request = seen["request"]
    assert result == {"id": BOOK_ID}
    assert request.method == "POST"
    assert request.url.path == "/books"
    assert request.headers["X-Priority"] == "high"
    assert json.loads(request.content) == {
        "title": "Dune",
        "author": "Frank Herbert",
        "isbn": "9780441172719",
    }


async def test_replace_book_uses_put():
    handler, seen = recording(httpx.Response(200, json={"id": BOOK_ID}))
    await client_with(handler).replace_book(BOOK_ID, "Dune", "Frank Herbert")
    request = seen["request"]
    assert request.method == "PUT"
    assert request.url.path == f"/books/{BOOK_ID}"
    assert json.loads(request.content) == {"title": "Dune", "author": "Frank Herbert"}


async def test_update_book_patches_only_given_fields():
    handler, seen = recording(httpx.Response(200, json={"id": BOOK_ID}))
    await client_with(handler).update_book(BOOK_ID, title="Dune Messiah")
    request = seen["request"]
    assert request.method == "PATCH"
    assert json.loads(request.content) == {"title": "Dune Messiah"}


async def test_delete_book_uses_delete_and_priority():
    handler, seen = recording(httpx.Response(200, json={"deleted": True}))
    await client_with(handler).delete_book(BOOK_ID, priority="normal")
    request = seen["request"]
    assert request.method == "DELETE"
    assert request.headers["X-Priority"] == "normal"


@pytest.mark.parametrize(
    "call",
    [
        lambda c: c.list_books(house="house-9"),
        lambda c: c.get_book("not-an-id"),
        lambda c: c.create_book("Dune", "Frank Herbert", priority="urgent"),
        lambda c: c.create_book("   ", "Frank Herbert"),
        lambda c: c.update_book(BOOK_ID),
        lambda c: c.delete_book(BOOK_ID, house="house-3"),
    ],
)
async def test_invalid_input_never_reaches_the_network(call):
    def handler(request):
        raise AssertionError("no HTTP call expected")

    with pytest.raises(BooksApiError):
        await call(client_with(handler))


@pytest.mark.parametrize(
    "status, body, expected",
    [
        (401, {"error": "x"}, "API key"),
        (404, {"error": "Book not found"}, "house-2"),
        (400, {"error": "title lipsa"}, "title lipsa"),
        (500, {}, "500"),
    ],
)
async def test_http_errors_become_books_api_error(status, body, expected):
    client = client_with(lambda request: httpx.Response(status, json=body))
    with pytest.raises(BooksApiError, match=expected):
        await client.get_book(BOOK_ID, house="house-2")


async def test_400_with_non_json_body_still_gives_message():
    client = client_with(lambda request: httpx.Response(400, text="bad things"))
    with pytest.raises(BooksApiError, match="bad things"):
        await client.get_book(BOOK_ID)


async def test_empty_success_body_returns_empty_dict():
    client = client_with(lambda request: httpx.Response(200))
    assert await client.delete_book(BOOK_ID) == {}


async def test_non_json_success_body_is_an_error():
    client = client_with(
        lambda request: httpx.Response(
            200, text="<book/>", headers={"Content-Type": "application/xml"}
        )
    )
    with pytest.raises(BooksApiError, match="nu e JSON"):
        await client.get_book(BOOK_ID)


async def test_timeout_has_clear_message():
    def handler(request):
        raise httpx.ReadTimeout("slow", request=request)

    with pytest.raises(BooksApiError, match="la timp"):
        await client_with(handler).list_books()


async def test_connection_failure_has_clear_message():
    def handler(request):
        raise httpx.ConnectError("down", request=request)

    with pytest.raises(BooksApiError, match="contacta"):
        await client_with(handler).list_books()
