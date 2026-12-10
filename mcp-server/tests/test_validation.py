import pytest

from errors import BooksApiError
from validation import (
    build_book_body,
    build_patch,
    check_book_id,
    check_house,
    check_priority,
    check_required_text,
)


def test_check_house_accepts_known_houses():
    assert check_house("house-1") == "house-1"
    assert check_house("house-2") == "house-2"


@pytest.mark.parametrize("house", ["house-3", "", "House-1", " house-1"])
def test_check_house_rejects_unknown(house):
    with pytest.raises(BooksApiError, match="house invalid"):
        check_house(house)


def test_check_priority_accepts_known_values():
    assert check_priority("high") == "high"
    assert check_priority("normal") == "normal"


def test_check_priority_rejects_unknown():
    with pytest.raises(BooksApiError, match="priority invalid"):
        check_priority("urgent")


def test_check_book_id_accepts_lower_and_upper_hex():
    assert check_book_id("0123456789abcdef01234567") == "0123456789abcdef01234567"
    assert check_book_id("0123456789ABCDEF01234567") == "0123456789ABCDEF01234567"


@pytest.mark.parametrize(
    "book_id",
    [
        "abc",
        "0123456789abcdef0123456",
        "0123456789abcdef012345678",
        "0123456789abcdef0123456g",
        "0123456789abcdef01234567\n",
    ],
)
def test_check_book_id_rejects_bad_ids(book_id):
    with pytest.raises(BooksApiError, match="24"):
        check_book_id(book_id)


def test_check_required_text_strips_and_returns():
    assert check_required_text("  Dune ", "title") == "Dune"


@pytest.mark.parametrize("value", ["", "   ", "\t\n"])
def test_check_required_text_rejects_blank(value):
    with pytest.raises(BooksApiError, match="title"):
        check_required_text(value, "title")


def test_build_book_body_omits_missing_isbn():
    assert build_book_body("Dune", "Frank Herbert", None) == {
        "title": "Dune",
        "author": "Frank Herbert",
    }


def test_build_book_body_includes_isbn_and_strips():
    assert build_book_body(" Dune", "Frank Herbert ", " 9780441172719 ") == {
        "title": "Dune",
        "author": "Frank Herbert",
        "isbn": "9780441172719",
    }


def test_build_book_body_rejects_blank_author():
    with pytest.raises(BooksApiError, match="author"):
        build_book_body("Dune", "  ", None)


def test_build_patch_contains_only_given_fields():
    assert build_patch(title="Dune Messiah", author=None, isbn=None) == {
        "title": "Dune Messiah"
    }


def test_build_patch_requires_at_least_one_field():
    with pytest.raises(BooksApiError, match="cel putin"):
        build_patch(title=None, author=None, isbn=None)


def test_build_patch_rejects_blank_title():
    with pytest.raises(BooksApiError, match="title"):
        build_patch(title="  ", author=None, isbn=None)
