import pytest

from src.config import get_positive_int


def test_default_value(monkeypatch):
    monkeypatch.delenv('MAX_EVENTS', raising=False)

    assert get_positive_int('MAX_EVENTS', 30) == 30


def test_custom_value(monkeypatch):
    monkeypatch.setenv('MAX_EVENTS', '100')

    assert get_positive_int('MAX_EVENTS', 30) == 100


@pytest.mark.parametrize('value', ['0', '-5', 'abc', '1.5', ''])
def test_invalid_value(monkeypatch, value):
    monkeypatch.setenv('MAX_EVENTS', value)

    with pytest.raises(ValueError, match='MAX_EVENTS'):
        get_positive_int('MAX_EVENTS', 30)