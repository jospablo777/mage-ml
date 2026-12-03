import pytest

from integration_tests.exported_services import use_test_engine_for_streams


@pytest.fixture(autouse=True)
def stream_runs_use_the_test_engine(monkeypatch):
    use_test_engine_for_streams(monkeypatch)
