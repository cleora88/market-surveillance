from market.common import heartbeat


def test_telemetry_store_outage_does_not_raise_into_collection(monkeypatch):
    monkeypatch.setenv('REDIS_URL','redis://127.0.0.1:1/0')
    assert heartbeat('outage-test',received=1) is False
