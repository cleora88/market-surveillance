"""Opt-in persistence checks against the running project database."""
import json
import os
import time
import uuid
from datetime import datetime, timezone

import pytest

from market.common import now_ms, query, sql_literal
from market.storage import handle_alert, persist

pytestmark=pytest.mark.skipif(not os.getenv('QUESTDB_TEST_URL'),reason='Set QUESTDB_TEST_URL to the project database')


def eventually(fn):
    for _ in range(40):
        value=fn()
        if value:
            return value
        time.sleep(.2)
    raise AssertionError('QuestDB WAL result did not become visible')


def test_market_and_alert_retries_are_idempotent(monkeypatch):
    monkeypatch.setenv('QUESTDB_URL',os.environ['QUESTDB_TEST_URL'])
    run='storage-test-'+uuid.uuid4().hex[:10]
    event=dict(schema_version=1,event_id=run,event_type='trade',event_ms=now_ms(),
               ingested_ms=now_ms(),published_ms=now_ms(),persisted_ms=now_ms(),
               instrument='UNITTEST',price=100,quantity=5,bid=None,ask=None,currency='USD',
               source='component-test',mode='synthetic',run_id=run,feed_delay='synthetic')
    persist('market_events',event,'event_ms')
    persist('market_events',event,'event_ms')
    where='run_id='+sql_literal(run)
    rows=eventually(lambda:query(f'SELECT * FROM market_events WHERE {where}'))
    time.sleep(.5)
    assert query(f'SELECT count() AS n FROM market_events WHERE {where}')[0]['n']==1
    alert=dict(alert_id=run,instrument='UNITTEST',mode='synthetic',run_id=run,source='component-test',
               event_ms=event['event_ms'],rule_id='storage-test',severity='warning',observed_value=2,
               threshold_value=1,reference_value=100,created_ms=now_ms())
    handle_alert(json.dumps(alert))
    handle_alert(json.dumps(alert))
    statuses=eventually(lambda:query(f'SELECT * FROM alert_events WHERE {where}'))
    time.sleep(.5)
    statuses=query(f'SELECT * FROM alert_events WHERE {where}')
    assert sorted(x['status'] for x in statuses)==['created','processed']


@pytest.mark.skipif(not os.getenv('REDIS_TEST_URL'),reason='Requires isolated Redis for quality-check state')
def test_freshness_uses_configured_symbols_and_active_feed_mode(monkeypatch):
    monkeypatch.setenv('QUESTDB_URL',os.environ['QUESTDB_TEST_URL'])
    monkeypatch.setenv('REDIS_URL',os.environ['REDIS_TEST_URL'])
    monkeypatch.setenv('SYMBOLS','QUALITYTEST')
    monkeypatch.setenv('FEED_MODE','synthetic')
    run='quality-test-'+uuid.uuid4().hex[:10]
    persist('market_events',dict(event_id=run,event_type='trade',event_ms=now_ms(),
            ingested_ms=now_ms(),published_ms=now_ms(),persisted_ms=now_ms(),instrument='QUALITYTEST',
            price=100,quantity=1,currency='USD',source='component-test',mode='synthetic',run_id=run),'event_ms')
    eventually(lambda:query('SELECT * FROM market_events WHERE run_id='+sql_literal(run)))
    from market.jobs import quality_check
    assert quality_check()['stale']==[]
    monkeypatch.setenv('FEED_MODE','finnhub')
    state=quality_check()
    assert state['empty'] and state['missing']==['QUALITYTEST']
