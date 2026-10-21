import json
import math

import pytest

from market.common import now_ms, sql_literal
from market.contracts import InvalidEvent, finnhub_events, validate
from market.feed import SyntheticMarket


def trade():
    return dict(event_id='trade-1',event_type='trade',event_ms=now_ms(),instrument='AAPL',
                currency='USD',source='fixture',mode='synthetic',run_id='test',price=100,quantity=5)


@pytest.mark.parametrize('field,value', [('price',0),('price',-1),('price',float('nan')),
    ('quantity',-1),('quantity',True),('event_ms','bad'),('event_ms',True),('event_type','news'),('mode','other')])
def test_rejects_invalid_market_values(field,value):
    event=trade()
    event[field]=value
    with pytest.raises(InvalidEvent):
        validate(event)


def test_quote_does_not_fabricate_trade_volume():
    event=trade()
    event.update(event_type='quote',bid=99,ask=101,quantity=100)
    result=validate(event)
    assert result['quantity'] is None and result['price'] is None


@pytest.mark.parametrize('payload',[[],None,'bad',42])
def test_non_object_is_invalid(payload):
    with pytest.raises(InvalidEvent):
        validate(payload)


def test_finnhub_normalization_preserves_timestamp_and_stable_id():
    msg={'type':'trade','data':[{'s':'AAPL','t':now_ms(),'p':123.4,'v':10,'c':['@']}]}
    a=finnhub_events(msg,'session1')[0]
    b=finnhub_events(msg,'session2')[0]
    assert a['event_id']==b['event_id']
    assert a['event_ms']==msg['data'][0]['t']
    assert validate(a)['quantity']==10
    assert finnhub_events({'type':'ping'},'x')==[]


def test_deterministic_feed_and_injected_incidents():
    a,b=SyntheticMarket(run_id='fixture'),SyntheticMarket(run_id='fixture')
    rows=[a.next(1700000000000+i) for i in range(300)]
    assert rows==[b.next(1700000000000+i) for i in range(300)]
    assert any((x['ask']-x['bid'])/x['bid']>0.01 for x in rows if x['event_type']=='quote')
    assert any(x['quantity']==30000 for x in rows)
    assert len({x['event_id'] for x in rows})==300


def test_sql_literal_escapes_user_filters():
    assert sql_literal("A'APL")=="'A''APL'"
    with pytest.raises(ValueError):
        sql_literal(math.inf)
