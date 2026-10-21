import json
import math

from market.common import identity, now_ms


class InvalidEvent(ValueError):
    pass


def validate(event):
    if not isinstance(event, dict):
        raise InvalidEvent('expected_object')
    required = ('event_id', 'event_type', 'event_ms', 'instrument', 'currency', 'source', 'mode', 'run_id')
    if any(event.get(k) in (None, '') for k in required):
        raise InvalidEvent('missing_required_field')
    for name in ('event_id','event_type','instrument','currency','source','mode','run_id'):
        if not isinstance(event[name],str) or len(event[name])>256:
            raise InvalidEvent('invalid_'+name)
    if event['event_type'] not in ('trade', 'quote') or event['mode'] not in ('live', 'synthetic', 'replay'):
        raise InvalidEvent('unsupported_type_or_mode')
    if isinstance(event['event_ms'], bool) or not isinstance(event['event_ms'], int):
        raise InvalidEvent('invalid_timestamp')
    if not 946684800000 <= event['event_ms'] <= now_ms() + 86400000:
        raise InvalidEvent('timestamp_out_of_range')
    names = ('price', 'quantity') if event['event_type'] == 'trade' else ('bid', 'ask')
    for name in names:
        value = event.get(name)
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
            raise InvalidEvent('invalid_' + name)
        if value < 0 or (name != 'quantity' and value == 0):
            raise InvalidEvent('invalid_' + name)
    result = dict(event)
    result.setdefault('schema_version', 1)
    result.setdefault('ingested_ms', now_ms())
    result.setdefault('published_ms', now_ms())
    result.setdefault('feed_delay', 'unknown')
    for name in ('price', 'quantity', 'bid', 'ask'):
        result.setdefault(name, None)
    if result['event_type'] == 'quote':
        result['price'] = result['quantity'] = None
    return result


def finnhub_events(message, run_id):
    """Finnhub trade fields: s=symbol, p=price, t=epoch milliseconds, v=volume.

    Finnhub does not expose a unique trade ID here. The fallback includes conditions
    and all trade fields; identical legitimate trades can collide (documented).
    """
    if not isinstance(message,dict):
        raise InvalidEvent('expected_provider_object')
    if message.get('type') == 'error':
        raise InvalidEvent('provider_subscription_error')
    if message.get('type') != 'trade':
        return []
    return [dict(event_id=identity('finnhub', json.dumps(t, sort_keys=True)),
                 event_type='trade', event_ms=int(t['t']), instrument=t['s'],
                 price=t['p'], quantity=t['v'], currency='USD', source='finnhub',
                 mode='live', run_id=run_id, feed_delay='provider_entitlement_dependent')
            for t in message.get('data', [])]
