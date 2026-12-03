"""Rerunnable API scenarios. Run inside WMS: python scripts/e2e.py."""
from datetime import datetime, timezone
import os
import time
from uuid import uuid4
import httpx

BASE = os.getenv('WMS_URL', 'http://localhost:8000')
client = httpx.Client(base_url=BASE, timeout=30)
WAREHOUSE = 'E2E-' + uuid4().hex[:8]


def get(path, **params):
    for _ in range(60):
        r = client.get(path, params={'warehouse_id': WAREHOUSE, **params})
        if r.status_code != 503:
            r.raise_for_status()
            return r.json()
        time.sleep(.2)
    raise AssertionError(f'No stable response: {path}')


def send(kind='PRODUCT_RECEIVED', product='SKU-001', expected='APPLIED', version=2, **fields):
    value = {'warehouse_id': WAREHOUSE, 'event_type': kind, 'product_id': product,
             'zone_id': 'ZONE-A', 'quantity': 100, **fields}
    r = client.post('/events', params={'schema_version': version}, json=value)
    r.raise_for_status()
    accepted = r.json()
    for _ in range(200):
        status = client.get('/events/' + accepted['event_id'], params={'warehouse_id': WAREHOUSE})
        if status.status_code == 200:
            assert status.json()['status'] == expected, status.text
            return accepted
        time.sleep(.1)
    raise AssertionError(f'Consumer did not process {accepted}')


def inventory(product='SKU-001', zone='ZONE-A'):
    return get(f'/inventory/products/{product}/zones/{zone}')


def wait_lag_zero():
    for _ in range(200):
        if sum(x['lag'] for x in get('/diagnostics/lag')) == 0:
            return
        time.sleep(.1)
    raise AssertionError('Lag did not reach zero')


def run():
    send()
    assert inventory()['available_quantity'] == 100
    send('PRODUCT_RESERVED', quantity=30)
    assert inventory()['reserved_quantity'] == 30
    send('PRODUCT_MOVED', from_zone_id='ZONE-A', to_zone_id='ZONE-B', quantity=20)
    assert inventory(zone='ZONE-B')['available_quantity'] == 20
    send('PRODUCT_SHIPPED', quantity=10)
    assert inventory()['available_quantity'] == 40
    send('ORDER_CREATED', order_id='ORD-001', items=[{'product_id': 'SKU-001', 'zone_id': 'ZONE-A', 'quantity': 15}])
    assert inventory()['reserved_quantity'] == 45
    send('ORDER_COMPLETED', order_id='ORD-001')
    assert inventory()['available_quantity'] == 25
    assert inventory()['reserved_quantity'] == 30
    assert get('/orders/ORD-001')['status'] == 'COMPLETED'
    send('PRODUCT_RELEASED', quantity=5)
    send('INVENTORY_COUNTED', counted_quantity=40)
    assert inventory()['available_quantity'] == 40
    assert inventory()['reserved_quantity'] == 25
    print('PASS all eight event types and order accounting', flush=True)

    original = send(product='SKU-002', quantity=50)
    r = client.post('/events', json=original['event'])
    r.raise_for_status()
    wait_lag_zero()
    assert inventory('SKU-002')['available_quantity'] == 50
    history = get('/history', limit=200)
    assert any(h['event_id'] == original['event_id'] and h['status'] == 'DUPLICATE' for h in history)
    print('PASS event_id duplicate', flush=True)

    send(product='SKU-003')
    views = get('/inventory/products/SKU-003')
    assert views['total']['total_available'] == 100
    assert views['zones'][0]['available_quantity'] == 100
    assert next(x for x in get('/inventory/zones/ZONE-A') if x['product_id'] == 'SKU-003')['available_quantity'] == 100
    print('PASS three Cassandra projections', flush=True)

    send(product='SKU-004', timestamp='2026-04-01T12:00:00Z')
    send('PRODUCT_SHIPPED', product='SKU-004', quantity=20, timestamp='2026-04-01T12:05:00Z')
    send(product='SKU-004', quantity=50, timestamp='2026-04-01T12:02:00Z', expected='IGNORED_STALE')
    assert inventory('SKU-004')['available_quantity'] == 80
    print('PASS out-of-order event', flush=True)

    invalid = send('PRODUCT_SHIPPED', quantity=-5, expected='DLQ')
    dead = get('/dlq', limit=100)
    item = next(d for d in dead if d['original_event']['event_id'] == invalid['event_id'])
    assert item['error_code'] == 'VALIDATION_ERROR' and item['original_event']['quantity'] == -5
    assert item['original_bytes_base64'] and item['kafka_metadata']['offset'] == invalid['offset']
    send(product='AFTER-DLQ', quantity=1)
    print('PASS DLQ and continuation', flush=True)

    send(product='SKU-V1', version=1)
    send(product='SKU-V2', version=2, supplier_id='SUP-001')
    send(product='SKU-V1-LATE', version=1)
    assert inventory('SKU-V1')['supplier_id'] is None
    assert inventory('SKU-V2')['supplier_id'] == 'SUP-001'
    assert inventory('SKU-V1-LATE')['supplier_id'] is None
    registry = get('/schemas')
    assert len(registry['versions']) == 2
    print('PASS mixed V1/V2 and Schema Registry', flush=True)

    # Same UUID with different contents must not modify the original deduplication marker.
    conflict = {**original['event'], 'quantity': 999}
    client.post('/events', json=conflict).raise_for_status()
    wait_lag_zero()
    assert inventory('SKU-002')['available_quantity'] == 50
    assert any(d['error_code'] == 'EVENT_ID_CONFLICT' and d['original_event']['event_id'] == original['event_id']
               for d in get('/dlq', limit=100))
    print('PASS conflicting event_id', flush=True)
    print(f'Completed {WAREHOUSE} at {datetime.now(timezone.utc).isoformat()}', flush=True)


if __name__ == '__main__':
    run()
