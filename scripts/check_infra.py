"""Explicit infrastructure test: stops HW6 containers and restores them in finally.
Run from the project directory on the host: python3 scripts/check_infra.py.
Uses only the Python standard library and Docker CLI.
"""
import json
from pathlib import Path
import subprocess
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import uuid4

ROOT = Path(__file__).resolve().parent.parent
WH = 'INFRA-' + uuid4().hex[:8]


def docker(*args):
    return subprocess.check_output(['docker', *args], cwd=ROOT, text=True, stderr=subprocess.STDOUT)


def http(path, data=None, port=8006, params=None):
    url = f'http://127.0.0.1:{port}{path}'
    if params:
        url += '?' + urlencode(params)
    request = Request(url, data=json.dumps(data).encode() if data is not None else None,
                      headers={'Content-Type': 'application/json'})
    try:
        with urlopen(request, timeout=15) as response:
            raw = response.read().decode()
            try:
                value = json.loads(raw)
            except ValueError:
                value = raw
            return response.status, value
    except HTTPError as exc:
        return exc.code, exc.read().decode()


def until(check, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            value = check()
            if value:
                return value
        except (URLError, TimeoutError, OSError):
            pass
        time.sleep(2)
    raise AssertionError('Condition not reached before timeout')


def send(kind, product, quantity):
    code, value = http('/events', {'warehouse_id': WH, 'event_type': kind,
                                   'product_id': product, 'zone_id': 'ZONE-A', 'quantity': quantity})
    assert code == 202, (code, value)
    return value


def applied(value):
    until(lambda: http('/events/' + value['event_id'], params={'warehouse_id': WH})[0] == 200)
    code, status = http('/events/' + value['event_id'], params={'warehouse_id': WH})
    assert code == 200 and status['status'] == 'APPLIED', status


def stock(product):
    code, value = http(f'/inventory/products/{product}/zones/ZONE-A', params={'warehouse_id': WH})
    assert code == 200, value
    return value['available_quantity']


def lag():
    code, values = http('/diagnostics/lag')
    assert code == 200, values
    return sum(v['lag'] for v in values)


def nodes_up():
    return sum(line.startswith('UN ') for line in docker('exec', 'cassandra-1', 'nodetool', 'status').splitlines()) == 3


def main():
    until(lambda: http('/health')[0] == 200 and http('/health', port=8007)[0] == 200)
    until(nodes_up)
    print('PASS three Cassandra nodes UN', flush=True)
    applied(send('PRODUCT_RECEIVED', 'SKU-006', 200))
    try:
        docker('stop', 'cassandra-2')
        until(lambda: http('/diagnostics/consistency', params={'level': 'ALL'})[0] == 503)
        applied(send('PRODUCT_SHIPPED', 'SKU-006', 50))
        assert stock('SKU-006') == 150
        for level in ['ONE', 'QUORUM']:
            assert http('/diagnostics/consistency', params={'level': level})[0] == 200
        assert http('/health', port=8007)[0] == 200
        print('PASS one node down: available=150, ONE/QUORUM=200, ALL=503', flush=True)
    finally:
        docker('start', 'cassandra-2')
    until(nodes_up)

    until(lambda: lag() == 0)
    try:
        docker('compose', 'stop', 'consumer')
        code, batch = http('/demo/burst', {}, params={'count': 20, 'warehouse_id': WH + '-LAG'})
        assert code == 202, batch
        until(lambda: lag() >= 20)
        def alert_firing():
            code, value = http('/api/v1/alerts', port=9096)
            return code == 200 and any(a['labels']['alertname'] == 'WarehouseConsumerLag' and a['state'] == 'firing'
                                      for a in value['data']['alerts'])
        until(alert_firing, timeout=90)
        print('PASS stopped consumer: lag>=20, WarehouseConsumerLag firing', flush=True)
    finally:
        docker('compose', 'start', 'consumer')
    until(lambda: http('/health', port=8007)[0] == 200 and lag() == 0)
    assert stock('SKU-006') == 150
    print('PASS consumer restart: lag=0, previous stock preserved', flush=True)

    try:
        docker('stop', 'cassandra-2', 'cassandra-3')
        value = send('PRODUCT_RECEIVED', 'QUORUM-LOSS', 7)
        until(lambda: http('/health', port=8007)[0] == 503)
        until(lambda: lag() >= 1)
        time.sleep(3)
        rows = http('/diagnostics/lag')[1]
        row = next(r for r in rows if r['partition'] == value['partition'])
        assert row['committed'] <= value['offset'], row
        code, text = http('/metrics', port=8007)
        assert code == 200
        metric = next(line for line in text.splitlines() if line.startswith('cassandra_write_errors_total '))
        assert float(metric.split()[1]) > 0
        print('PASS quorum loss: health=503, offset not committed, write-error metric increased', flush=True)
    finally:
        docker('start', 'cassandra-2', 'cassandra-3')
    until(nodes_up)
    applied(value)
    until(lambda: lag() == 0)
    assert stock('QUORUM-LOSS') == 7
    print('PASS quorum recovery: retained event applied once', flush=True)
    print(f'Infrastructure scenarios completed: {WH}', flush=True)


if __name__ == '__main__':
    main()
