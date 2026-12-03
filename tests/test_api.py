from types import SimpleNamespace
import pytest
from fastapi.testclient import TestClient
from warehouse import api


@pytest.mark.parametrize('version', [1, 2])
def test_swagger_query_selects_avro_version(monkeypatch, version):
    seen = []
    def encode(event, selected):
        seen.append(selected)
        return b'avro'
    monkeypatch.setattr(api, 'codec', SimpleNamespace(encode=encode, ids={1: 101, 2: 102}))
    monkeypatch.setattr(api, 'publish', lambda *args: {'topic': 'warehouse-events', 'partition': 0, 'offset': 42})
    client = TestClient(api.app)
    response = client.post('/events', params={'schema_version': version}, json={
        'event_type': 'PRODUCT_RECEIVED', 'product_id': 'P', 'zone_id': 'ZONE-A', 'quantity': 1})
    assert response.status_code == 202, response.text
    assert seen == [version]
    assert response.json()['schema_id'] == 100 + version


def test_unsupported_version_rejected_before_publication():
    response = TestClient(api.app).post('/events?schema_version=3', json={
        'event_type': 'PRODUCT_RECEIVED', 'product_id': 'P', 'zone_id': 'ZONE-A', 'quantity': 1})
    assert response.status_code == 422
