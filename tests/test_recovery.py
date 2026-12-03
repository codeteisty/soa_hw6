from copy import deepcopy
import json
import pytest
from warehouse.domain import canonical, empty_state
from warehouse.engine import Processor
from test_domain import event


class MemoryStore:
    """Fault injection at the durable boundaries, not a Cassandra substitute."""
    def __init__(self):
        self.record = {'partition_id': 0, 'revision': -1, 'state': canonical(empty_state()), 'pending_token': None}
        self.markers = {}
        self.projection = None
        self.fail_after_batch = False
        self.writes = 0

    def checkpoint(self, warehouse, partition):
        return deepcopy(self.record)

    def processed(self, warehouse, event_id):
        return self.markers.get(event_id)

    def claim(self, warehouse, revision, token, plan):
        if self.record['revision'] != revision or self.record['pending_token']:
            return False
        self.record.update(pending_token=token, pending=canonical(plan))
        return True

    def apply_batch(self, plan):
        self.writes += 1
        self.projection = deepcopy(plan['state'])
        if plan['mark_processed']:
            self.markers[plan['event_id']] = {'payload_hash': plan['hash'], 'status': plan['status']}
        if self.fail_after_batch:
            self.fail_after_batch = False
            raise TimeoutError('Crash after DB applied BATCH, before checkpoint/commit')

    def finish(self, warehouse, token, plan):
        self.record.update(state=canonical(plan['state']), revision=plan['offset'], pending_token=None, pending=None)
        return True


def metadata(offset):
    return {'topic': 'warehouse-events', 'partition': 0, 'offset': offset, 'timestamp_ms': 1775000000000, 'key': 'WH-TEST'}


def test_recovery_after_uncertain_batch_and_before_kafka_commit():
    store = MemoryStore()
    e = event(quantity=50)
    first = Processor(store, lambda x: None)
    store.fail_after_batch = True
    with pytest.raises(TimeoutError):
        first.process(e, metadata(0), b'avro')
    assert store.record['pending_token'] is not None
    restarted = Processor(store, lambda x: None)
    assert restarted.process(e, metadata(0), b'avro')[0] == 'REPLAY'
    assert store.projection['inventory']['SKU-001|ZONE-A']['available'] == 50
    assert restarted.process(e, metadata(0), b'avro')[0] == 'REPLAY'
    assert store.writes == 2  # uncertain BATCH + identical absolute retry
    assert restarted.process(e, metadata(1), b'avro')[0] == 'DUPLICATE'
    assert json.loads(store.record['state'])['inventory']['SKU-001|ZONE-A']['available'] == 50


def test_conflicting_event_id_goes_to_dlq_without_overwriting_marker():
    store, dead = MemoryStore(), []
    p = Processor(store, dead.append)
    e = event(quantity=50)
    p.process(e, metadata(0), b'avro')
    marker = deepcopy(store.markers[e['event_id']])
    assert p.process({**e, 'quantity': 60}, metadata(1), b'avro2')[0] == 'DLQ'
    assert dead[0]['error_code'] == 'EVENT_ID_CONFLICT'
    assert store.markers[e['event_id']] == marker
    assert store.projection['inventory']['SKU-001|ZONE-A']['available'] == 50


def test_dlq_failure_keeps_pending_and_does_not_write_marker():
    store = MemoryStore()
    def failed_send(value):
        raise TimeoutError('Kafka unavailable')
    e = event(quantity=-5)
    with pytest.raises(TimeoutError):
        Processor(store, failed_send).process(e, metadata(0), b'bad')
    assert store.writes == 0 and not store.markers
    dead = []
    Processor(store, dead.append).process(e, metadata(0), b'bad')
    assert len(dead) == 1 and dead[0]['original_event'] == e
    assert store.markers[e['event_id']]['status'] == 'DLQ'
