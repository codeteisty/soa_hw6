from datetime import datetime, timedelta, timezone
from uuid import uuid4
import pytest
from warehouse.domain import DomainError, empty_state, transition


def event(kind='PRODUCT_RECEIVED', minute=0, **kwargs):
    return {'event_id': str(uuid4()), 'warehouse_id': 'WH-TEST', 'event_type': kind,
            'timestamp': (datetime(2026, 4, 1, tzinfo=timezone.utc) + timedelta(minutes=minute)).isoformat(),
            'product_id': 'SKU-001', 'zone_id': 'ZONE-A', 'quantity': 100, **kwargs}


def apply(state, kind='PRODUCT_RECEIVED', minute=0, **kwargs):
    return transition(state, event(kind, minute, **kwargs))[0]


def test_all_eight_operations_and_order_does_not_ship_twice():
    s = apply(empty_state())
    s = apply(s, 'PRODUCT_RESERVED', 1, quantity=30)
    s = apply(s, 'PRODUCT_MOVED', 2, from_zone_id='ZONE-A', to_zone_id='ZONE-B', quantity=20)
    s = apply(s, 'PRODUCT_SHIPPED', 3, quantity=10)
    assert s['inventory']['SKU-001|ZONE-A']['available'] == 40
    s = apply(s, 'ORDER_CREATED', 4, order_id='O1', items=[{'product_id': 'SKU-001', 'zone_id': 'ZONE-A', 'quantity': 15}])
    assert s['inventory']['SKU-001|ZONE-A']['reserved'] == 45
    s = apply(s, 'ORDER_COMPLETED', 5, order_id='O1')
    assert s['orders']['O1']['status'] == 'COMPLETED'
    assert s['inventory']['SKU-001|ZONE-A']['available'] == 25
    assert s['inventory']['SKU-001|ZONE-A']['reserved'] == 30
    s = apply(s, 'PRODUCT_RELEASED', 6, quantity=5)
    assert s['inventory']['SKU-001|ZONE-A']['available'] == 30
    s = apply(s, 'INVENTORY_COUNTED', 7, counted_quantity=40)
    assert s['inventory']['SKU-001|ZONE-A']['available'] == 40
    assert s['inventory']['SKU-001|ZONE-A']['reserved'] == 25
    assert s['inventory']['SKU-001|ZONE-B']['available'] == 20


def test_old_delta_is_ignored_and_equal_timestamp_is_stale():
    s = apply(empty_state())
    s = apply(s, 'PRODUCT_SHIPPED', 5, quantity=20)
    for minute in [2, 5]:
        new, status, products, orders = transition(s, event(minute=minute, quantity=50))
        assert status == 'IGNORED_STALE'
        assert new == s and not products and not orders
    assert s['inventory']['SKU-001|ZONE-A']['available'] == 80


@pytest.mark.parametrize('quantity', [-5, 0, True, 1_000_001])
def test_invalid_quantity(quantity):
    with pytest.raises(DomainError):
        apply(empty_state(), quantity=quantity)


def test_failed_multi_item_order_leaves_everything_unchanged():
    s = apply(empty_state())
    before = repr(s)
    with pytest.raises(DomainError, match='Not enough'):
        apply(s, 'ORDER_CREATED', 1, order_id='O1', items=[
            {'product_id': 'SKU-001', 'zone_id': 'ZONE-A', 'quantity': 10},
            {'product_id': 'MISSING', 'zone_id': 'ZONE-A', 'quantity': 10}])
    assert repr(s) == before


def test_cannot_release_another_orders_stock():
    s = apply(empty_state())
    s = apply(s, 'ORDER_CREATED', 1, order_id='O1', items=[{'product_id': 'SKU-001', 'zone_id': 'ZONE-A', 'quantity': 10}])
    with pytest.raises(DomainError, match='matching reservation'):
        apply(s, 'PRODUCT_RELEASED', 2, quantity=1)
    s = apply(s, 'PRODUCT_RELEASED', 2, order_id='O1', quantity=1)
    with pytest.raises(DomainError, match='not fully reserved'):
        apply(s, 'ORDER_COMPLETED', 3, order_id='O1')
    s = apply(s, 'PRODUCT_RESERVED', 3, order_id='O1', quantity=1)
    s = apply(s, 'ORDER_COMPLETED', 4, order_id='O1')
    assert s['inventory']['SKU-001|ZONE-A']['available'] == 90
    assert s['inventory']['SKU-001|ZONE-A']['reserved'] == 0


def test_capacity_counts_reserved_and_all_products():
    s = apply(empty_state(), quantity=10000)
    s = apply(s, 'PRODUCT_RESERVED', 1, quantity=10000)
    with pytest.raises(DomainError, match='capacity exceeded'):
        apply(s, minute=2, product_id='OTHER', quantity=1)


def test_supplier_and_timezone():
    s = apply(empty_state(), supplier_id='SUP-001')
    assert s['inventory']['SKU-001|ZONE-A']['supplier_id'] == 'SUP-001'
    s = apply(s, minute=1, supplier_id=None)
    assert s['inventory']['SKU-001|ZONE-A']['supplier_id'] is None
    with pytest.raises(DomainError, match='timezone'):
        apply(s, timestamp='2026-04-01T12:00:00')
