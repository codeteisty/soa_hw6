"""Pure warehouse transitions. Infrastructure and Kafka commits live elsewhere."""

from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
from uuid import UUID

from warehouse.config import DEFAULT_ZONES

EVENT_TYPES = {
    "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
    "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED",
}


class DomainError(ValueError):
    def __init__(self, message, code="VALIDATION_ERROR"):
        super().__init__(message)
        self.code = code


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def fingerprint(event):
    return hashlib.sha256(canonical({k: v for k, v in event.items() if not k.startswith("_")}).encode()).hexdigest()


def instant(value):
    try:
        dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            raise ValueError("timestamp must include timezone")
        return dt.astimezone(timezone.utc)
    except (ValueError, TypeError, AttributeError) as exc:
        raise DomainError("timestamp must be ISO 8601 with timezone") from exc


def empty_state():
    return {"inventory": {}, "orders": {}, "watermarks": {}}


def validate_id(value, name):
    if not isinstance(value, str) or not 1 <= len(value) <= 80 or "|" in value:
        raise DomainError(f"{name}: expected 1..80 characters without |")
    return value


def positive(value, name="quantity", allow_zero=False):
    if type(value) is not int or value < (0 if allow_zero else 1) or value > 1_000_000:
        raise DomainError(f"Invalid {name}: {value}; expected {'nonnegative' if allow_zero else 'positive'} integer")
    return value


def validate(event):
    try:
        UUID(event["event_id"])
    except (ValueError, KeyError, TypeError, AttributeError) as exc:
        raise DomainError("event_id must be UUID") from exc
    validate_id(event.get("warehouse_id"), "warehouse_id")
    when = instant(event.get("timestamp"))
    kind = event.get("event_type")
    if kind not in EVENT_TYPES:
        raise DomainError(f"Unknown event_type: {kind}")
    if kind.startswith("ORDER_"):
        validate_id(event.get("order_id"), "order_id")
        if kind == "ORDER_CREATED":
            items = event.get("items", [])
            if not 1 <= len(items) <= 20:
                raise DomainError("Order must contain 1..20 items")
            seen = set()
            for item in items:
                validate_id(item.get("product_id"), "product_id")
                zone(item.get("zone_id"))
                positive(item.get("quantity"))
                key = (item["product_id"], item["zone_id"])
                if key in seen:
                    raise DomainError("Duplicate product/zone in order")
                seen.add(key)
    else:
        validate_id(event.get("product_id"), "product_id")
        if kind == "PRODUCT_MOVED":
            zone(event.get("from_zone_id"))
            zone(event.get("to_zone_id"))
            if event["from_zone_id"] == event["to_zone_id"]:
                raise DomainError("Source and target zones must differ")
        else:
            zone(event.get("zone_id"))
        if kind == "INVENTORY_COUNTED":
            positive(event.get("counted_quantity"), "counted_quantity", allow_zero=True)
        else:
            positive(event.get("quantity"))
        if event.get("order_id") is not None:
            validate_id(event["order_id"], "order_id")
    return when


def zone(zone_id):
    if zone_id not in DEFAULT_ZONES:
        raise DomainError(f"Unknown zone: {zone_id}")


def inventory_key(product, zone_id):
    return product + "|" + zone_id


def row(state, product, zone_id):
    key = inventory_key(product, zone_id)
    return state["inventory"].setdefault(key, {
        "product_id": product, "zone_id": zone_id, "available": 0,
        "reserved": 0, "loose_reserved": 0, "supplier_id": None,
    })


def take_available(item, quantity):
    if item["available"] < quantity:
        raise DomainError("Not enough available stock", "INSUFFICIENT_STOCK")
    item["available"] -= quantity


def transition(current, event):
    """Returns a new state, result and touched products/orders. Never modifies current."""
    when = validate(event)
    kind = event["event_type"]
    order_id = event.get("order_id")
    if kind == "ORDER_CREATED":
        products = {item["product_id"] for item in event["items"]}
    elif kind == "ORDER_COMPLETED":
        existing = current["orders"].get(order_id)
        if existing is None:
            raise DomainError("Order not found", "ORDER_NOT_FOUND")
        products = {item["product_id"] for item in existing["items"]}
    else:
        products = {event["product_id"]}
    marks = ["product:" + product for product in products]
    if order_id:
        marks.append("order:" + order_id)
    if any(key in current["watermarks"] and when <= instant(current["watermarks"][key]) for key in marks):
        return deepcopy(current), "IGNORED_STALE", set(), set()

    state = deepcopy(current)
    quantity = event.get("quantity")
    orders = set()
    if kind == "ORDER_CREATED":
        if order_id in state["orders"]:
            raise DomainError("Order already exists", "ORDER_EXISTS")
        order = {"order_id": order_id, "status": "CREATED", "items": deepcopy(event["items"]), "holds": {}}
        for item in order["items"]:
            inv = row(state, item["product_id"], item["zone_id"])
            take_available(inv, item["quantity"])
            inv["reserved"] += item["quantity"]
            order["holds"][inventory_key(item["product_id"], item["zone_id"])] = item["quantity"]
        state["orders"][order_id] = order
        orders.add(order_id)
    elif kind == "ORDER_COMPLETED":
        order = state["orders"][order_id]
        if order["status"] != "CREATED":
            raise DomainError("Order already completed", "ORDER_COMPLETED")
        for item in order["items"]:
            key = inventory_key(item["product_id"], item["zone_id"])
            if order["holds"].get(key, 0) != item["quantity"]:
                raise DomainError("Order is not fully reserved", "ORDER_NOT_RESERVED")
            row(state, item["product_id"], item["zone_id"])["reserved"] -= item["quantity"]
            order["holds"][key] = 0
        order["status"] = "COMPLETED"
        orders.add(order_id)
    elif kind == "PRODUCT_MOVED":
        source = row(state, event["product_id"], event["from_zone_id"])
        dest = row(state, event["product_id"], event["to_zone_id"])
        take_available(source, quantity)
        dest["available"] += quantity
    else:
        inv = row(state, event["product_id"], event["zone_id"])
        if kind == "PRODUCT_RECEIVED":
            inv["available"] += quantity
            inv["supplier_id"] = event.get("supplier_id")
        elif kind == "PRODUCT_SHIPPED":
            take_available(inv, quantity)
        elif kind == "INVENTORY_COUNTED":
            inv["available"] = event["counted_quantity"]
        elif kind in {"PRODUCT_RESERVED", "PRODUCT_RELEASED"}:
            order = None
            key = inventory_key(event["product_id"], event["zone_id"])
            if order_id:
                order = state["orders"].get(order_id)
                if not order or order["status"] != "CREATED":
                    raise DomainError("Active order not found", "ORDER_NOT_FOUND")
                expected = next((i["quantity"] for i in order["items"]
                                 if inventory_key(i["product_id"], i["zone_id"]) == key), 0)
                if not expected:
                    raise DomainError("Product/zone not in order")
                orders.add(order_id)
            held = order["holds"].get(key, 0) if order else inv["loose_reserved"]
            if kind == "PRODUCT_RESERVED":
                if order and held + quantity > expected:
                    raise DomainError("Reservation exceeds order quantity")
                take_available(inv, quantity)
                inv["reserved"] += quantity
                held += quantity
            else:
                if held < quantity:
                    raise DomainError("Not enough matching reservation", "INSUFFICIENT_RESERVATION")
                inv["reserved"] -= quantity
                inv["available"] += quantity
                held -= quantity
            if order:
                order["holds"][key] = held
            else:
                inv["loose_reserved"] = held

    for zone_id, capacity in DEFAULT_ZONES.items():
        occupied = sum(i["available"] + i["reserved"] for i in state["inventory"].values()
                       if i["zone_id"] == zone_id)
        if occupied > capacity:
            raise DomainError(f"Zone {zone_id} capacity exceeded: {occupied} > {capacity}", "ZONE_FULL")
    for key in marks:
        state["watermarks"][key] = when.isoformat()
    return state, "APPLIED", products, orders
