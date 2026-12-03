import io
import json
from pathlib import Path
import struct

import httpx
from fastavro import parse_schema, schemaless_reader, schemaless_writer

from warehouse import config
from warehouse.domain import DomainError

SCHEMA_DIR = Path(__file__).resolve().parent.parent / "schemas"


class AvroCodec:
    def __init__(self):
        self.client = httpx.Client(base_url=config.REGISTRY, timeout=5)
        self.local = {v: json.loads((SCHEMA_DIR / f"warehouse-event-v{v}.avsc").read_text()) for v in (1, 2)}
        self.reader = parse_schema(self.local[2])
        self.cache = {}
        self.ids = {}

    def register(self):
        response = self.client.put(f"/config/{config.SUBJECT}", json={"compatibility": "BACKWARD"})
        response.raise_for_status()
        for version in (1, 2):
            body = {"schemaType": "AVRO", "schema": json.dumps(self.local[version])}
            if version == 2:
                response = self.client.post(f"/compatibility/subjects/{config.SUBJECT}/versions/latest", json=body)
                response.raise_for_status()
                if not response.json()["is_compatible"]:
                    raise RuntimeError("V2 is not backward compatible")
            response = self.client.post(f"/subjects/{config.SUBJECT}/versions", json=body)
            response.raise_for_status()
            self.ids[version] = response.json()["id"]

    def load_ids(self):
        for version in (1, 2):
            response = self.client.post(f"/subjects/{config.SUBJECT}", json={
                "schemaType": "AVRO", "schema": json.dumps(self.local[version]),
            })
            response.raise_for_status()
            self.ids[version] = response.json()["id"]

    def encode(self, event, version):
        if not self.ids:
            self.load_ids()
        data = io.BytesIO()
        data.write(b"\x00" + struct.pack(">I", self.ids[version]))
        schemaless_writer(data, self.local[version], event)
        return data.getvalue()

    def decode(self, raw):
        if not raw or len(raw) < 5 or raw[0] != 0:
            raise DomainError("Invalid Confluent Avro frame", "SCHEMA_ERROR")
        schema_id = struct.unpack(">I", raw[1:5])[0]
        if schema_id not in self.cache:
            response = self.client.get(f"/schemas/ids/{schema_id}")
            if response.status_code == 404:
                raise DomainError(f"Unknown schema id {schema_id}", "SCHEMA_ERROR")
            response.raise_for_status()
            try:
                schema = json.loads(response.json()["schema"])
                if not isinstance(schema, dict) or schema.get("type") != "record":
                    raise ValueError("Expected an Avro record")
                self.cache[schema_id] = (parse_schema(schema),
                                         2 if any(f["name"] == "supplier_id" for f in schema["fields"]) else 1)
            except (ValueError, KeyError, TypeError) as exc:
                raise DomainError(f"Unsupported writer schema: {exc}", "SCHEMA_ERROR") from exc
        writer, version = self.cache[schema_id]
        try:
            stream = io.BytesIO(raw[5:])
            event = schemaless_reader(stream, writer, self.reader)
            if stream.read():
                raise ValueError("Unexpected trailing bytes")
        except Exception as exc:
            raise DomainError(f"Cannot decode Avro: {exc}", "SCHEMA_ERROR") from exc
        # Explicit version handling: V1 has no supplier field in writer schema.
        if version == 1:
            event["supplier_id"] = None
        event["_schema_version"] = version
        event["_schema_id"] = schema_id
        return event
