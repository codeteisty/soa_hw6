import pytest
from fastavro import parse_schema
from warehouse.avro import AvroCodec
from warehouse.domain import DomainError
from test_domain import event


@pytest.mark.parametrize('version', [1, 2])
def test_versions_use_real_avro_wire_format_and_reader_defaults(version):
    codec = AvroCodec()
    codec.ids = {1: 101, 2: 102}
    codec.cache = {101: (parse_schema(codec.local[1]), 1), 102: (parse_schema(codec.local[2]), 2)}
    e = event(supplier_id='SUP-001')
    raw = codec.encode(e, version)
    assert raw[0] == 0
    decoded = codec.decode(raw)
    assert decoded['quantity'] == 100
    assert decoded['_schema_version'] == version
    assert decoded['supplier_id'] == ('SUP-001' if version == 2 else None)
    with pytest.raises(DomainError, match='trailing bytes'):
        codec.decode(raw + b'x')
    codec.client.close()


def test_invalid_avro_frame():
    codec = AvroCodec()
    with pytest.raises(DomainError, match='frame'):
        codec.decode(b'invalid')
    codec.client.close()
