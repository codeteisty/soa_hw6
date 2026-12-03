from confluent_kafka import KafkaException
from warehouse import consumer


class Client:
    def __init__(self, fail=False):
        self.fail = fail
        self.closed = False
        self.commits = []

    def commit(self, **kwargs):
        self.commits.append(kwargs)
        if self.fail:
            raise KafkaException('Lost group membership')

    def close(self):
        self.closed = True


def test_commit_is_synchronous_and_for_one_processed_message():
    client, message = Client(), object()
    returned, committed = consumer.commit_or_rejoin(client, message)
    assert committed and returned is client
    assert client.commits == [{'message': message, 'asynchronous': False}]
    assert not client.closed


def test_commit_failure_rejoins_instead_of_retrying_expired_membership_forever(monkeypatch):
    expired, replacement = Client(fail=True), Client()
    monkeypatch.setattr(consumer, 'new_consumer', lambda: replacement)
    returned, committed = consumer.commit_or_rejoin(expired, object())
    assert expired.closed and not committed
    assert returned is replacement
    assert not replacement.commits
