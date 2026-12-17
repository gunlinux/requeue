from unittest.mock import AsyncMock, Mock, patch

import pytest
from faststream import AckPolicy

from requeue.fstream.consumer import NatsConsumer
from requeue.fstream.models import FQueueEvent, FQueueMessage
from requeue.fstream.publisher import NatsPublisher
from requeue.sender.sender import NatsSender


class FakeBroker:
    def __init__(self) -> None:
        self.subscribers: list[dict] = []
        self.published: list[tuple] = []
        self.connect = AsyncMock()

    def subscriber(self, subject: str = "", **kwargs):
        self.subscribers.append({"subject": subject, **kwargs})

        def decorator(fn):
            return fn

        return decorator

    async def publish(self, message, subject: str = "", **kwargs) -> None:
        self.published.append((message, subject, kwargs))


def make_message() -> FQueueMessage:
    return FQueueMessage(event="mssg", data=FQueueEvent(event_type="mssg", message="hi"))


def test_nats_consumer_subscribes_with_durable_js_stream() -> None:
    broker = FakeBroker()
    with patch("requeue.fstream.consumer.FastStream") as faststream_cls:
        app = faststream_cls.return_value
        app.run = AsyncMock()
        consumer = NatsConsumer(
            broker=broker,
            worker=AsyncMock(),
            stream="TWITCH_EVENTS",
            consumer="twitch-worker",
            subject="twitch.events",
        )

    assert len(broker.subscribers) == 1
    sub = broker.subscribers[0]
    assert sub["subject"] == "twitch.events"
    assert sub["durable"] == "twitch-worker"
    assert sub["stream"].name == "TWITCH_EVENTS"
    assert sub["ack_policy"] == AckPolicy.MANUAL
    assert consumer is not None


@pytest.mark.asyncio
async def test_nats_consumer_acks_success_and_nacks_failure() -> None:
    worker = AsyncMock()
    with patch("requeue.fstream.consumer.FastStream"):
        consumer = NatsConsumer(
            broker=FakeBroker(),
            worker=worker,
            stream="TWITCH_EVENTS",
            consumer="twitch-worker",
            subject="twitch.events",
        )

    ok_msg = Mock(ack=AsyncMock(), nack=AsyncMock())
    await consumer.worker_wrapper(make_message(), ok_msg)
    ok_msg.ack.assert_awaited_once()
    ok_msg.nack.assert_not_awaited()

    worker.side_effect = RuntimeError("boom")
    bad_msg = Mock(ack=AsyncMock(), nack=AsyncMock())
    await consumer.worker_wrapper(make_message(), bad_msg)
    bad_msg.nack.assert_awaited_once()
    bad_msg.ack.assert_not_awaited()


@pytest.mark.asyncio
async def test_nats_publisher_publishes_to_subject() -> None:
    broker = FakeBroker()
    publisher = NatsPublisher(broker=broker, subject="twitch.out")
    message = make_message()

    await publisher.publish(message)

    broker.connect.assert_awaited_once()
    assert len(broker.published) == 1
    published, subject, _ = broker.published[0]
    assert published == message
    assert subject == "twitch.out"


@pytest.mark.asyncio
async def test_nats_sender_builds_fqueue_message() -> None:
    broker = FakeBroker()
    sender = NatsSender(subject_name="twitch.out", broker=broker)

    await sender.send_message("hello")

    assert len(broker.published) == 1
    message, subject, _ = broker.published[0]
    assert subject == "twitch.out"
    assert message.event == "mssg"
    assert message.data.message == "hello"
