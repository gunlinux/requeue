from abc import ABC, abstractmethod
import logging

from faststream.nats import NatsBroker
from faststream.rabbit import RabbitBroker, RabbitExchange
from requeue.fstream.publisher import NatsPublisher, Publisher
from requeue.fstream.models import FQueueMessage, FQueueEvent


logger = logging.getLogger(__name__)


class SenderABC(ABC):
    @abstractmethod
    def __init__(
        self,
        exchange_name: str,
        broker: RabbitBroker | None,
        source: str = "",
    ) -> None: ...

    @abstractmethod
    async def send_message(
        self,
        message: str,
        source: str = "",
    ) -> None: ...


class Sender(SenderABC):
    def __init__(
        self,
        exchange_name: str,
        broker: RabbitBroker | None,
        source: str = "",
    ) -> None:
        self.publisher = (
            Publisher(broker=broker, exchange=RabbitExchange(exchange_name))
            if broker and exchange_name
            else None
        )
        self.source = source

    async def send_message(
        self,
        message: str,
        source: str = "",
    ) -> None:
        new_message = FQueueMessage(
            event="mssg",
            source=source or self.source,
            data=FQueueEvent(
                event_type="mssg",
                message=message,
            ),
        )
        if self.publisher:
            await self.publisher.publish(new_message)


class NatsSender(SenderABC):
    def __init__(
        self,
        subject_name: str,
        broker: NatsBroker | None,
        source: str = "",
    ) -> None:
        self.publisher = (
            NatsPublisher(broker=broker, subject=subject_name)
            if broker and subject_name
            else None
        )
        self.source = source

    async def send_message(
        self,
        message: str,
        source: str = "",
    ) -> None:
        new_message = FQueueMessage(
            event="mssg",
            source=source or self.source,
            data=FQueueEvent(
                event_type="mssg",
                message=message,
            ),
        )
        if self.publisher:
            await self.publisher.publish(new_message)
