from collections.abc import Awaitable, Callable, Sequence
import logging

from faststream import FastStream, AckPolicy
from faststream.nats import JStream, NatsBroker, NatsMessage
from faststream.rabbit import RabbitBroker, RabbitQueue
from faststream.rabbit.annotations import RabbitMessage

from requeue.fstream.models import FQueueMessage


class RabbitConsumer:
    def __init__(
        self,
        queue_name: str,
        broker: RabbitBroker,
        worker: Callable[[FQueueMessage], Awaitable[None]],
        dlq_exchange: str = "dlq",
        logger: logging.Logger | None = None,
        sleep_time: float = 0.01,
        after_shutdown: Sequence["Callable"] = (),
    ) -> None:
        self.logger = logging.getLogger() if logger is None else logger
        self.dlq_exchange = dlq_exchange
        self.worker = worker
        self._app = FastStream(broker, on_shutdown=after_shutdown)
        self.sleep_time = sleep_time
        broker.subscriber(
            queue=RabbitQueue(
                queue_name,
                auto_delete=False,
                durable=True,
                arguments={
                    "x-dead-letter-exchange": dlq_exchange,
                    "x-dead-letter-routing-key": f"{queue_name}.dlq",
                },
            ),
            ack_policy=AckPolicy.MANUAL,
        )(self.worker_wrapper)

    async def worker_wrapper(self, message: FQueueMessage, msg: RabbitMessage) -> None:
        try:
            await self.worker(message)
            await msg.ack()
        except Exception as e:  # noqa: BLE001
            self.logger.warning("worker function failed with error %s", e)
            await msg.reject()

    async def consume(self, sleep_time: float | None = None):
        await self._app.run(sleep_time=sleep_time or self.sleep_time)


class NatsConsumer:
    def __init__(
        self,
        broker: NatsBroker,
        worker: Callable[[FQueueMessage], Awaitable[None]],
        stream: str,
        consumer: str,
        subject: str,
        logger: logging.Logger | None = None,
        sleep_time: float = 0.01,
        after_shutdown: Sequence["Callable"] = (),
    ) -> None:
        self.logger = logging.getLogger() if logger is None else logger
        self.worker = worker
        self._app = FastStream(broker, on_shutdown=after_shutdown)
        self.sleep_time = sleep_time
        broker.subscriber(
            subject,
            stream=JStream(stream, subjects=[subject], declare=False),
            durable=consumer,
            pull_sub=True,
            ack_policy=AckPolicy.MANUAL,
        )(self.worker_wrapper)

    async def worker_wrapper(self, message: FQueueMessage, msg: NatsMessage) -> None:
        try:
            await self.worker(message)
            await msg.ack()
        except Exception as e:  # noqa: BLE001
            self.logger.warning("worker function failed with error %s", e)
            await msg.nack()

    async def consume(self, sleep_time: float | None = None):
        await self._app.run(sleep_time=sleep_time or self.sleep_time)
