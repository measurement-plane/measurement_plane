import asyncio
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from measurement_plane.protocols.NATS.nats_client import NATSClient


class ControlReceiptTests(unittest.IsolatedAsyncioTestCase):
    async def test_request_waits_for_receipt_callback_before_returning(self):
        client = NATSClient()
        handlers = {}
        entered, release = asyncio.Event(), asyncio.Event()
        tasks = []
        async def subscribe(subject, callback):
            handlers[subject] = callback
            return 1
        async def publish(subject, body, reply):
            tasks.append(asyncio.create_task(handlers[reply](reply, "", "confirmed")))
        client.nc = SimpleNamespace(is_connected=True, publish=publish)
        client.subscribe = subscribe
        client.unsubscribe = AsyncMock()
        async def receipt(*args):
            entered.set()
            await release.wait()
        task = asyncio.create_task(client.send_message_with_reply_to("stop", "{}", receipt))
        await entered.wait()
        await asyncio.sleep(0)
        self.assertFalse(task.done())
        release.set()
        await task
        await asyncio.gather(*tasks)
        client.unsubscribe.assert_awaited_once_with(1)

    async def test_publish_failure_also_removes_temporary_subscription(self):
        client = NATSClient()
        client.nc = SimpleNamespace(is_connected=True, publish=AsyncMock(side_effect=RuntimeError("offline")))
        client.subscribe = AsyncMock(return_value=7)
        client.unsubscribe = AsyncMock()
        with self.assertRaisesRegex(RuntimeError, "offline"):
            await client.send_message_with_reply_to("stop", "{}", AsyncMock())
        client.unsubscribe.assert_awaited_once_with(7)
