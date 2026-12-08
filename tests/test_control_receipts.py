import asyncio
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock

from measurement_plane.protocols.NATS.nats_client import NATSClient
from measurement_plane.agent import Agent
from measurement_plane.base_capability import BaseCapability
from measurement_plane.messaging.message_format import Ids


class ControlReceiptTests(unittest.IsolatedAsyncioTestCase):
    async def test_large_publish_cannot_consume_a_new_stop_cancellation(self):
        client = NATSClient()
        publishing = asyncio.Event()
        async def swallowing_publish(subject, body):
            publishing.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                pass  # Reproduce nats-py's buffer-flush behavior.
        client.nc = SimpleNamespace(is_connected=True, publish=swallowing_publish)
        task = asyncio.create_task(client.publish('data', 'large payload'))
        await publishing.wait()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0)
        self.assertFalse(client._pending_publications)

    async def test_publish_errors_propagate_and_do_not_leak_publications(self):
        client = NATSClient()
        client.nc = SimpleNamespace(is_connected=True, publish=AsyncMock(side_effect=RuntimeError('offline')))
        with self.assertRaisesRegex(RuntimeError,'offline'):
            await client.publish('data','payload')
        self.assertFalse(client._pending_publications)

    async def test_cleanup_can_publish_eof_after_cancellation_was_already_caught(self):
        client = NATSClient()
        client.nc = SimpleNamespace(is_connected=True, publish=AsyncMock())
        started = asyncio.Event()
        async def operation():
            try:
                started.set()
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                await client.publish('data', 'EOF')
        task = asyncio.create_task(operation())
        await started.wait()
        task.cancel()
        await task
        client.nc.publish.assert_awaited_once_with('data', b'EOF')

    async def test_failed_agent_stop_retries_cleanup_without_restarting_acquisition(self):
        cleanup = AsyncMock(side_effect=[RuntimeError('detector unavailable'), None])
        started = asyncio.Event()
        class StreamCapability(BaseCapability):
            def __init__(self):
                super().__init__('test')
            async def async_stream(self, parameters, queue):
                async def producer():
                    try:
                        started.set()
                        await asyncio.Event().wait()
                    finally:
                        await cleanup()
                task = asyncio.create_task(producer())
                task.retry_cleanup = cleanup
                return task
        agent = Agent('nats://unused:4222', '/test')
        agent.broker_client = SimpleNamespace(publish=AsyncMock())
        agent.register_capability(StreamCapability())
        specification = {'endpoint':'/test', 'capabilityName':'test', 'specification':'test',
                         'parameters':{}, 'schedule':'now||', 'executionMode':'infinite_stream',
                         'nonce':'run-1', 'timestamp':'2026-12-07 22:00:00'}
        await agent.handle_messages('/test.specifications', 'start-reply', json.dumps(specification))
        await started.wait()
        measurement_id = Ids.calculate_measurement_id(specification)
        interrupt = {**specification, 'interrupt':specification['specification']}
        del interrupt['specification']
        await agent.handle_messages('/test.specifications', 'stop-1', json.dumps(interrupt))
        self.assertIn(measurement_id, agent.running_measurements)
        self.assertTrue(agent.running_measurements[measurement_id]['task'].done())
        replies = {subject:json.loads(body) for (subject,body),_ in agent.broker_client.publish.call_args_list}
        self.assertFalse(replies['stop-1']['interruptConfirmed'])
        self.assertEqual(replies['stop-1']['status'], 'stop_failed')
        self.assertNotIn('EOF_results', [json.loads(body).get('resultValues',[None])[0]
                         for (_,body),_ in agent.broker_client.publish.call_args_list])
        await agent.handle_messages('/test.specifications', 'stop-2', json.dumps(interrupt))
        self.assertNotIn(measurement_id, agent.running_measurements)
        self.assertNotIn(measurement_id, agent.measurements_queues)
        self.assertEqual(cleanup.await_count, 2)
        replies = {subject:json.loads(body) for (subject,body),_ in agent.broker_client.publish.call_args_list}
        self.assertTrue(replies['stop-2']['interruptConfirmed'])
        self.assertEqual(replies['stop-2']['status'], 'interrupted')
        await agent.handle_messages('/test.specifications', 'stop-3', json.dumps(interrupt))
        replies = {subject:json.loads(body) for (subject,body),_ in agent.broker_client.publish.call_args_list}
        self.assertEqual(replies['stop-3']['status'], 'already_stopped')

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
