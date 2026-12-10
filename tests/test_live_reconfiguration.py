import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from measurement_plane.measurement_plane_client.mp_client import Measurement

CAP = {'capability': 'test', 'capabilityName': 'test', 'endpoint': '/test',
       'parameters_schema': {'type': 'object', 'required': ['rate'],
                             'properties': {'rate': {'type': 'number', 'minimum': 1}}},
       'metadata': {'supportedExecutionModes': ['infinite_stream', 'one_shot']}}


class LiveMeasurementTests(unittest.IsolatedAsyncioTestCase):
    def setup_measurement(self):
        self.results, self.events, self.completed = [], [], []
        self.runs = []
        async def send(run):
            self.runs.append(run)
            run.active = True
        self.client = SimpleNamespace(broker_url='nats://unused', send_measurement=send,
                                      broker_client=SimpleNamespace(unsubscribe=AsyncMock()))
        measurement = Measurement(CAP, self.client)
        measurement.configure('now', {'rate': 1}, self.results.append, stream_results=True,
                              completion_callback=lambda: self.completed.append(True), lifecycle_callback=self.events.append)
        measurement.active = True
        return measurement

    def stop_run(self, run, confirmed=True, status='interrupted'):
        async def interrupt():
            run.last_interrupt_status = status
            if confirmed:
                run.active = False
                run.config['completion_callback']()
            return confirmed
        run.interrupt = AsyncMock(side_effect=interrupt)

    async def test_changed_parameters_keep_handle_callbacks_and_version(self):
        measurement = self.setup_measurement()
        old = measurement._run
        self.stop_run(old)
        old.config['result_callback']({'before': True})
        self.assertTrue(await measurement.reconfigure({'rate': 2}))
        new = measurement._run
        self.assertIsNot(new, old)
        new.config['result_callback']({'after': True})
        old.config['result_callback']({'late': True})
        old.config['completion_callback']()
        old.config['lifecycle_callback']({'lifecycleState': 'interrupted'})
        self.assertEqual(self.results, [{'before': True}, {'after': True}])
        self.assertFalse(self.completed)
        self.assertEqual(measurement.configuration_version, 2)
        self.assertEqual(measurement.specification_message['parameters'], {'rate': 2})
        self.assertNotEqual(new.specification_message['nonce'], old.specification_message['nonce'])
        self.stop_run(new)
        self.assertTrue(await measurement.interrupt())
        self.assertEqual(len(self.completed), 1)

    async def test_invalid_changes_never_interrupt_old_acquisition(self):
        measurement = self.setup_measurement()
        old = measurement._run
        self.stop_run(old)
        for kwargs in ({'parameters': {'rate': 0}}, {'parameters': {'rate': 2}, 'schedule': 'now||redirect'},
                       {'parameters': {'rate': 2}, 'execution_mode': 'unsupported'}):
            with self.assertRaises(ValueError):
                await measurement.reconfigure(**kwargs)
        old.interrupt.assert_not_awaited()
        self.assertTrue(measurement.active)
        self.assertEqual(measurement.configuration_version, 1)

    async def test_failed_cleanup_keeps_original_for_retry(self):
        measurement = self.setup_measurement()
        old = measurement._run
        self.stop_run(old, False, 'stop_failed')
        with self.assertRaisesRegex(RuntimeError, 'cleanup'):
            await measurement.reconfigure({'rate': 2})
        self.assertIs(measurement._run, old)
        self.assertFalse(self.runs)
        self.stop_run(old)
        self.assertTrue(await measurement.interrupt())

    async def test_shared_specification_only_detaches_this_client(self):
        measurement = self.setup_measurement()
        old = measurement._run
        self.stop_run(old, False, 'measurement_still_running')
        old.result_subscription = 'our-subscription'
        await measurement.reconfigure({'rate': 2})
        self.client.broker_client.unsubscribe.assert_awaited_once_with('our-subscription')
        self.assertEqual(measurement.specification_message['parameters'], {'rate': 2})

    async def test_stop_during_handover_does_not_start_replacement(self):
        measurement = self.setup_measurement()
        entered, release = asyncio.Event(), asyncio.Event()
        async def interrupt():
            entered.set()
            await release.wait()
            measurement._run.active = False
            return True
        measurement._run.interrupt = interrupt
        changing = asyncio.create_task(measurement.reconfigure({'rate': 2}))
        await entered.wait()
        stopping = asyncio.create_task(measurement.interrupt())
        await asyncio.sleep(0)
        release.set()
        self.assertFalse(await changing)
        self.assertTrue(await stopping)
        self.assertFalse(self.runs)
        self.assertEqual(measurement.configuration_version, 1)

    async def test_concurrent_changes_are_serialized(self):
        measurement = self.setup_measurement()
        self.stop_run(measurement._run)
        async def send(run):
            self.runs.append(run)
            self.stop_run(run)
            run.active = True
        self.client.send_measurement = send
        await asyncio.gather(measurement.reconfigure({'rate': 2}), measurement.reconfigure({'rate': 3}))
        self.assertEqual(measurement.configuration_version, 3)
        self.assertEqual(measurement.specification_message['parameters'], {'rate': 3})

    async def test_failed_replacement_exposes_failure_and_retains_stop_handle(self):
        measurement = self.setup_measurement()
        self.stop_run(measurement._run)
        async def send(run):
            run.active = False
        self.client.send_measurement = send
        with self.assertRaisesRegex(RuntimeError, 'could not be started'):
            await measurement.reconfigure({'rate': 2})
        self.assertEqual(self.events[-1]['lifecycleState'], 'failed')
        self.assertEqual(measurement.specification_message['parameters'], {'rate': 2})

    async def test_immediate_one_shot_completion_is_not_suppressed(self):
        measurement = self.setup_measurement()
        self.stop_run(measurement._run)
        async def send(run):
            run.state = 'completed'
            run.active = False
            run.config['result_callback']({'instant': True})
            run.config['lifecycle_callback']({'lifecycleEvent': 'measurement_completed', 'lifecycleState': 'completed'})
            run.config['completion_callback']()
        self.client.send_measurement = send
        self.assertTrue(await measurement.reconfigure({'rate': 2}, execution_mode='one_shot'))
        self.assertEqual(self.results,[{'instant':True}])
        self.assertEqual(self.completed,[True])
        self.assertEqual(self.events[-1]['lifecycleState'],'completed')
