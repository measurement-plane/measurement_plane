import asyncio
import json
import unittest

from measurement_plane.agent import Agent
from measurement_plane.base_capability import BaseCapability
from measurement_plane.measurement_plane_client.mp_client import Measurement
from measurement_plane.messaging.message_format import MessageFields, Ids


class RecordingBroker:
    def __init__(self):
        self.messages = []

    async def publish(self, subject, message):
        self.messages.append(json.loads(message))


class ProgressCapability(BaseCapability):
    def __init__(self, pause=False):
        super().__init__('progress')
        self.closed = False
        self.pause = pause
        self.first_sent = asyncio.Event()

    async def async_task(self, parameters):
        try:
            for index in range(1,4):
                yield {'repetition_index':index, 'repetition_group_complete':index == 3}
                self.first_sent.set()
                if self.pause:
                    await asyncio.Event().wait()
        finally:
            self.closed = True


class OneShotProgressTests(unittest.IsolatedAsyncioTestCase):
    def setup_agent(self, capability):
        agent = Agent('nats://unused', '/progress')
        agent.broker_client = RecordingBroker()
        measurement = Measurement({'capability':'progress','capabilityName':'progress','endpoint':'/progress',
                                   'parameters_schema':{'type':'object'}}, agent)
        measurement.configure('now||', {}, lambda _:None, execution_mode='one_shot')
        spec = measurement.specification_message
        identifier = Ids.calculate_measurement_id(spec)
        agent.measurements_queues[identifier] = asyncio.Queue()
        agent.running_measurements[identifier] = {'event_sequence':0}
        return agent, spec, identifier

    async def test_one_shot_sends_all_repetitions_and_only_then_terminal_eof(self):
        capability = ProgressCapability()
        agent, spec, identifier = self.setup_agent(capability)
        await agent.process_specification_async(spec, capability, identifier)
        results = [message[MessageFields.RESULT_VALUES] for message in agent.broker_client.messages
                   if MessageFields.RESULT_VALUES in message]
        self.assertEqual([row[0]['repetition_index'] for row in results[:-1]], [1,2,3])
        self.assertEqual(results[-1], [MessageFields.EOF_RESULTS])
        self.assertTrue(capability.closed)
        self.assertNotIn(identifier, agent.running_measurements)

    async def test_cancelling_progress_closes_the_generator_and_sends_terminal_eof(self):
        capability = ProgressCapability(pause=True)
        agent, spec, identifier = self.setup_agent(capability)
        task = asyncio.create_task(agent.process_specification_async(spec, capability, identifier))
        await asyncio.wait_for(capability.first_sent.wait(), 1)
        task.cancel()
        await task
        self.assertTrue(capability.closed)
        results = [message[MessageFields.RESULT_VALUES] for message in agent.broker_client.messages
                   if MessageFields.RESULT_VALUES in message]
        self.assertEqual(len(results), 2)
        self.assertEqual(results[-1], [MessageFields.EOF_RESULTS])
