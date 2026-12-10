import json, pickle, uuid
import copy
import logging
from datetime import datetime
from jsonschema import validate, exceptions as jsonschema_exceptions
from measurement_plane.protocols.NATS.nats_client import NATSClient
from measurement_plane.messaging.message import Message
from measurement_plane.measurement_plane_client.utils.capability_register import CapabilityRegister
import asyncio
from measurement_plane.messaging.message_format import MessageFields, Subjects, CapabilityMetadata, ExecutionModes, TaskSchedule
class MeasurementPlaneClient:
    def __init__(self, broker_url) -> None:
        self.broker_url = broker_url
        self.broker_client = NATSClient(servers=[broker_url])
        self.capability_register = None
        self.capabilityRegister = None
    
    async def connect(self):
        await self.broker_client.connect()
        self.capability_register = CapabilityRegister(broker_client=self.broker_client)
        self.capabilityRegister = self.capability_register
        await self.capability_register.start()
    
    async def close(self):
        await self.broker_client.close()

    def get_capabilities(self, capability_types=None):
        caps = self.capability_register.capability_manager.capabilities.copy()
        if capability_types:
            return {k: v for k, v in caps.items() if v[MessageFields.CAPABILITY] in capability_types}
        return caps

    def combine_to_string(self, attributes: list) -> str:
        return ''.join(str(att).replace(" ", "").replace("\n", "") for att in attributes)
    
    def calculate_capability_id(self, message):
        return Message.calculate_capability_id(message=message)

    def create_measurement(self, capability: dict) -> 'Measurement':
        return Measurement(capability, self)

    async def send_measurement(self, measurement: 'Measurement'):
        if isinstance(measurement, Measurement):
            return await measurement._send()
        if not measurement.valid:
            logging.error("Measurement not valid for sending")
            return
        spec_endpoint = measurement.specification_message["endpoint"]
        specification_subject = f'{spec_endpoint}.specifications'
        measurement_id = Message.calculate_measurement_id(message = measurement.specification_message)
        measurement.result_subscription = await self.broker_client.subscribe(subject=Subjects.get_results_subject(str(measurement_id)),
                                                                    callback=measurement._result_handler)
        measurement.event_subscription = await self.broker_client.subscribe(
            subject=Subjects.get_events_subject(str(measurement_id)),
            callback=measurement._event_handler,
        )
        try:
            await self.broker_client.send_message_with_reply_to(
                subject=specification_subject,
                message=json.dumps(measurement.specification_message),
                receipt_receiver_on_message_callback=measurement.receipt_receiver_on_message_callback,
                timeout=5
            )
            measurement.active = not measurement._terminal_event.is_set()
            logging.info("Measurement sent")
        except asyncio.TimeoutError:
            logging.error("Specification receipt timeout — stopping measurement.")
            await measurement.stop()
        

    async def interrupt_measurement(self, measurement: 'Measurement'):
        return await measurement.interrupt()

class _MeasurementRun:
    def __init__(self, capability: dict, measurement_plane_client: MeasurementPlaneClient):
        self.measurement_plane_client = measurement_plane_client
        self.broker_url = self.measurement_plane_client.broker_url
        self.capability = capability
        self.results = []
        self.config = {}
        self.result_subscription = None
        self.event_subscription = None
        self.specification_message = capability.copy()
        self.specification_message[MessageFields.SPECIFICATION] = self.specification_message.pop(MessageFields.CAPABILITY)
        self.valid = False
        self.active = False
        self.stop_confirmed = False
        self.last_interrupt_status = None
        self.state = None
        self.status_message = None
        self.error = None
        self.lifecycle_events = []
        self._terminal_event = asyncio.Event()

    def configure(self, schedule: str, parameters: dict, result_callback, stream_results: bool = False, redirect_to_storage: bool = False, completion_callback = None, lifecycle_callback=None, execution_mode=None) -> bool:
        self._terminal_event = asyncio.Event()
        TaskSchedule(schedule)
        supported = (self.capability.get(MessageFields.METADATA) or {}).get(CapabilityMetadata.SUPPORTED_EXECUTION_MODES)
        if execution_mode and supported and execution_mode not in supported:
            raise ValueError("Unsupported execution mode")
        if self.validate_parameters(parameters):
            timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S.%f')[:-4]
            nonce = uuid.uuid4().hex
            if execution_mode is None:
                metadata = self.capability.get(MessageFields.METADATA) or {}
                execution_mode = metadata.get(CapabilityMetadata.DEFAULT_EXECUTION_MODE)
                if execution_mode is None:
                    execution_mode = ExecutionModes.INFINITE_STREAM if stream_results else ExecutionModes.ONE_SHOT
            self.specification_message.update({
                MessageFields.PARAMETERS: parameters,
                MessageFields.SCHEDULE: schedule,
                MessageFields.TIMESTAMP: timestamp,
                MessageFields.NONCE: nonce,
                MessageFields.EXECUTION_MODE: execution_mode,
            })
            self.config = {
                "stream_results": stream_results,
                "redirect_to_storage": redirect_to_storage,
                "result_callback": result_callback,
                "completion_callback": completion_callback,
                "lifecycle_callback": lifecycle_callback,
            }
            self.valid = True
        else:
            self.valid= False

    async def receipt_receiver_on_message_callback(self, subject, reply, data):
        receipt_msg = json.loads(data)
        if MessageFields.RECEIPT in receipt_msg:
            if  MessageFields.INTERRUPT in receipt_msg:
                logging.info("Measurement interrupted.")                

    async def _result_handler(self, subject, reply, data):

        # Convert memoryview to bytes if necessary
        if isinstance(data, memoryview):
            data = data.tobytes()

        # Try to decode as JSON or fall back to pickle
        result_msg = None
        if isinstance(data, bytes):
            # If it's bytes, assume it's pickled binary data
            try:
                result_msg = pickle.loads(data)
            except pickle.UnpicklingError as e:
                logging.error(f"Failed to deserialize message with pickle: {e}")
                result_msg = None
        else:
            try:
                result_msg = json.loads(data)
            except (UnicodeDecodeError, json.JSONDecodeError, TypeError) as e:
                logging.error(f"Failed to decode message as JSON: {e}")
                result_msg = None    

        # Proceed if decoding was successful
        if result_msg and MessageFields.RESULT in result_msg:
            results = result_msg[MessageFields.RESULT_VALUES]
            if MessageFields.EOF_RESULTS in results:
                logging.info("End of results received.")
                await self.stop(wait_for_terminal=True)
                return
            logging.info(f"Results from {subject}")
            self.config['result_callback'](results)

    async def _event_handler(self, subject, reply, data):
        event_msg = None
        try:
            if isinstance(data, memoryview):
                data = data.tobytes()
            if isinstance(data, bytes):
                event_msg = json.loads(data.decode("utf-8"))
            else:
                event_msg = json.loads(data)
        except Exception as e:
            logging.error(f"Failed to decode lifecycle event: {e}")
            return

        if not isinstance(event_msg, dict) or MessageFields.LIFECYCLE_EVENT not in event_msg:
            return

        self.state = event_msg.get(MessageFields.LIFECYCLE_STATE)
        self.status_message = event_msg.get(MessageFields.STATUS_MESSAGE)
        self.error = event_msg.get(MessageFields.ERROR)
        self.lifecycle_events.append(event_msg)
        if self.state in {"completed", "interrupted", "failed"}:
            self._terminal_event.set()
        lifecycle_callback = self.config.get("lifecycle_callback")
        if lifecycle_callback:
            try:
                lifecycle_callback(event_msg)
            except Exception as e:
                logging.error(f"Error in lifecycle callback: {e}", exc_info=True)

    async def stop(self, wait_for_terminal=False):
        if wait_for_terminal and not self._terminal_event.is_set():
            try:
                await asyncio.wait_for(self._terminal_event.wait(), timeout=0.5)
            except asyncio.TimeoutError:
                logging.debug("No terminal lifecycle event arrived before result cleanup")
        if self.result_subscription:
            await self.measurement_plane_client.broker_client.unsubscribe(self.result_subscription)
            self.result_subscription = None
        if self.event_subscription:
            await self.measurement_plane_client.broker_client.unsubscribe(self.event_subscription)
            self.event_subscription = None
        self.active = False
        completion_callback = self.config.get("completion_callback")
        if completion_callback:
            try:
                completion_callback()
            except Exception as e:
                logging.error(f"Error in completion callback: {e}", exc_info=True)

            
    async def interrupt(self, timeout_s=30):
        try:
            self.stop_confirmed = False
            self.last_interrupt_status = None
            interrupt_msg = self.specification_message.copy() 
            
            # Transform specification -> interrupt
            interrupt_msg[MessageFields.INTERRUPT] = interrupt_msg[MessageFields.SPECIFICATION]
            del interrupt_msg[MessageFields.SPECIFICATION]
            
            # Send interrupt message
            spec_endpoint = interrupt_msg["endpoint"]
            specification_subject = f'{spec_endpoint}.specifications'
            
            logging.info(f"Sending interrupt message: {interrupt_msg}")
            
            await self.measurement_plane_client.broker_client.send_message_with_reply_to(
                subject=specification_subject,
                message=json.dumps(interrupt_msg),
                receipt_receiver_on_message_callback=self.interrupt_receipt_callback,
                timeout=timeout_s
            )
            if self.stop_confirmed:
                await self.stop()
                logging.info("Interrupt confirmed by agent")
            else:
                logging.warning("Interrupt reply received without stop confirmation")
            return self.stop_confirmed
        except Exception as e:
            logging.error(f"Error sending interrupt: {e}", exc_info=True)
            return False
    
    async def interrupt_receipt_callback(self, subject, reply, data):
        """Handle interrupt receipt"""
        try:
            if not data or len(data) == 0:
                logging.warning("Received empty interrupt receipt")
                return
                
            receipt_msg = json.loads(data)
            logging.info(f"Interrupt receipt received: {receipt_msg}")
            
            if MessageFields.RECEIPT in receipt_msg:
                self.stop_confirmed = bool(receipt_msg.get(MessageFields.INTERRUPT_CONFIRMED, False))
                self.last_interrupt_status = receipt_msg.get(MessageFields.STATUS)
                logging.info(
                    "Interrupt receipt status=%s confirmed=%s",
                    self.last_interrupt_status,
                    self.stop_confirmed,
                )
        except json.JSONDecodeError as e:
            logging.error(f"Failed to decode interrupt receipt: {e}, data: {data}")
        except Exception as e:
            logging.error(f"Error in interrupt receipt callback: {e}", exc_info=True)

    def validate_parameters(self, parameters: dict) -> bool:
        try:
            validate(instance=parameters, schema=self.capability[MessageFields.PARAMETERS_SCHEMA])
            return True
        except jsonschema_exceptions.ValidationError as err:
            logging.error(f"Validation error: {err.message}")
            return False


class Measurement:
    """A logical measurement whose parameters can change while it is running.

    The generic handover detaches this operation from the old specification,
    waits for confirmed cleanup, and submits the replacement. Other subscribers
    to a shared specification are unaffected. Hardware acquisition can have a
    short gap; lifecycle events expose the transition and configuration version.
    """
    _LOCAL = {"measurement_plane_client", "_run", "_callbacks", "_control_lock",
              "_transitioning", "_retiring", "_stop_requested", "configuration_version"}

    def __init__(self, capability, measurement_plane_client):
        self.measurement_plane_client = measurement_plane_client
        self._callbacks = {}
        self._control_lock = asyncio.Lock()
        self._transitioning = False
        self._retiring = None
        self._stop_requested = False
        self.configuration_version = 1
        self._run = _MeasurementRun(capability, measurement_plane_client)

    def __getattr__(self, name):
        return getattr(self._run, name)

    def __setattr__(self, name, value):
        if name in self._LOCAL or "_run" not in self.__dict__:
            object.__setattr__(self, name, value)
        else:
            setattr(self._run, name, value)

    def _bind(self, run):
        def result(values):
            if self._run is run:
                self._callbacks["result_callback"](values)
        def complete():
            if self._run is run and self._retiring is not run:
                callback = self._callbacks.get("completion_callback")
                if callback:
                    callback()
        def event(value):
            terminal = value.get("lifecycleState") in {"completed", "interrupted", "failed"}
            if self._run is run and not (self._retiring is run and terminal):
                callback = self._callbacks.get("lifecycle_callback")
                if callback:
                    callback(dict(value, configurationVersion=self.configuration_version))
        return result, complete, event

    def configure(self, schedule, parameters, result_callback, stream_results=False,
                  redirect_to_storage=False, completion_callback=None,
                  lifecycle_callback=None, execution_mode=None):
        if self._run.active:
            raise RuntimeError("Use await measurement.reconfigure(...) for a running measurement")
        self._callbacks = dict(result_callback=result_callback, completion_callback=completion_callback,
                               lifecycle_callback=lifecycle_callback)
        result, complete, event = self._bind(self._run)
        self._run.configure(schedule, copy.deepcopy(parameters), result, stream_results,
                            redirect_to_storage, complete, event, execution_mode)
        return self._run.valid

    async def _send(self):
        async with self._control_lock:
            self._stop_requested = False
            await self.measurement_plane_client.send_measurement(self._run)

    def _configuration_event(self, name, state, message, **payload):
        callback = self._callbacks.get("lifecycle_callback")
        if callback:
            callback({"lifecycleEvent": name, "lifecycleState": state,
                      "statusMessage": message, "configurationVersion": self.configuration_version,
                      "source": {"kind": "measurement_plane_client"}, "eventPayload": payload})

    def _candidate(self, parameters, schedule, execution_mode, stream_results, redirect_to_storage):
        previous = self._run
        candidate = _MeasurementRun(previous.capability, self.measurement_plane_client)
        result, complete, event = self._bind(candidate)
        candidate.configure(schedule if schedule is not None else previous.specification_message[MessageFields.SCHEDULE],
            copy.deepcopy(parameters), result,
            previous.config.get("stream_results", False) if stream_results is None else stream_results,
            previous.config.get("redirect_to_storage", False) if redirect_to_storage is None else redirect_to_storage,
            complete, event, execution_mode or previous.specification_message.get(MessageFields.EXECUTION_MODE))
        if not candidate.valid:
            raise ValueError("Parameters do not satisfy the capability schema")
        return candidate

    async def _detach(self, run):
        confirmed = await run.interrupt()
        # Older agents report the shared producer's state rather than this
        # client's detached reference. Stop only our subscriptions in that case.
        if not confirmed and run.last_interrupt_status == "measurement_still_running":
            await run.stop()
            return True
        return confirmed

    async def reconfigure(self, parameters, *, schedule=None, execution_mode=None,
                          stream_results=None, redirect_to_storage=None):
        async with self._control_lock:
            if self._stop_requested or not self._run.active:
                raise RuntimeError("The measurement is no longer running")
            # Validate everything available locally BEFORE interrupting acquisition.
            candidate = self._candidate(parameters, schedule, execution_mode, stream_results, redirect_to_storage)
            previous = self._run
            self._transitioning = True
            self._retiring = previous
            self._configuration_event("measurement_reconfiguring", "reconfiguring", "Applying measurement settings")
            try:
                if not await self._detach(previous):
                    self._configuration_event("measurement_reconfiguration_rejected", "stop_failed",
                                              "Acquisition cleanup was not confirmed; settings were not changed")
                    raise RuntimeError("Acquisition cleanup was not confirmed; retry Stop before reconfiguring")
                if self._stop_requested:
                    self._configuration_event("measurement_interrupted", "interrupted", "Measurement was interrupted")
                    return False
                self.configuration_version += 1
                self._run = candidate
                self._configuration_event("measurement_configuration_changed", "reconfiguring",
                    "Starting acquisition with updated settings", acquisition_restart=True,
                    parameters=copy.deepcopy(candidate.specification_message[MessageFields.PARAMETERS]),
                    schedule=candidate.specification_message[MessageFields.SCHEDULE],
                    executionMode=candidate.specification_message.get(MessageFields.EXECUTION_MODE))
                await self.measurement_plane_client.send_measurement(candidate)
                if (not candidate.active and candidate.state != "completed") or candidate.state == "failed":
                    self._configuration_event("measurement_failed", "failed", "Updated acquisition could not be started")
                    raise RuntimeError("Updated acquisition could not be started")
                self._configuration_event("measurement_reconfigured", candidate.state if candidate.state in {"completed", "interrupted"} else "running", "Measurement settings updated",
                                          acquisition_restart=True)
                return True
            except Exception as error:
                if self._run is candidate:
                    self._configuration_event("measurement_failed", "failed", str(error), error=str(error))
                raise
            finally:
                self._transitioning = False
                self._retiring = None

    async def interrupt(self, timeout_s=30):
        # Set before waiting for the lock, so Stop wins over a pending handover.
        self._stop_requested = True
        async with self._control_lock:
            return await self._detach(self._run)

    async def stop(self, wait_for_terminal=False):
        return await self._run.stop(wait_for_terminal=wait_for_terminal)
