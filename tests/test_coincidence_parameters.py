import unittest

from jsonschema import validate, ValidationError
from measurement_plane.utils.coincidence_parameters import (
    normalize_coincidence_timing, coincidence_measurement_timeout_s, coincidence_timing_properties,
)


class CoincidenceTimingTests(unittest.TestCase):
    def test_old_saved_units_are_converted_and_new_units_are_idempotent(self):
        timing = normalize_coincidence_timing({'time_integration_ms':'500', 'aggregation_period_s':5})
        self.assertEqual(timing, {'integration_time_s':.5, 'repetitions':5, 'peak_tracking_history_count':300})
        self.assertEqual(normalize_coincidence_timing(timing), timing)

    def test_fifteen_minute_integrations_and_immediate_tracking_are_supported(self):
        timing = {'integration_time_s':900, 'repetitions':3, 'peak_tracking_history_count':1}
        self.assertEqual(normalize_coincidence_timing(timing), timing)
        self.assertEqual(coincidence_measurement_timeout_s(timing), 2790)
        validate(timing, {'type':'object', 'properties':coincidence_timing_properties()})

    def test_conflicts_and_nonphysical_values_are_rejected(self):
        for parameters in ({'integration_time_s':1,'time_integration_ms':500},
                           {'repetitions':3,'aggregation_period_s':5}, {'integration_time_s':0},
                           {'integration_time_s':float('inf')}, {'repetitions':1.2},
                           {'repetitions':True}, {'peak_tracking_history_count':-1}):
            with self.subTest(parameters=parameters), self.assertRaises(ValueError):
                normalize_coincidence_timing(parameters)
        with self.assertRaises(ValidationError):
            validate({'repetitions':1.2}, {'properties':coincidence_timing_properties()})
