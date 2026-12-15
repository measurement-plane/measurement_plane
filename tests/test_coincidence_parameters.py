import unittest

from jsonschema import validate, ValidationError
from measurement_plane.utils.coincidence_parameters import (
    normalize_coincidence_timing, coincidence_measurement_timeout_s, coincidence_timing_properties,
    default_peak_tracking_history_count,
    DEFAULT_SIGMA_GUESS_NS, FWHM_PER_SIGMA,
)


class CoincidenceTimingTests(unittest.TestCase):
    def test_old_saved_units_are_converted_and_new_units_are_idempotent(self):
        timing = normalize_coincidence_timing({'time_integration_ms':'500', 'aggregation_period_s':5})
        self.assertEqual(timing, {'integration_time_s':.5, 'repetitions':5, 'initial_delay_ps':0, 'sigma_guess_ns':DEFAULT_SIGMA_GUESS_NS})
        self.assertEqual(normalize_coincidence_timing(timing), timing)

    def test_fifteen_minute_integrations_ignore_removed_tracking_setting(self):
        timing = {'integration_time_s':900, 'repetitions':3, 'peak_tracking_history_count':1}
        self.assertEqual(normalize_coincidence_timing(timing), {'integration_time_s':900, 'repetitions':3, 'initial_delay_ps':0, 'sigma_guess_ns':DEFAULT_SIGMA_GUESS_NS})
        self.assertEqual(coincidence_measurement_timeout_s(timing), 2790)
        validate(timing, {'type':'object', 'properties':coincidence_timing_properties()})

    def test_conflicts_and_nonphysical_values_are_rejected(self):
        for parameters in ({'integration_time_s':1,'time_integration_ms':500},
                           {'repetitions':3,'aggregation_period_s':5}, {'integration_time_s':0},
                           {'integration_time_s':float('inf')}, {'repetitions':1.2},
                           {'repetitions':True}):
            with self.subTest(parameters=parameters), self.assertRaises(ValueError):
                normalize_coincidence_timing(parameters)
        with self.assertRaises(ValidationError):
            validate({'repetitions':1.2}, {'properties':coincidence_timing_properties()})

    def test_automatic_following_uses_five_minutes_and_at_least_three_positions(self):
        for duration, count in ((.2,1500),(1,300),(5,60),(900,3)):
            self.assertEqual(default_peak_tracking_history_count(duration), count)
        self.assertNotIn('peak_tracking_history_count', coincidence_timing_properties())
        self.assertNotIn('peak_tracking_history_count', normalize_coincidence_timing({'peak_tracking_history_count':-1}))

    def test_p0_sigma_is_optional_positive_and_in_nanoseconds(self):
        self.assertEqual(normalize_coincidence_timing({})['sigma_guess_ns'], DEFAULT_SIGMA_GUESS_NS)
        self.assertEqual(normalize_coincidence_timing({'sigma_guess_ns':'0.5'})['sigma_guess_ns'], .5)
        self.assertEqual(coincidence_timing_properties()['sigma_guess_ns']['default'], DEFAULT_SIGMA_GUESS_NS)
        self.assertNotIn('expected_peak_fwhm_ns', coincidence_timing_properties())
        for value in (0, -1, None, True, 'bad', float('nan'), float('inf')):
            with self.subTest(value=value), self.assertRaises(ValueError):
                normalize_coincidence_timing({'sigma_guess_ns':value})

    def test_old_fwhm_requests_convert_to_sigma_instead_of_silently_changing_width(self):
        converted = normalize_coincidence_timing({'expected_peak_fwhm_ns':.6})
        self.assertAlmostEqual(converted['sigma_guess_ns'], .6/FWHM_PER_SIGMA)
        self.assertNotIn('expected_peak_fwhm_ns',converted)
        self.assertEqual(normalize_coincidence_timing(converted),converted)
        self.assertEqual(normalize_coincidence_timing({'expected_peak_fwhm_ns':1,'sigma_guess_ns':1/FWHM_PER_SIGMA})['sigma_guess_ns'],1/FWHM_PER_SIGMA)
        with self.assertRaisesRegex(ValueError,'Conflicting sigma_guess_ns'):
            normalize_coincidence_timing({'expected_peak_fwhm_ns':1,'sigma_guess_ns':1})

    def test_renamed_delay_and_sigma_accept_old_requests_without_changing_units(self):
        expected = normalize_coincidence_timing({'initial_delay_ps':-300_000_000,'sigma_guess_ns':.2})
        for old_delay in ('peak0_ps','initial_peak0_ps','peak0'):
            with self.subTest(old_delay=old_delay):
                self.assertEqual(normalize_coincidence_timing({old_delay:-300_000_000,'p0_sigma_ns':.2}), expected)
        self.assertNotIn('p0_sigma_ns',expected)
        self.assertNotIn('peak0_ps',expected)
        for values in ({'initial_delay_ps':1,'peak0_ps':2}, {'sigma_guess_ns':.2,'p0_sigma_ns':.3}):
            with self.assertRaisesRegex(ValueError,'Conflicting'):
                normalize_coincidence_timing(values)


class V2RequestTests(unittest.TestCase):
    def test_automatic_defaults_and_budget(self):
        from measurement_plane.utils.coincidence_parameters import coincidence_request_parameters, coincidence_measurement_timeout_s
        value=coincidence_request_parameters({'channels':[], 'integration_time_s':.1, 'repetitions':5})
        self.assertEqual(value, {'channels':[], 'peak_mode':'automatic','sigma_guess_ns':1,'max_path_difference_km':100})
        self.assertEqual(coincidence_measurement_timeout_s(value),1000)

    def test_manual_follow_and_legacy_modes(self):
        from measurement_plane.utils.coincidence_parameters import coincidence_request_parameters
        for mode, follow in (('follow_peak',True),('fixed_peak',False),('manual',False)):
            value=coincidence_request_parameters({'channels':[], 'peak_mode':mode, 'integration_time_s':.2,'repetitions':3})
            self.assertEqual(value['peak_mode'],'manual')
            self.assertEqual(value['follow_peak'],follow)
            self.assertEqual(value['integration_time_s'],.2)
            self.assertEqual(value['repetitions'],3)
            self.assertEqual('max_path_difference_km' in value,follow)
        for distance in (0, -1, True, float('nan')):
            with self.assertRaises(ValueError):
                coincidence_request_parameters({'channels':[], 'max_path_difference_km':distance})
