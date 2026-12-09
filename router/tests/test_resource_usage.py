import unittest
from router.resource_usage import ResourceMonitor
from router.service import runtime_environment
from unittest.mock import patch


class ResourceTests(unittest.TestCase):
    def test_service_limits_numerical_thread_reservations(self):
        with patch.dict('os.environ',{'OPENBLAS_NUM_THREADS':'64','OMP_NUM_THREADS':'64'}):
            env=runtime_environment()
            for name in ('OPENBLAS_NUM_THREADS','OMP_NUM_THREADS','MKL_NUM_THREADS','NUMEXPR_NUM_THREADS'):self.assertEqual(env[name],'1')
    def test_telemetry_is_bounded_and_retains_peak(self):
        value=[100]
        monitor=ResourceMonitor(lambda:dict(private_mb=value[0],rss_mb=50,available_commit_mb=1000,available_physical_mb=1000))
        monitor.sample();value[0]=50
        for _ in range(1000):monitor.sample()
        state=monitor.snapshot();self.assertEqual(len(state['samples']),360);self.assertEqual(state['peak_private_mb'],100)
        self.assertIsNone(state['current']['warning'])
    def test_counter_failure_does_not_break_service(self):
        def fail():raise OSError('unavailable')
        self.assertEqual(ResourceMonitor(fail).sample()['status'],'unavailable')
