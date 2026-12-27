import unittest

from raw_throughput import benchmark_supports_seed, redis_benchmark_command


class RedisBenchmarkCompatibilityTest(unittest.TestCase):
    def test_older_help_omits_seed_but_keeps_csv(self):
        self.assertFalse(benchmark_supports_seed(' --csv Output in CSV format\n'))
        cmd = redis_benchmark_command(1234, 'set', 1, 1, 100, 128, 64, False)
        self.assertNotIn('--seed', cmd)
        self.assertEqual(cmd[-3:], ['--csv', '-t', 'set'])

    def test_newer_help_uses_fixed_seed(self):
        self.assertTrue(benchmark_supports_seed(' --seed <num> Set random seed\n'))
        cmd = redis_benchmark_command(1234, 'get', 4, 16, 100, 128, 64, True)
        self.assertEqual(cmd[cmd.index('--seed'):cmd.index('--seed') + 2], ['--seed', '17'])


if __name__ == '__main__':
    unittest.main()
