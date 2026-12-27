import tempfile
import unittest
from pathlib import Path

from trace_adapter import convert


class TraceAdapterTest(unittest.TestCase):
    def test_read_only_projection_and_skip_counts(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'converted.csv'
            result = convert('benches/twitter_sample_synthetic.csv', output, 10)
            self.assertEqual(result['kept_gets'], 3)
            self.assertEqual(result['skipped_other_ops'], 2)
            self.assertEqual(result['unique_keys'], 2)
            self.assertEqual(result['observed_working_set_bytes'], 128 + 64 + 5 * 2 + 64 * 2)
            self.assertIn('0,key-a,128,,', output.read_text())

    def test_quoted_comma_key_is_encoded_for_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'source.csv'
            output = Path(directory) / 'converted.csv'
            source.write_text('0,"name,part",9,64,1,get,0\n')
            result = convert(source, output, 10)
            self.assertEqual(result['kept_gets'], 1)
            self.assertIn('name%2Cpart', output.read_text())


if __name__ == '__main__':
    unittest.main()
