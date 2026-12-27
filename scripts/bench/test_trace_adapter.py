import gzip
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

    def test_wikimedia_header_bad_rows_and_ttfb_integer_proxy(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'converted.csv'
            source = Path('benches/wikimedia_sample_synthetic.tsv')
            result = convert(source, output, 10, 'wikimedia-2019-text', True)
            self.assertEqual(result['kept_gets'], 7)
            self.assertEqual(result['skipped_malformed_or_nonpositive'], 3)
            self.assertEqual(result['unique_keys'], 4)
            self.assertEqual(result['observed_working_set_bytes'],
                             sum((len(key) + size + 64) for key, size in
                                 [('wiki-a', 128), ('wiki-b', 64),
                                  ('wiki-f', 256), ('wiki-g', 16)]))
            self.assertIn('0,wiki-a,128,1235,', output.read_text())
            no_header = Path(directory) / 'no-header.tsv'
            no_header.write_text('12.5\tkey\t8\t0.0000015\n')
            result = convert(no_header, output, 10, 'wikimedia-2019-text', True)
            self.assertEqual(result['kept_gets'], 1)
            self.assertIn('12500,key,8,2,', output.read_text())
            compressed = Path(directory) / 'sample.tsv.gz'
            with gzip.open(compressed, 'wt') as stream:
                stream.write(source.read_text())
            result = convert(compressed, output, 10, 'wikimedia-2019-text')
            self.assertEqual(result['kept_gets'], 7)


if __name__ == '__main__':
    unittest.main()
