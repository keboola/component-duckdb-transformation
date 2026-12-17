import unittest

from configuration import Configuration


class TestParquetInputsAsViewsFlag(unittest.TestCase):
    def test_default_is_off(self):
        self.assertFalse(Configuration().parquet_inputs_as_views)

    def test_can_be_enabled(self):
        self.assertTrue(Configuration(parquet_inputs_as_views=True).parquet_inputs_as_views)
