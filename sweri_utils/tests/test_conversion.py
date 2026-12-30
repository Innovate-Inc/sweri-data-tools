from unittest import TestCase
from unittest.mock import patch
from unittest.mock import MagicMock
from sweri_utils import conversion


class ConversionTests(TestCase):
    def test_array_to_dict(self):
        fields = ['text_field', 'number_field',
                  'none_field', 'nested_dict', 'nested_arr']
        row = ['yellow', 123, None, {'hello': 'world'}, ['apples', 'bananas']]
        actual = conversion.array_to_dict(fields, row)
        expected = {
            'text_field': 'yellow',
            'number_field': 123,
            'none_field': None,
            'nested_dict': {'hello': 'world'},
            'nested_arr': ['apples', 'bananas']
        }
        self.assertEqual(actual, expected)

    @patch.object(conversion, 'pg_copy_to_csv')
    @patch.object(conversion, 'upload_to_s3')
    def test_create_csv_and_upload_to_s3(self, mock_upload_to_s3, mock_pg_copy_to_csv):
        # Arrange
        cursor = MagicMock()
        schema = 'public'
        table = 'test_table'
        columns = ['col1', 'col2']
        filename = 'test.csv'
        bucket = 'test-bucket'

        mock_file = MagicMock()
        mock_file.name = filename
        mock_pg_copy_to_csv.return_value = mock_file
        mock_upload_to_s3.return_value = 'upload_success'

        # Act
        result = conversion.create_csv_and_upload_to_s3(cursor, schema, table, columns, filename, bucket)

        # Assert
        mock_pg_copy_to_csv.assert_called_once_with(cursor, schema, table, filename, columns)
        mock_upload_to_s3.assert_called_once_with(bucket, filename, filename)
        self.assertEqual(result, 'upload_success')

    @patch('requests.get')
    def test_create_coded_val_dict(self, mock_get):
        # Mock response data
        mock_response = {
            'domains': [
                {
                    'codedValues': [
                        {'code': 1, 'name': 'Value1'},
                        {'code': 2, 'name': 'Value2'}
                    ]
                }
            ]
        }
        mock_get.return_value.json.return_value = mock_response

        url = 'http://example.com/arcgis/rest/services'
        layer = '0'
        expected_result = {1: 'Value1', 2: 'Value2'}

        result = conversion.create_coded_val_dict(url, layer)
        self.assertEqual(result, expected_result)

    @patch('requests.get')
    def test_create_coded_val_dict_missing_domains(self, mock_get):
        mock_get.return_value.json.return_value = {}

        url = 'http://example.com/arcgis/rest/services'
        layer = '0'

        with self.assertRaises(ValueError) as context:
            conversion.create_coded_val_dict(url, layer)
        self.assertEqual(str(context.exception), 'missing domains')

    @patch('requests.get')
    def test_create_coded_val_dict_missing_coded_values(self, mock_get):
        mock_response = {
            'domains': [{}]
        }
        mock_get.return_value.json.return_value = mock_response

        url = 'http://example.com/arcgis/rest/services'
        layer = '0'

        with self.assertRaises(ValueError) as context:
            conversion.create_coded_val_dict(url, layer)
        self.assertEqual(str(context.exception), 'missing coded values or incorrect domain type')
