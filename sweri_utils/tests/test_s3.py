from unittest import TestCase
from unittest.mock import patch
from unittest.mock import call
from unittest.mock import MagicMock
from sweri_utils import conversion
from sweri_utils import s3


class S3Tests(TestCase):
    def test_import_s3_csv_to_postgres_table(self):
        # Mock connection, cursor, and trasaction context
        mock_connection = MagicMock()
        mock_cursor = MagicMock()
        mock_connection.cursor.return_value = mock_cursor
        mock_transaction = MagicMock()
        mock_connection.transaction.return_value.__enter__.return_value = mock_transaction

        # Define test parameters
        db_schema = 'public'
        fields = ['id', 'name', 'value']
        destination_table = 'test_table'
        s3_bucket = 'test_bucket'
        csv_file = 'test_file.csv'
        aws_region = 'us-west-2'

        # Call the function
        s3.import_s3_csv_to_postgres_table(mock_connection, db_schema, fields, destination_table, s3_bucket, csv_file,
                                           aws_region)

        mock_cursor.execute.assert_has_calls(
            [
                call(f'DELETE FROM {db_schema}.{destination_table};'),
                call(
                    f"""SELECT aws_s3.table_import_from_s3('{db_schema}.{destination_table}', '{",".join(fields)}', '(format csv, HEADER)', aws_commons.create_s3_uri('{s3_bucket}', '{csv_file}', '{aws_region}'));"""),
            ]
        )

        mock_connection.transaction.assert_called_once()

    def test_upload_to_s3(self):
        # Arrange
        bucket = 'test_bucket'
        file_name = 'test_file.txt'
        obj_name = 'test_file.txt'

        # Mock the boto3 client and its upload_file method
        with patch('boto3.client') as mock_boto_client:
            mock_s3 = mock_boto_client.return_value
            mock_s3.upload_file.return_value = None

            # Act
            conversion.upload_to_s3(bucket, file_name, obj_name)

            # Assert
            mock_boto_client.assert_called_once_with('s3')
            mock_s3.upload_file.assert_called_once_with(file_name, bucket, obj_name)

    def test_prevent_delete_s3_with_no_prefix(self):
        bucket = 'test_bucket'

        with patch('sweri_utils.s3.get_s3_resource') as mock_boto_resource:
            mock_s3 = mock_boto_resource.return_value

            with self.assertRaises(ValueError) as context:
                s3.delete_bucket_contents(bucket, None)

            self.assertEqual(str(context.exception), 'Deleting test_bucket without a prefix is not allowed.')
            mock_boto_resource.assert_not_called()
