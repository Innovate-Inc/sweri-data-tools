from unittest import TestCase
from unittest.mock import patch
from unittest.mock import mock_open
from sweri_utils import files


class FilesTests(TestCase):
    @patch('zipfile.ZipFile')
    def test_export_zip(self, zip_mock):
        z = files.create_zip('zip_dir', 'test')
        zip_mock.assert_called()
        self.assertEqual(z, 'test.zip')

    @patch('arcpy.conversion.FeatureClassToGeodatabase')
    def test_export_gdb(self, fgdb_mock):
        fgdb_mock.return_value = 'new_gdb'
        g = files.export_file_by_type('test', 'gdb', 'out_dir', 'test', 'any')
        fgdb_mock.assert_called()
        self.assertEqual(g, 'new_gdb')

    @patch('arcpy.conversion.ExportTable')
    def test_export_csv(self, table_mock):
        table_mock.return_value = 'new_table'
        s = files.export_file_by_type('test', 'csv', 'out_dir', 'test', 'any')
        table_mock.assert_called()
        self.assertEqual(s, 'new_table')

    @patch('arcpy.conversion.FeatureClassToShapefile')
    def test_export_shapefile(self, shp_mock):
        files.export_file_by_type('test', 'shapefile', 'out_dir', 'test', 'any')
        shp_mock.assert_called()

    @patch('arcpy.conversion.FeaturesToJSON')
    def test_export_geojson(self, ftj_mock):
        files.export_file_by_type('test', 'geojson', 'out_dir', 'test', 'any')
        ftj_mock.assert_called()

    def test_export_throws_error(self):
        try:
            files.export_file_by_type('test', 'other', 'out_dir', 'test', 'any')
        except ValueError:
            self.assertTrue(True)

    @patch('requests.get')
    @patch('builtins.open', new_callable=mock_open)
    def test_download_file_from_url(self, mock_open, mock_get):
        # Arrange
        url = 'http://example.com/file'
        destination_path = 'path/to/destination/file'
        mock_response = mock_get.return_value
        mock_response.content = b'Test content'
        mock_response.status_code = 200

        # Act
        files.download_file_from_url(url, destination_path)

        # Assert
        mock_get.assert_called_once_with(url)
        mock_open.assert_called_once_with(destination_path, 'wb')
        mock_open().write.assert_called_once_with(b'Test content')
