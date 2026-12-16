import os
import unittest
from unittest.mock import patch

import requests

from sweri_utils.monitoring import monitor_services
from sweri_utils.sweri_logging import ProcessingStatusLogger


PORTAL = 'https://portal.example/arcgis'
MAP = PORTAL + '/sharing/rest/content/items/map/data'
ITEM = PORTAL + '/sharing/rest/content/items/item'
SERVICE = 'https://service.example/FeatureServer/0'
SOURCES = 'https://service.example/sources/0/query'


class MonitoringTests(unittest.TestCase):
    def setUp(self):
        self.responses = {
            MAP: {'operationalLayers': [{'title': 'Administrative Boundaries', 'layers': [
                {'title': 'Federal lands', 'url': SERVICE, 'itemId': 'item'}]}]},
            ITEM: {'url': 'https://service.example/FeatureServer'},
            SERVICE: {'fields': [{'name': 'OBJECTID'}, {'name': 'UniqueID'}]},
            SERVICE + '/query': {'count': 1},
            SOURCES: {'features': [{'attributes': {'name': 'Federal lands', 'source_type': 'url',
                                                    'source': SERVICE, 'uid_fields': 'uniqueid'}}]},
        }

    def get_json(self, url, params=None, headers=None):
        value = self.responses[url]
        if isinstance(value, Exception):
            raise value
        return value

    def run_monitor(self):
        with patch('sweri_utils.monitoring._json', side_effect=self.get_json):
            return monitor_services(PORTAL, 'map', 'https://service.example/sources')

    def test_healthy_map_and_sources(self):
        self.assertEqual(self.run_monitor(), [])

    def test_missing_item_and_id_field(self):
        del self.responses[MAP]['operationalLayers'][0]['layers'][0]['itemId']
        self.responses[SERVICE]['fields'] = [{'name': 'OBJECTID'}]
        issues = self.run_monitor()
        self.assertTrue(any('not registered' in issue for issue in issues))
        self.assertTrue(any('ID field' in issue for issue in issues))

    def test_stale_item_and_failed_query(self):
        self.responses[ITEM]['url'] = 'https://service.example/old/FeatureServer'
        self.responses[SERVICE + '/query'] = requests.Timeout()
        issues = self.run_monitor()
        self.assertTrue(any('does not match' in issue for issue in issues))
        self.assertTrue(any('unavailable' in issue for issue in issues))

    def test_missing_configuration_and_registry_error(self):
        with patch('sweri_utils.monitoring._json', side_effect=ValueError()):
            issues = monitor_services(None, None, 'https://service.example/sources')
        self.assertEqual(len(issues), 2)

    def test_missing_group_and_other_webmap_layer_unavailable(self):
        self.responses[MAP]['operationalLayers'] = [
            {'title': 'Other layer', 'url': 'https://service.example/other'}]
        self.responses['https://service.example/other'] = requests.Timeout()
        issues = self.run_monitor()
        self.assertTrue(any('boundary group' in issue for issue in issues))
        self.assertTrue(any('Other layer: service unavailable' in issue for issue in issues))

    def test_all_pages_and_db_sources(self):
        first = self.responses[SOURCES]
        first['exceededTransferLimit'] = True
        second = {'features': [{'attributes': {'name': 'database', 'source_type': 'db_table'}}]}

        def paged(url, params=None, headers=None):
            if url == SOURCES and params['resultOffset']:
                return second
            return self.get_json(url, params, headers)

        with patch('sweri_utils.monitoring._json', side_effect=paged):
            self.assertEqual(monitor_services(PORTAL, 'map', 'https://service.example/sources'), [])

    def test_request_timeout_and_portal_auth_not_sent_to_services(self):
        response = unittest.mock.Mock()
        response.json.return_value = {}
        response.status_code = 200
        with patch('sweri_utils.monitoring.requests.get', return_value=response) as get:
            from sweri_utils.monitoring import _json
            _json(SERVICE)
        self.assertEqual(get.call_args.kwargs['timeout'], 15)
        self.assertIsNone(get.call_args.kwargs['headers'])
        self.assertFalse(get.call_args.kwargs['allow_redirects'])

    def test_portal_token_only_sent_to_portal(self):
        with patch('sweri_utils.monitoring._json', side_effect=self.get_json) as get:
            issues = monitor_services(PORTAL, 'map', 'https://service.example/sources',
                                      portal_token='example-token')
        self.assertEqual(issues, [])
        for request in get.call_args_list:
            if request.args[0] in (MAP, ITEM):
                self.assertEqual(request.kwargs['headers'], {'Authorization': 'Bearer ' + 'example-token'})
            else:
                self.assertNotIn('headers', request.kwargs)

    def test_status_cloudwatch_link(self):
        with patch.dict(os.environ, {'ENVIRONMENT': 'production', 'AWS_DEFAULT_REGION': 'us-west-2'},
                        clear=True):
            status = ProcessingStatusLogger('Core Data Processing', {'supporting_services': 'All checks passed'})
            text = status.format_slack_message()[0]['text']
        self.assertIn('All checks passed', text)
        self.assertIn('$252Fdata-processing$252Fprod/log-events/app|CloudWatch logs>', text)


if __name__ == '__main__':
    unittest.main()
