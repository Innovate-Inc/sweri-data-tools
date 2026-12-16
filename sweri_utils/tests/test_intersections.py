import json
from datetime import datetime
from unittest import TestCase
from unittest.mock import patch
from unittest.mock import Mock
from unittest.mock import call
from unittest.mock import MagicMock
from intersections.utils import chunk_it
from intersections import tasks
from intersections import sweri_intersections


class IntersectionTests(TestCase):
    def test_correct_number_of_chunks_for_even_split(self):
        ids = tuple(range(10))
        chunks = list(chunk_it(ids, divide_factor=2))
        assert len(chunks) == 2

    def test_correct_chunk_sizes_for_even_split(self):
        ids = tuple(range(10))
        chunks = list(chunk_it(ids, divide_factor=2))
        assert all(len(c) == 5 for c in chunks)

    def test_all_ids_across_chunks(self):
        ids = tuple(range(10))
        chunks = list(chunk_it(ids, divide_factor=2))
        assert tuple(id_ for chunk in chunks for id_ in chunk) == ids

    def test_single_element_chunks_when_divide_factor_equals_length(self):
        ids = tuple(range(4))
        chunks = list(chunk_it(ids, divide_factor=4))
        assert all(len(c) == 1 for c in chunks)

    def test_at_least_one_chunk_for_single_element_input(self):
        ids = (42,)
        chunks = list(chunk_it(ids, divide_factor=2))
        assert len(chunks) == 1
        assert chunks[0] == (42,)

    def test_chunks_with_min_size_of_one_for_large_divide_factor(self):
        ids = tuple(range(3))
        chunks = list(chunk_it(ids, divide_factor=100))
        assert all(len(c) >= 1 for c in chunks)
        assert tuple(id_ for chunk in chunks for id_ in chunk) == ids

    def test_correct_chunks_for_odd_length_input(self):
        ids = tuple(range(7))
        chunks = list(chunk_it(ids, divide_factor=2))
        combined = tuple(id_ for chunk in chunks for id_ in chunk)
        assert combined == ids

    def test_more_chunks_for_higher_divide_factor(self):
        ids = tuple(range(8))
        chunks_2 = list(chunk_it(ids, divide_factor=2))
        chunks_4 = list(chunk_it(ids, divide_factor=4))
        assert len(chunks_4) >= len(chunks_2)

    def test_preserves_original_order_of_ids(self):
        ids = (5, 3, 8, 1, 9, 2)
        chunks = list(chunk_it(ids, divide_factor=2))
        combined = tuple(id_ for chunk in chunks for id_ in chunk)
        assert combined == ids

    @patch.object(tasks, '_execute_intersection_query')
    def test_processes_entire_chunk_when_query_succeeds(self, mock_execute):
        source_ids = (1, 2, 3)

        tasks._process_intersection_chunk('public', 'target', 'source_a', 'source_b', source_ids)

        mock_execute.assert_called_once_with('public', 'target', 'source_a', 'source_b', source_ids)

    @patch.object(tasks, '_execute_intersection_query')
    def test_retries_with_smaller_chunks_when_initial_chunk_fails(self, mock_execute):
        source_ids = (10, 11, 12, 13)

        def side_effect(schema, insert_table, source_key, target_key, ids):
            if ids == source_ids:
                raise Exception('chunk failed')
            return None

        mock_execute.side_effect = side_effect

        tasks._process_intersection_chunk('public', 'target', 'source_a', 'source_b', source_ids)

        self.assertEqual(mock_execute.call_count, 3)
        mock_execute.assert_has_calls([
            call('public', 'target', 'source_a', 'source_b', source_ids),
            call('public', 'target', 'source_a', 'source_b', (10, 11)),
            call('public', 'target', 'source_a', 'source_b', (12, 13)),
        ])

    @patch.object(tasks.logger, 'error')
    @patch.object(tasks, '_execute_intersection_query', side_effect=Exception('single id failed'))
    def test_logs_and_stops_when_single_id_chunk_fails(self, _mock_execute, mock_error):
        tasks._process_intersection_chunk('public', 'target', 'source_a', 'source_b', (99,))

        self.assertEqual(mock_error.call_count, 1)

    @patch.object(tasks, 'create_db_conn_from_envs')
    def test_executes_intersection_query_and_closes_connection(self, mock_create_conn):
        conn = MagicMock()
        cursor = MagicMock()
        conn.cursor.return_value = cursor
        mock_create_conn.return_value = conn

        tasks._execute_intersection_query('public', 'target', 'source_a', 'target_b', (5, 6))

        self.assertEqual(cursor.execute.call_count, 1)
        executed_query = cursor.execute.call_args[0][0]
        assert 'a.objectid IN (5,6)' in executed_query
        assert "b.feat_source = 'target_b'" in executed_query
        conn.close.assert_called_once()

    @patch.object(tasks, 'create_db_conn_from_envs')
    def test_closes_connection_when_query_execution_fails(self, mock_create_conn):
        conn = MagicMock()
        cursor = MagicMock()
        cursor.execute.side_effect = Exception('db failed')
        conn.cursor.return_value = cursor
        mock_create_conn.return_value = conn

        with self.assertRaises(Exception):
            tasks._execute_intersection_query('public', 'target', 'source_a', 'target_b', (7,))

        conn.close.assert_called_once()

    @patch('requests.post')
    def test_updates_only_matching_target_sources(self, mock_post):
        mock_response = Mock()
        mock_response.json.return_value = {'updateResults': [{'success': True}]}
        mock_post.return_value = mock_response

        start_time = datetime(2024, 2, 1, 12, 30, 0)
        features = [
            {'attributes': {'objectid': 11, 'id_source': 'source_a'}},
            {'attributes': {'objectid': 22, 'id_source': 'source_b'}}
        ]
        intersection_targets = {'source_b': {'name': 'source_b'}}

        sweri_intersections.update_last_run(
            features,
            start_time,
            'https://example.com/arcgis/rest/services',
            7,
            intersection_targets
        )

        sent_features = json.loads(mock_post.call_args.kwargs['params']['features'])
        self.assertEqual(sent_features, [
            {'attributes': {'objectid': 22, 'last_run': start_time.timestamp() * 1000}},
        ])
        mock_post.assert_called_once()

    @patch('requests.post')
    def test_omits_all_updates_when_no_target_matches(self, mock_post):
        mock_response = Mock()
        mock_response.json.return_value = {'updateResults': [{'success': True}]}
        mock_post.return_value = mock_response

        start_time = datetime(2024, 2, 1, 12, 30, 0)
        features = [
            {'attributes': {'objectid': 11, 'id_source': 'source_a'}},
            {'attributes': {'objectid': 22, 'id_source': 'source_c'}},
        ]
        intersection_targets = {'source_b': {'name': 'source_b'}}

        sweri_intersections.update_last_run(
            features,
            start_time,
            'https://example.com/arcgis/rest/services',
            7,
            intersection_targets
        )

        sent_features = json.loads(mock_post.call_args.kwargs['params']['features'])
        self.assertEqual(sent_features, [])
        mock_post.assert_called_once()

    @patch('requests.post')
    def test_raises_value_error_when_update_results_include_failed_records(self, mock_post):
        mock_response = Mock()
        mock_response.json.return_value = {
            'updateResults': [
                {'success': True},
                {'success': False, 'error': {'message': 'failed'}}
            ]
        }
        mock_post.return_value = mock_response

        start_time = datetime(2024, 2, 1, 12, 30, 0)
        features = [
            {'attributes': {'objectid': 11, 'id_source': 'source_a'}},
            {'attributes': {'objectid': 22, 'id_source': 'source_b'}},
        ]

        with self.assertRaises(ValueError):
            sweri_intersections.update_last_run(
                features,
                start_time,
                'https://example.com/arcgis/rest/services',
                7,

                {'source_b': {'name': 'source_b'}}
            )
