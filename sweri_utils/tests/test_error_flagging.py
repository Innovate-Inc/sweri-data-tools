from sweri_utils import error_flagging
from sweri_utils.tests.db_support import DbTestCase


class HighCostTests(DbTestCase):
    def test_flag_high_cost_updates_only_costs_above_threshold(self):
        conn = self.test_database.connection
        conn.execute(
            """
            INSERT INTO query_test.treatments (objectid, total_cost, acres, error)
            VALUES
                (1, 10000.0001, 1, NULL),
                (2, 40000, 2, 'CHECK_UOM;SPATIAL'),
                (3, 10000, 1, NULL),
                (4, 9999.9999, 1, 'CHECK_UOM'),
                (5, 50000, 0, NULL),
                (6, 50000, NULL, 'SPATIAL'),
                (7, NULL, 1, NULL),
                (8, NULL, 0, 'CHECK_UOM'),
                (9, 0, 1, NULL)
            """
        )

        error_flagging.flag_high_cost(conn, "query_test", "treatments")

        self.assertEqual(
            conn.execute(
                "SELECT objectid, error FROM query_test.treatments ORDER BY objectid"
            ).fetchall(),
            [
                (1, "HIGH_COST"),
                (2, "CHECK_UOM;SPATIAL;HIGH_COST"),
                (3, None),
                (4, "CHECK_UOM"),
                (5, None),
                (6, "SPATIAL"),
                (7, None),
                (8, "CHECK_UOM"),
                (9, None),
            ],
        )
