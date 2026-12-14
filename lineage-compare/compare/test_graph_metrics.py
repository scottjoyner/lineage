"""Offline tests of the comparator's pure graph functions, without database drivers."""
import ast
from pathlib import Path
import unittest
from collections import defaultdict, deque
from typing import Dict, Iterable, Set, Tuple
import math


# Load exactly the functions used in production without importing optional services.
source = Path(__file__).resolve().with_name('compare_lineage.py')
parsed = ast.parse(source.read_text(encoding='utf-8'))
names = {'bfs_metrics', 'detect_cycle', 'bounded_path_count', 'path_counts_equal'}
exec(compile(ast.Module(body=[node for node in parsed.body
                             if isinstance(node, ast.FunctionDef) and node.name in names],
                        type_ignores=[]), str(source), 'exec'), globals())


class GraphMetricTests(unittest.TestCase):
    def test_bfs_depth(self):
        self.assertEqual(bfs_metrics({'a': {'b'}, 'b': {'c'}}, 'a', 1),
                         ({'b'}, {'a': 0, 'b': 1}, 1))
        with self.assertRaises(ValueError):
            bfs_metrics({}, 'a', -1)
        with self.assertRaises(ValueError):
            bfs_metrics({}, 'a', 1.5)

    def test_cycle_detection_iterators(self):
        self.assertFalse(detect_cycle({'a': iter(['b']), 'b': iter(['c'])}))
        self.assertTrue(detect_cycle({'a': iter(['b']), 'b': iter(['a'])}))

    def test_cycle_is_unknown_not_zero(self):
        adj = {'a': {'b'}, 'b': {'a', 'c'}}
        self.assertIsNone(bounded_path_count(adj, 'a', {'c'}, 3))
        self.assertIsNone(bounded_path_count({'a': {'a'}}, 'a', set(), 1))

    def test_longer_paths_and_depth_cap(self):
        adj = {'a': {'b', 'd'}, 'b': {'c'}, 'c': {'d'}}
        self.assertEqual(bounded_path_count(adj, 'a', {'d'}, 1), 1)
        self.assertEqual(bounded_path_count(adj, 'a', {'d'}, 2), 1)
        self.assertEqual(bounded_path_count(adj, 'a', {'d'}, 3), 2)

    def test_multiple_sinks_and_unreachable_cycle(self):
        adj = {'a': {'b', 'c'}, 'b': {'d'}, 'c': {'d', 'e'}, 'x': {'x'}}
        self.assertEqual(bounded_path_count(adj, 'a', {'d', 'e'}, 2), 3)
        self.assertEqual(bounded_path_count(adj, 'a', {'x'}, 2), 0)

    def test_unknown_counts_do_not_establish_parity(self):
        # A pair of missing measurements is not affirmative equality evidence.
        self.assertFalse(path_counts_equal(None, None))
        self.assertFalse(path_counts_equal(0, None))
        self.assertTrue(path_counts_equal(0, 0))
        self.assertFalse(path_counts_equal(2, 3))


if __name__ == '__main__':
    unittest.main()
