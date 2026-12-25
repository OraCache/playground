from pathlib import Path
import runpy
import unittest
from unittest.mock import patch


with patch('os.chdir') as chdir, patch('argparse.ArgumentParser.parse_args', side_effect=AssertionError('CLI on import')):
    matrix = runpy.run_path(str(Path(__file__).with_name('matrix')))
    chdir.assert_not_called()


def scrape(counts, ready=1, pending=0):
    lines = []
    for node, count in counts.items():
        labels = f'node_id="{node}",partition="{int("-s1-" in node)}",region="region-{node[0]}"'
        lines.append(f'oracache_storage_keys{{{labels}}} {count}')
        lines.append(f'oracache_raft_ready{{{labels}}} {ready}')
        if node.startswith('a-') and 'b-1' in counts:
            lines.append(f'oracache_replication_outbox_pending{{{labels},target_region="region-b"}} {pending}')
    return '\n'.join(lines)


class Matrix(unittest.TestCase):
    def test_map_requires_both_regions_at_target(self):
        target = ['0', '1'] * 64
        current = {r: {'buckets': [{'shardId': s} for s in target]} for r in ('region-a', 'region-b')}
        topology = dict(target=target, current=current)
        balanced = matrix['balanced']
        self.assertTrue(balanced(topology))
        current['region-b']['buckets'].reverse()
        self.assertFalse(balanced(topology))
        target[:] = ['0'] * 128
        for region in current.values():
            region['buckets'] = [{'shardId': '0'}] * 128
        self.assertFalse(balanced(topology))

    def test_both_operations_need_both_shards(self):
        rows = {op: {'outcomes': {'ok': n}, 'responses_per_instance': {'a-1': n-1, 'a-s1-2': 1}}
                for op, n in [('Get', 600000), ('Put', 30000)]}
        passed = matrix['load_passed']
        self.assertTrue(passed(rows, '2x2'))
        for op, row in rows.items():
            n = row['outcomes']['ok']
            for replies in ({'a-1': n}, {'a-1': n-1, 'a-2': 1}, {'a-1': n, 'a-s1-2': 0}):
                with self.subTest(op=op, replies=replies):
                    self.assertFalse(passed({**rows, op: dict(row, responses_per_instance=replies)}, '2x2'))

    def test_replica_counts_by_shard(self):
        counts = {f'{r}{suffix}-{i}': n for r in 'ab' for suffix, n in [('', 4900), ('-s1', 5100)] for i in range(1, 4)}
        converged = matrix['converged']
        self.assertTrue(converged(scrape(counts), counts))
        self.assertFalse(converged(scrape(counts, ready=0), counts))
        self.assertFalse(converged(scrape(counts, pending=1), counts))
        self.assertFalse(converged(scrape(dict.fromkeys(counts, 0)), counts))
        self.assertFalse(converged(scrape(dict.fromkeys(counts, 4900)), counts))
        self.assertTrue(converged(scrape(dict.fromkeys(counts, 5000)), counts))
        self.assertFalse(converged(scrape(counts).replace('a-s1-1', 'a-s1-2'), counts))
        self.assertFalse(converged(scrape(counts).replace('outbox_pending', 'missing', 1), counts))
        counts['b-1'], counts['b-s1-1'] = counts['b-s1-1'], counts['b-1']
        self.assertFalse(converged(scrape(counts), counts))

    def test_one_shard(self):
        for regions in ('a', 'ab'):
            counts = {f'{r}-{i}': 10000 for r in regions for i in range(1, 4)}
            self.assertTrue(matrix['converged'](scrape(counts), counts))
