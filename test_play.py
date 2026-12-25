from contextlib import redirect_stderr
from io import StringIO
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import unittest
from unittest.mock import patch


def config(preset, *args, **env):
    return subprocess.run(['./play', 'config', *args], cwd=Path(__file__).parent,
                          env=dict(os.environ, PLAY_PRESET=preset, **env),
                          capture_output=True, text=True)


class Playground(unittest.TestCase):
    def test_cli_ignores_host_endpoint(self):
        for preset in ('single', 'dual'):
            result = config(preset, ORACACHE_ENDPOINT='outside.invalid:9999')
            self.assertEqual(result.returncode, 0, result.stderr)
            env = json.loads(result.stdout)['services']['oractl']['environment']
            self.assertEqual(env['ORACACHE_ENDPOINT'], 'api-gateway:28080')

    def bench(self, preset, current, error=None):
        path = Path(__file__).with_name('play').resolve()
        compose = ['docker', 'compose', '--env-file', f'presets/{preset}.env',
                   '-p', 'ora-sandbox-check', '-f', 'compose.single.yaml']
        if preset == 'dual':
            compose += ['-f', 'compose.dual.yaml']
        compose += ['--profile', 'social']
        config_args = ['config', '--format', 'json']
        ps = ['ps', '-a', '--format', '{{.Service}} {{.State}} {{.Health}}']
        config_output = json.dumps({'services': {'loadgen': {'command': ['-reads=invalid']}}})

        def docker(cmd, **_):
            return subprocess.CompletedProcess(cmd, 0, stdout=config_output if cmd == compose + config_args else current)

        with patch.dict(os.environ, PLAY_PRESET=preset, PLAY_NAME='check'), \
                patch.object(sys, 'argv', [str(path), 'bench']), patch('os.chdir'), \
                patch('subprocess.run', side_effect=docker) as run, redirect_stderr(StringIO()) as stderr:
            if error is None:
                runpy.run_path(str(path))
            else:
                with self.assertRaises(SystemExit) as exc:
                    runpy.run_path(str(path))
                self.assertEqual(exc.exception.code, 2)
                self.assertIn(error, stderr.getvalue())
        commands = [compose + config_args, compose + ps]
        if error is None:
            commands.append(compose + ['run', '--rm', '--no-deps', '-T', '--entrypoint',
                                       '/storage-load', 'loadgen', '-gateway=api-gateway:28080',
                                       '-keys=10000', '-read-rps=10000', '-step=60s', '-timeout=1s',
                                       '-inflight=4096', '-catch-up'])
        self.assertEqual([call.args[0] for call in run.call_args_list], commands)

    def test_bench(self):
        for preset, region_b in [('single', ''), ('dual', 'api-gateway-b running\n')]:
            with self.subTest(preset=preset):
                self.bench(preset, region_b + 'api-gateway running\noractl running healthy\nloadgen exited\n')

    def test_bench_refuses_unready_or_wrong_topology(self):
        gateway = 'api-gateway running\n'
        ready = gateway + 'oractl running healthy\n'
        for preset, current in [('single', ''), ('single', gateway + 'oractl running unhealthy\n'),
                                ('single', ready + 'api-gateway-b exited\n'), ('dual', ready),
                                ('dual', ready + 'api-gateway-b exited\n'),
                                ('single', 'api-gateway exited\noractl running healthy\n')]:
            with self.subTest(preset=preset, current=current):
                self.bench(preset, current, error='проверь PLAY_PRESET')

    def test_bench_refuses_active_load(self):
        for state in ('running', 'paused', 'restarting'):
            with self.subTest(state=state):
                self.bench('single', f'api-gateway running\noractl running healthy\nloadgen {state}\n',
                           error='генератор уже работает')

    def test_regions(self):
        for preset, regions in [('single', 'a'), ('dual', 'ab')]:
            result = config(preset, ORACACHE_IMAGE='custom:local')
            self.assertEqual(result.returncode, 0, result.stderr)
            services = json.loads(result.stdout)['services']
            self.assertFalse({'users', 'postgres', 'loadgen'} & services.keys())
            cp = services['cp-api']
            topology = json.loads(Path(cp['volumes'][0]['source']).read_text())
            self.assertEqual(topology['partition_count'], 1)
            self.assertEqual([r['id'] for r in topology['regions']], ['region-'+r for r in regions])
            voters = {f'{r}-{i}' for r in regions for i in range(1, 4)}
            self.assertEqual({n['id'] for n in topology['nodes']}, voters)
            self.assertEqual({s for s, v in services.items() if (v.get('entrypoint') or [''])[0] == '/storage-node'}, voters)
            for group in topology['partitions']:
                self.assertEqual(group['partition_id'], 0)
                self.assertEqual(len(group['replica_node_ids']), 3)
                for name in group['replica_node_ids']:
                    node = services[name]
                    self.assertEqual(node['image'], 'custom:local')
                    flags = node['entrypoint'] + node['command']
                    self.assertIn('--group-id=' + group['group_id'], flags)
                    self.assertEqual('--replication-target-region=region-b' in flags,
                                     preset == 'dual' and name.startswith('a'))
            self.assertEqual('REGION_B' in services['oractl']['environment'], preset == 'dual')
            self.assertEqual('api-gateway-b' in services, preset == 'dual')
            self.assertEqual('region-b' in str(services['oractl']['healthcheck']), preset == 'dual')
            prom = Path(services['prometheus']['volumes'][0]['source']).read_text()
            self.assertEqual('region-b' in prom, preset == 'dual')
            for service in services.values():
                for port in service.get('ports', []):
                    self.assertEqual(port['host_ip'], '127.0.0.1')

    def test_social(self):
        for preset in ('single', 'dual'):
            for mode in ('direct', 'cache', 'both'):
                result = config(preset, '--load', SOCIAL_MODE=mode, SOCIAL_USERS='15',
                                SOCIAL_READS='0', SOCIAL_WRITES='12', SOCIAL_DISTRIBUTION='uniform',
                                SOCIAL_SEED='18446744073709551615', SOCIAL_PHASE='30s', PLAY_NAME='check')
                self.assertEqual(result.returncode, 0, result.stderr)
                project = json.loads(result.stdout)
                self.assertEqual(project['name'], 'ora-sandbox-check')
                services = project['services']
                load = services['loadgen']
                self.assertEqual(load['entrypoint'], ['/social-load'])
                self.assertEqual(services['users']['entrypoint'], ['/users'])
                self.assertEqual(services['users']['command'], ['-users=15', '-batch-shards=1'])
                self.assertEqual(load['command'], ['-url=http://users:8080', '-h2c', '-users=15',
                                 '-reads=0', '-writes=12', '-seed=18446744073709551615',
                                 '-distribution=uniform', '-phase=30s', '-mode=' + mode])
                self.assertEqual(set(load['depends_on']), {'oractl', 'users'})
                self.assertTrue(all(d['condition'] == 'service_healthy' for d in load['depends_on'].values()))
                for name in ('postgres', 'loadgen', 'users'):
                    self.assertNotIn('ports', services[name])

    def test_invalid(self):
        self.assertNotEqual(config('unknown').returncode, 0)
        for env in [dict(SOCIAL_READS='0', SOCIAL_WRITES='0'), dict(SOCIAL_READS='-1'),
                    dict(SOCIAL_WRITES='1000001'), dict(SOCIAL_MODE='off'), dict(SOCIAL_MODE=''), dict(SOCIAL_USERS='1'),
                    dict(SOCIAL_DISTRIBUTION='random'), dict(SOCIAL_SEED='18446744073709551616'),
                    dict(SOCIAL_PHASE='0ms'), dict(SOCIAL_PHASE='3'), dict(PLAY_NAME='../demo'),
                    dict(GRAFANA_PORT='12340-12342'), dict(GRAFANA_PORT='65536'), dict(GATEWAY_PORT='16000', GRAFANA_PORT='16000')]:
            with self.subTest(env=env):
                result = config('single', '--load', **env)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn('Traceback', result.stderr)
