"""Offline: mise exec helm@3.19.0 -- python deploy/env/test.py (PyYAML)."""
from pathlib import Path
import json
import subprocess
import yaml

chart = Path(__file__).resolve().parent
host = 'test.adapter.localhost'
image = 'registry:5000/adapter:test'


def render(**values):
    args = ['helm', 'template', 'kcli', str(chart), '-n', 'kcli-test']
    for key, value in dict({'image': image, 'host': host}, **values).items():
        args.extend(['--set-string', f'{key}={value}'])
    return subprocess.run(args, capture_output=True, text=True)


for backend, port in [('postgres', 5432), ('mongodb', 27017)]:
    for phase in ['database', 'ready', 'drain', 'paused']:
        result = render(backend=backend, phase=phase)
        assert result.returncode == 0, result.stderr
        docs = list(yaml.safe_load_all(result.stdout))
        objects = {(doc['kind'], doc['metadata']['name']): doc for doc in docs}
        assert len(objects) == len(docs)
        assert sum(doc['kind'] in ('Deployment', 'StatefulSet') for doc in docs) == 2
        for kind, name, running in [('StatefulSet', 'database', phase != 'paused'),
                                    ('Deployment', 'adapter', phase in ('ready', 'drain'))]:
            spec = objects[kind, name]['spec']
            assert spec['replicas'] == int(running)
            labels = spec['template']['metadata']['labels']
            assert labels['app.kubernetes.io/component'] == name
            selector = objects['Service', name]['spec']['selector']
            assert selector == spec['selector']['matchLabels']
            assert selector.items() <= labels.items()
            container, = spec['template']['spec']['containers']
            assert 'readinessProbe' in container
            if name == 'database':
                claim, = spec['volumeClaimTemplates']
                assert claim['metadata']['name'] == 'data'
                assert claim['metadata']['labels']['app.kubernetes.io/component'] == 'database'
                assert spec['persistentVolumeClaimRetentionPolicy'] == {'whenDeleted': 'Retain', 'whenScaled': 'Retain'}
                policy = objects['NetworkPolicy', name]['spec']
                assert policy['podSelector']['matchLabels'] == selector
                rule, = policy['ingress']
                assert rule['ports'] == [{'protocol': 'TCP', 'port': port}]
                assert rule['from'] == [{'podSelector': {'matchLabels': objects['Service', 'adapter']['spec']['selector']}}]
            else:
                assert container['image'] == image
        routes = [doc['spec'] for doc in docs if doc['kind'] == 'Ingress']
        assert len(routes) == int(phase == 'ready')
        if routes:
            assert routes[0]['rules'][0]['host'] == host
            assert routes[0]['tls'] == [{'hosts': [host], 'secretName': 'kcli-tls'}]
            annotations = objects['Service', 'adapter']['metadata']['annotations']
            assert annotations['traefik.ingress.kubernetes.io/service.serversscheme'] == 'h2c'
        for addons in ['none', 'monitoring', 'lab']:
            rendered = render(backend=backend, phase=phase, addons=addons)
            assert rendered.returncode == 0, rendered.stderr
            manifests = list(yaml.safe_load_all(rendered.stdout))
            if phase != 'ready' or addons == 'none':
                # Offline renders generate a fresh PostgreSQL password.
                if backend == 'postgres':
                    secret, = [d for d in manifests if d['kind'] == 'Secret']
                    secret['data']['password'] = objects['Secret', 'database-password']['data']['password']
                assert manifests == docs
                continue
            resources = {(d['kind'], d['metadata']['name']): d for d in manifests}
            assert len(resources) == len(manifests)
            expected = {(kind, name) for name in ['prometheus', 'grafana']
                        for kind in ['Deployment', 'Service', 'NetworkPolicy', 'ConfigMap']}
            expected.update([('Ingress', 'monitoring'), ('NetworkPolicy', 'adapter-addons')])
            if addons == 'lab':
                expected.update((kind, 'toxiproxy') for kind in ['Deployment', 'Service', 'NetworkPolicy', 'ConfigMap'])
                expected.update((kind, 'lab-worker') for kind in ['Deployment', 'NetworkPolicy'])
            assert resources.keys() - objects.keys() == expected, addons
            assert objects.keys() <= resources.keys()
            assert resources['NetworkPolicy', 'database'] == objects['NetworkPolicy', 'database']
            for kind, name in expected:
                obj = resources[kind, name]
                labels = obj['metadata']['labels']
                assert labels['app.kubernetes.io/instance'] == 'kcli'
                assert labels['app.kubernetes.io/component'] == name
                if kind != 'Deployment':
                    continue
                pod = obj['spec']['template']
                assert pod['metadata']['labels'] == labels == obj['spec']['selector']['matchLabels']
                assert resources['NetworkPolicy', name]['spec']['podSelector']['matchLabels'] == labels
                assert not pod['spec']['automountServiceAccountToken']
                assert all('configMap' in v or 'emptyDir' in v for v in pod['spec'].get('volumes', []))
                container, = pod['spec']['containers']
                if name == 'lab-worker':
                    assert container['command'] == ['node', '-e', 'setInterval(() => {}, 60000)']
                    assert 'args' not in container and 'initContainers' not in pod['spec']
                else:
                    assert resources['Service', name]['spec']['selector'] == labels
                    assert 'readinessProbe' in container
            route = resources['Ingress', 'monitoring']['spec']
            assert resources['Ingress', 'adapter'] == objects['Ingress', 'adapter']
            assert route['tls'] == routes[0]['tls'] and route['rules'][0]['host'] == host
            assert {p['path']: p['backend']['service']['name'] for p in route['rules'][0]['http']['paths']} == {
                '/grafana/': 'grafana', '/prometheus/': 'prometheus'}
            def deployment(name):
                return resources['Deployment', name]['spec']['template']['spec']['containers'][0]

            def sources(name):
                rule, = resources['NetworkPolicy', name]['spec']['ingress']
                return rule['from']

            def peer(name):
                return {'podSelector': resources['NetworkPolicy', name]['spec']['podSelector']}

            traefik, = objects['NetworkPolicy', 'adapter']['spec']['ingress'][0]['from']
            assert sources('grafana') == [traefik]
            assert sources('prometheus') == [traefik, peer('grafana')]
            assert sources('adapter-addons') == ([peer('prometheus')] + ([peer('toxiproxy')] if addons == 'lab' else []))
            assert resources['NetworkPolicy', 'adapter-addons']['spec']['podSelector'] == peer('adapter')['podSelector']
            assert f'--web.external-url=https://{host}:8443/prometheus/' in deployment('prometheus')['args']
            assert '--web.route-prefix=/prometheus' in deployment('prometheus')['args']
            env = {v['name']: v['value'] for v in deployment('grafana')['env']}
            assert env['GF_SERVER_ROOT_URL'] == f'https://{host}:8443/grafana/'
            assert env['GF_SERVER_SERVE_FROM_SUB_PATH'] == 'true'
            assert env['GF_AUTH_ANONYMOUS_ORG_ROLE'] == 'Viewer'
            scrape, = yaml.safe_load(resources['ConfigMap', 'prometheus']['data']['prometheus.yml'])['scrape_configs']
            assert scrape['metrics_path'] == '/metrics' and scrape['static_configs'] == [{'targets': ['adapter:2113']}]
            config = resources['ConfigMap', 'grafana']['data']
            assert yaml.safe_load(config['prometheus.yml'])['datasources'][0]['url'] == 'http://prometheus:9090/prometheus'
            assert json.loads(config['adapter.json'])['panels']
            if addons == 'lab':
                assert sources('toxiproxy') == [peer('lab-worker')]
                assert resources['NetworkPolicy', 'lab-worker']['spec']['ingress'] == []
                proxy, = json.loads(resources['ConfigMap', 'toxiproxy']['data']['proxies.json'])
                assert proxy['upstream'] == 'adapter:2113' and 'toxics' not in proxy
        print(backend, phase, 'default/none/monitoring/lab OK')

for invalid in [dict(addons='all'), dict(backend='mysql'), dict(phase='running'), dict(image='registry:5000/adapter'), dict(host='https://invalid')]:
    assert render(**invalid).returncode != 0, invalid
print('Invalid values rejected')
