"""Offline: mise exec helm@3.19.0 -- python deploy/env/test.py (PyYAML)."""
from pathlib import Path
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
        print(backend, phase, 'OK')

for invalid in [dict(backend='mysql'), dict(phase='running'), dict(image='registry:5000/adapter'), dict(host='https://invalid')]:
    assert render(**invalid).returncode != 0, invalid
print('Invalid values rejected')
