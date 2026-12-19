"""Run in a disposable Hermes container; never send to a real client."""

import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory


def probe(mode, grant):
    with TemporaryDirectory() as folder:
        root = Path(folder)
        os.environ['HERMES_HOME'] = folder
        plugin = root / 'plugins' / 'surface-probe'
        plugin.mkdir(parents=True)
        (root / 'config.yaml').write_text(json.dumps({'plugins': {
            'enabled': ['surface-probe'], 'isolation': mode,
            'entries': {'surface-probe': {'allow_gateway_injection': grant}},
        }}))
        (plugin / 'plugin.yaml').write_text('''name: surface-probe
version: 1.0.0
description: Disposable host surface probe
kind: standalone
provides_hooks: [on_session_open]
''')
        (plugin / '__init__.py').write_text('''
import json
import os
from pathlib import Path

def register(ctx):
    ctx.register_cli_command('surface-probe', 'Check CLI registration', lambda parser: None)
    def opened(**kwargs):
        from gateway.session_context import bound_session_key, get_session_env
        from hermes_cli.config import load_config_readonly
        config = load_config_readonly().get('plugins', {})
        result = {'pid': os.getpid(), 'configured': config.get('isolation'),
                  'bound': bound_session_key() == 'test-window',
                  'environment': get_session_env('HERMES_SESSION_KEY') == 'test-window',
                  'hook_key': kwargs.get('session_key') == 'test-window',
                  'has_mode': callable(getattr(ctx, 'isolation_mode', None)),
                  'has_permission_query': callable(getattr(ctx, 'can_inject_message', None))}
        try:
            result['accepted'] = ctx.inject_message('local probe', session_key='test-window')
        except Exception as error:
            result['error'] = type(error).__name__
        Path(__file__).with_name('observation.json').write_text(json.dumps(result))
    ctx.register_hook('on_session_open', opened)
''')
        from hermes_cli.lifecycle import invoke_hook
        from hermes_cli.plugins import get_plugin_manager
        from gateway.session_context import scoped_session_key
        manager = get_plugin_manager()
        scheduled = []

        def accept(**kwargs):
            scheduled.append(kwargs['session_key'])
            return True

        manager.set_tui_message_injector(object(), accept)
        manager.discover_and_load()
        with scoped_session_key('test-window'):
            invoke_hook('on_session_open', session_id='local', platform='tui', reason='resume')
        observation = json.loads((plugin / 'observation.json').read_text())
        isolated = observation.pop('pid') != os.getpid()
        cli = 'surface-probe' in manager._cli_commands
        print(json.dumps(dict(mode=mode, isolated=isolated, grant=grant, cli=cli,
                              scheduled=scheduled, **observation)), flush=True)
        assert isolated == (mode == 'host')
        assert cli == (mode == 'in_process')
        assert scheduled == (['test-window'] if observation.get('accepted') else [])
        assert observation.get('accepted', False) == grant
        if not isolated:
            assert observation['bound']


if __name__ == '__main__':
    probe(sys.argv[1], sys.argv[2] == 'true')
