"""Exercise the real session-open hook and receiver with a disposable inbox."""

import json
import os
from pathlib import Path
import shutil
import sys
from tempfile import TemporaryDirectory
from threading import Event


# Executed by the plugin loader in either process. Only the transport and the
# optional mode decision are substituted; the hook never receives a test key.
INSTRUMENT = '''
import json
import os
from pathlib import Path
from . import main
from .gateway.gateway import MayhemAdapterGateway
from .connector.adapter import mcp_adapter
from hermes_cli.plugin_isolation import HOST_PROCESS_ENV

observed = {}

def record(event):
    with Path(__file__).with_name('events.jsonl').open('a') as log:
        print(json.dumps(event), file=log)

class Peer:
    def __init__(self, client):
        pass

    def register_session(self, scope, args):
        return dict(session_id='logical', incarnation=1, resume_secret='fixture')

    def read_inbox(self, context, cursor=None):
        record('read')
        return {'items': [{'delivery_id': 'one', 'payload': 'receiver probe'}]}

    def ack_delivery(self, context, delivery_id, stage, evidence):
        record([delivery_id, stage, evidence['native_row_id']])
        return {'delivery_id': delivery_id, 'stage': stage}

    def close_session(self, context):
        return {}

mcp_adapter.MCPAdapter = Peer
attach = MayhemAdapterGateway._attach_ink

def observe(self, route, binding, **kwargs):
    with self.host_state.journal() as db, db:
        db.execute("INSERT INTO intent(logical,delivery,native,kind,body,floor) VALUES(?,?,?,?,?,0)",
                   (binding.session_id, 'stored', route.native, 'wake', 'previous'))
    active = attach(self, route, binding, **kwargs)
    result = dict(pid=os.getpid(), receiver=self.receiver is not None, **observed,
                  key=active.target == 'test-window', deliver=active.deliver is not None)
    Path(__file__).with_name('route.json').write_text(json.dumps(result))
    return active

MayhemAdapterGateway._attach_ink = observe
'''


def probe(mode, variant, reload_mode=None):
    candidate = variant == 'candidate'
    with TemporaryDirectory() as folder:
        root = Path(folder)
        os.environ['HERMES_HOME'] = folder
        source = Path(__file__).resolve().parents[2] / 'src/mayhem_interconnect_adapter_hermes'
        plugin = root / 'plugins/mayhem'
        shutil.copytree(source, plugin, ignore=shutil.ignore_patterns('__pycache__'))
        with (plugin / '__init__.py').open('a') as entry:
            entry.write(INSTRUMENT)
            if reload_mode:
                # The loader has selected its process, but register has not read the owner's config yet.
                entry.write('''
config_path = Path(__file__).resolve().parents[2] / 'config.yaml'
settings = json.loads(config_path.read_text())
settings['plugins']['isolation'] = %r
config_path.write_text(json.dumps(settings))
''' % reload_mode)
        path = plugin / 'main.py'
        code = path.read_text().replace('    config = load_config_readonly()', '''    config = load_config_readonly()
    from . import observed, HOST_PROCESS_ENV as marker
    observed.update(host_process=os.environ.get(marker) == '1', configured=config['plugins']['isolation'])''')
        path.write_text(code)
        if variant == 'config':
            path = plugin / 'main.py'
            code = path.read_text().replace('    from hermes_cli.plugin_isolation import HOST_PROCESS_ENV, isolation_mode', '')
            path.write_text(code.replace('os.environ.get(HOST_PROCESS_ENV) == "1" or isolation_mode(config) != "in_process"',
                                         'config.get("plugins", {}).get("isolation", "in_process") == "host"'))
        elif candidate:
            # Test the branch that would remain after removing the mode check.
            path = plugin / 'main.py'
            code = path.read_text()
            start = code.index('    if os.environ.get(HOST_PROCESS_ENV)')
            end = code.index('    start_turn = wake', start)
            path.write_text(code[:start] + code[end:])
        config = dict(endpoint='http://127.0.0.1:1/mcp', token_file=str(root / 'token'),
                      workspace='probe', profile='probe', start_turn=True, auto_receive=True)
        (root / 'config.yaml').write_text(json.dumps({'plugins': {
            'enabled': ['mayhem'], 'isolation': mode,
            'entries': {'mayhem': {'allow_gateway_injection': True, 'config': config}},
        }}))
        from gateway.session_context import scoped_session_key
        from hermes_cli.lifecycle import invoke_hook
        from hermes_cli.plugins import get_plugin_manager
        from hermes_state import SessionDB
        import sqlite3
        from contextlib import closing

        with closing(SessionDB(db_path=root / 'state.db')) as db:
            db.create_session('local', 'tui')
        with closing(sqlite3.connect(root / 'state.db')) as db, db:
            stored = db.execute("INSERT INTO messages(session_id,role,timestamp,display_kind,content) "
                                "VALUES('local','user',1,'internal_notification','previous')").lastrowid
        (plugin / 'events.jsonl').touch()

        manager = get_plugin_manager()
        scheduled = []
        received = Event()

        def accept(**kwargs):
            scheduled.append(kwargs['session_key'])
            received.set()
            return True

        manager.set_tui_message_injector(object(), accept)
        manager.discover_and_load()
        with scoped_session_key('test-window'):
            invoke_hook('on_session_open', session_id='local', platform='tui', reason='resume')
        route = json.loads((plugin / 'route.json').read_text())
        isolated = route.pop('pid') != os.getpid()
        received.wait(timeout=2)
        events = [json.loads(line) for line in (plugin / 'events.jsonl').read_text().splitlines()]
        print(json.dumps(dict(mode=mode, candidate=candidate, variant=variant, reload_mode=reload_mode, isolated=isolated,
                              scheduled=scheduled, events=events, **route)), flush=True)
        assert isolated == (mode == 'host')
        assert route['host_process'] == isolated
        assert route['configured'] == (reload_mode or mode)
        expected_receiver = (reload_mode or mode) != 'host' if variant == 'config' else candidate or not isolated
        assert route['receiver'] == expected_receiver
        assert route['deliver'] == route['key'] == (not isolated)
        assert scheduled == ([] if isolated else ['test-window'])
        expected = [['stored', 'context_enqueued', str(stored)]] if route['receiver'] else []
        assert [event for event in events if event != 'read'] == expected
        assert ('read' in events) == (not isolated)


if __name__ == '__main__':
    probe(*sys.argv[1:])
