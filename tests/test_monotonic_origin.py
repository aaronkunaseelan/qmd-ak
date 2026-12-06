"""monotonic() has no meaningful zero: a fresh VM reads well under each interval, so a 'never happened' mark is -inf."""

import time

from qmd2 import ingestd
from qmd2.ingestd import Ingestd


def close(daemon):
    daemon.upload_pool.shutdown()
    daemon.state.db.close()
    daemon.lock.close()


def test_first_sessions_walk_on_a_young_clock_starts(tmp_path, monkeypatch):
    walks = []
    monkeypatch.setattr(time, 'monotonic', lambda: 0.3)
    monkeypatch.setattr(ingestd, 'inventory', lambda: (walks.append(1) or ([], {})))
    daemon = Ingestd(tmp_path, remote=False)
    try:
        daemon.sessions()
        assert walks == [1]
        assert daemon.last_walk == 0.3
    finally:
        close(daemon)


def test_first_turn_on_a_young_clock_runs_maintenance(tmp_path, monkeypatch):
    ran = []
    monkeypatch.setattr(time, 'monotonic', lambda: 0.3)
    daemon = Ingestd(tmp_path, remote=False)
    try:
        monkeypatch.setattr(daemon.packs, 'maintenance', lambda **kwargs: ran.append(kwargs))
        for name in ('request', 'fetch', 'sessions', 'spool', 'attachment_outcomes', 'cleanup_spool'):
            monkeypatch.setattr(daemon, name, lambda *args, **kwargs: None)
        for walker in (daemon.file_walker, daemon.repo_walker):
            monkeypatch.setattr(walker, 'turn', lambda *args: None)
        daemon.turn()
        assert ran == [dict(max_uploads=0, sync=False)]
        assert daemon.last_maintenance == 0.3
    finally:
        close(daemon)
