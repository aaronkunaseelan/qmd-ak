"""Real CLI/filesystem edge: each successful read appends one bounded log line, never the query."""

import base64
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from email.message import EmailMessage
from pathlib import Path

from qmd2.doc import dumps
from qmd2.ingestd import Ingestd

QUERY = 'harbor'
DAYS = (13, 15)
FIELDS = {'at', 'verb', 'caller', 'via', 'keys', 'times', 'n'}


def build(tmp_path):
    """A gmail store with two synthetic items; the CLI reads it through QMD2_HOME."""
    home = tmp_path / 'home'
    daemon = Ingestd(home, remote=False)
    for day in DAYS:
        message = EmailMessage()
        message['Subject'], message['From'] = 'Synthetic harbor', 'sender@example.test'
        message.set_content(f'harbor line {day}')
        raw = dumps(
            dict(
                id=str(day),
                threadId='shared',
                internalDate=str(
                    int(datetime(2026, 8, day, tzinfo=timezone.utc).timestamp() * 1000)
                ),
                raw=base64.urlsafe_b64encode(message.as_bytes()).decode(),
            )
        ).encode()
        daemon.record('gmail', raw, dict(account='synthetic', key=str(day)))
    daemon.commit()
    return home


def run(home, state, *args, **environment):
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in ('QMD_CALLER', 'QMD_UNTIL', 'QMD_NOT_ORIGIN', 'SSH_CONNECTION')
    }
    env.update(QMD2_HOME=str(home), XDG_STATE_HOME=str(state), **environment)
    return subprocess.run(
        [sys.executable, '-m', 'qmd2.cli', *args], capture_output=True, text=True, env=env
    )


def log_lines(state):
    path = Path(state) / 'qmd2' / 'reads.jsonl'
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def test_search_and_get_append_one_line_each(tmp_path):
    home, state = build(tmp_path), tmp_path / 'state'
    found = run(home, state, 'search', QUERY, '--json')
    assert found.returncode == 0, found.stderr
    rows = json.loads(found.stdout)
    assert len(rows) == len(DAYS)
    lines = log_lines(state)
    assert len(lines) == 1
    entry = lines[0]
    assert set(entry) == FIELDS
    assert entry['verb'] == 'search' and entry['n'] == len(rows)
    assert entry['keys'] == [row['id'] for row in rows]
    assert entry['times'] == [row['time'] for row in rows]
    assert entry['via'] == 'local' and entry['caller']
    assert datetime.fromisoformat(entry['at']).tzinfo == timezone.utc

    got = run(home, state, 'get', 'gmail:synthetic:15')
    assert got.returncode == 0, got.stderr
    lines = log_lines(state)
    assert [line['verb'] for line in lines] == ['search', 'get']
    assert lines[1]['keys'] == ['gmail:synthetic:15'] and lines[1]['n'] == 1
    assert lines[1]['times'][0].startswith('2026-08-15')
    logged = (state / 'qmd2' / 'reads.jsonl').read_text()
    assert QUERY not in logged and 'Synthetic harbor' not in logged and 'harbor line' not in logged


def test_env_caller_names_the_caller(tmp_path):
    home, state = build(tmp_path), tmp_path / 'state'
    assert run(home, state, 'search', QUERY, QMD_CALLER='probe').returncode == 0
    assert log_lines(state)[0]['caller'] == 'probe'


def test_failed_and_non_read_verbs_log_nothing(tmp_path):
    home, state = build(tmp_path), tmp_path / 'state'
    assert run(home, state, 'get', 'gmail:synthetic:404').returncode == 3
    assert run(home, state, 'contract', 'qmd.status.v1').returncode == 0
    assert log_lines(state) == [] and not (state / 'qmd2').exists()


def test_unwritable_log_dir_leaves_output_and_exit_code_alone(tmp_path):
    home = build(tmp_path)
    readable = run(home, tmp_path / 'state', 'search', QUERY, '--json')
    blocked = tmp_path / 'blocked'
    blocked.write_text('not a directory')
    result = run(home, blocked / 'qmd2', 'search', QUERY, '--json')
    assert readable.returncode == result.returncode == 0, result.stderr
    assert result.stderr == readable.stderr
    # The rank score carries the read's own clock, so compare what was printed, not the floats.
    assert [row['id'] for row in json.loads(result.stdout)] == [
        row['id'] for row in json.loads(readable.stdout)
    ]
    assert len(log_lines(tmp_path / 'state')) == 1


def test_rotation_keeps_one_previous_file(tmp_path):
    home, state = build(tmp_path), tmp_path / 'state'
    path = state / 'qmd2' / 'reads.jsonl'
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open('wb') as full:
        full.truncate(20 * 1024**2 + 1)
    assert run(home, state, 'search', QUERY).returncode == 0
    previous = path.with_name('reads.jsonl.1')
    assert previous.stat().st_size == 20 * 1024**2 + 1
    assert len(log_lines(state)) == 1
    assert run(home, state, 'search', QUERY).returncode == 0
    assert sorted(p.name for p in path.parent.iterdir()) == ['reads.jsonl', 'reads.jsonl.1']
    assert previous.stat().st_size == 20 * 1024**2 + 1
    assert len(log_lines(state)) == 2
