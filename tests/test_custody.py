"""custody: qmd holds a file only while the archive holds its current bytes."""

import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

from qmd2.state import State

ACCOUNTS = Path(__file__).with_name('accounts.json')


@pytest.fixture
def store(tmp_path):
    """A state database, a notes root, and the accounts file that names that root."""
    notes = tmp_path / 'notes'
    notes.mkdir()
    accounts = json.loads(ACCOUNTS.read_text()) | {'file_roots': {'notes': str(notes)}}
    accounts_path = tmp_path / 'accounts.json'
    accounts_path.write_text(json.dumps(accounts))
    home = tmp_path / 'store'
    checkpoint(home, 'files:notes', {})
    return dict(
        root=tmp_path,
        home=home,
        notes=notes,
        accounts=accounts_path,
    )


def checkpoint(home, key, value):
    state = State(home, writable=True)
    state.set(key, value)
    state.commit()
    state.db.close()


def custody(store, *paths, json_output=False):
    env = dict(os.environ, HOME=str(store['root']), QMD2_ACCOUNTS=str(store['accounts']))
    return subprocess.run(
        [
            sys.executable,
            '-m',
            'qmd2.cli',
            '--home',
            str(store['home']),
            'custody',
            *(['--json'] if json_output else []),
            *map(str, paths),
        ],
        capture_output=True,
        text=True,
        env=env,
    )


def judged(store, *paths):
    """The exit code and rows of one JSON custody run."""
    result = custody(store, *paths, json_output=True)
    assert result.stderr == '', result.stderr
    return result.returncode, json.loads(result.stdout)['files']


def held_note(store, name='note.md'):
    note = store['notes'] / name
    note.write_text('synthetic lighthouse\n')
    st = note.stat()
    checkpoint(
        store['home'],
        'files:notes',
        {
            name: dict(
                facts=[st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns],
                ctx=dict(
                    root='notes',
                    relative=name,
                    raw_sha256=hashlib.sha256(note.read_bytes()).hexdigest(),
                ),
            )
        },
    )
    return note


def test_a_session_is_held_only_at_its_checkpoint(store):
    session = store['root'] / 'agents/pi/sessions/synthetic.jsonl'
    session.parent.mkdir(parents=True)
    session.write_text('{"synthetic": "first turn"}\n')
    st = session.stat()
    checkpoint(store['home'], 'session:' + str(session), dict(inode=st.st_ino, offset=st.st_size))
    code, rows = judged(store, session)
    assert rows == [dict(path=str(session), state='held', id='pi:synthetic')]
    assert code == 0
    with session.open('a') as out:
        out.write('{"synthetic": "second turn"}\n')
    code, rows = judged(store, session)
    assert (rows[0]['state'], rows[0]['id'], code) == ('behind', 'pi:synthetic', 3)
    replacement = session.with_name('replacement')
    replacement.write_bytes(session.read_bytes())
    os.replace(replacement, session)
    assert session.stat().st_ino != st.st_ino
    code, rows = judged(store, session)
    assert (rows[0]['state'], code) == ('behind', 3)


def test_a_note_is_held_only_while_its_bytes_match(store):
    note = held_note(store)
    code, rows = judged(store, note)
    assert rows == [dict(path=str(note), state='held', id='file:notes:note.md')]
    assert code == 0
    note.write_text('synthetic lighthouse edited\n')
    code, rows = judged(store, note)
    assert (rows[0]['state'], rows[0]['id'], code) == ('behind', 'file:notes:note.md', 3)


def test_excluded_files_and_unknown_paths_are_never_held(store):
    credential = store['notes'] / '.env'
    credential.write_text('SYNTHETIC=synthetic\n')
    rebuildable = store['notes'] / 'node_modules' / 'a.js'
    rebuildable.parent.mkdir()
    rebuildable.write_text('synthetic code\n')
    never = store['notes'] / 'never-seen.md'
    never.write_text('synthetic never seen\n')
    outside = store['root'] / 'outside.md'
    outside.write_text('synthetic outside every root\n')
    code, rows = judged(store, credential, rebuildable, never, outside)
    assert [row['state'] for row in rows] == ['excluded', 'excluded', 'unknown', 'unknown']
    assert all(row['id'] is None for row in rows)
    assert code == 3


def test_a_directory_is_walked_and_never_a_row(store):
    note = held_note(store)
    nested = store['notes'] / 'sub'
    nested.mkdir()
    (nested / '.env').write_text('SYNTHETIC=synthetic\n')
    (nested / 'other.md').write_text('synthetic other\n')
    outside = store['root'] / 'outside.md'
    outside.write_text('synthetic outside every root\n')
    (store['notes'] / 'link.md').symlink_to(outside)
    code, rows = judged(store, store['notes'])
    assert [row['path'] for row in rows] == [
        str(note),
        str(nested / '.env'),
        str(nested / 'other.md'),
    ]
    assert [row['state'] for row in rows] == ['held', 'excluded', 'unknown']
    assert code == 3


def test_text_output_and_exit_codes(store):
    note = held_note(store)
    result = custody(store, note)
    assert result.returncode == 0
    assert result.stdout == f'held  {note}\nheld 1, not held 0\n'
    note.write_text('synthetic lighthouse changed\n')
    result = custody(store, note)
    assert result.returncode == 3
    assert result.stdout == f'behind  {note}\nheld 0, not held 1\n'
    missing = custody(store, store['notes'] / 'gone.md')
    assert missing.returncode == 2 and 'no such path' in missing.stderr


def test_a_run_leaves_the_state_database_alone(store):
    note = held_note(store)
    database = store['home'] / 'state.sqlite'
    before = (database.read_bytes(), database.stat().st_mtime_ns)
    assert judged(store, note)[0] == 0
    assert judged(store, store['notes'])[0] == 0
    assert (database.read_bytes(), database.stat().st_mtime_ns) == before


def test_an_in_place_rewrite_of_a_session_is_behind(store):
    session = store['root'] / 'agents/pi/sessions/synthetic.jsonl'
    session.parent.mkdir(parents=True)
    session.write_text('{"synthetic": "first turn"}\n')
    st = session.stat()
    tail = hashlib.sha256(session.read_bytes()[-64:]).hexdigest()
    cp = dict(inode=st.st_ino, offset=st.st_size, tail=tail)
    checkpoint(store['home'], 'session:' + str(session), cp)
    assert judged(store, session)[0] == 0
    with session.open('r+') as out:
        out.write('{"synthetic": "other turn"}\n')
    assert session.stat().st_ino == st.st_ino and session.stat().st_size == st.st_size
    code, rows = judged(store, session)
    assert (rows[0]['state'], code) == ('behind', 3)


def test_unreadable_files_and_unlistable_directories_are_never_held(store):
    note = held_note(store)
    locked = store['notes'] / 'locked'
    locked.mkdir()
    (locked / 'inside.md').write_text('synthetic inside\n')
    locked.chmod(0)
    try:
        code, rows = judged(store, store['notes'])
        assert [(row['path'], row['state']) for row in rows] == [
            (str(note), 'held'),
            (str(locked), 'unknown'),
        ]
        assert code == 3
    finally:
        locked.chmod(0o755)
    note.chmod(0)
    try:
        code, rows = judged(store, note)
        assert (rows[0]['state'], code) == ('unknown', 3)
    finally:
        note.chmod(0o644)


def test_a_note_from_before_raw_sha256_is_held_while_its_facts_match(store):
    note = store['notes'] / 'old.md'
    note.write_text('synthetic old note\n')
    st = note.stat()
    facts = [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]
    checkpoint(store['home'], 'files:notes', {'old.md': facts})
    code, rows = judged(store, note)
    assert (rows[0]['state'], rows[0]['id'], code) == ('held', 'file:notes:old.md', 0)
    note.write_text('synthetic old note edited\n')
    code, rows = judged(store, note)
    assert (rows[0]['state'], code) == ('behind', 3)
