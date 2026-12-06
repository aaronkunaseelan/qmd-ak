"""Read-only custody: is every byte of these files archived, as the files are now?"""

import hashlib
import os
import stat
from pathlib import Path

from .ingestd import append_state
from .sources import files, sessions
from .state import State

HELD, BEHIND, EXCLUDED, UNKNOWN = 'held', 'behind', 'excluded', 'unknown'


def sha256(path):
    digest = hashlib.sha256()
    with path.open('rb') as body:
        while chunk := body.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def session_id(path, runtime):
    """The item id the sessions parser gives this file's entries."""
    ctx = sessions.context(path, runtime)
    item = f"{ctx['runtime']}:{ctx['session']}"
    if ctx['host'] != sessions.HOST:
        item = f"{ctx['runtime']}:{ctx['host']}:{ctx['session']}"
    return item + (':' + ctx['agent'] if ctx.get('agent') else '')


def session_state(state, path, st):
    for runtime, root in sessions.ROOTS:
        if path.is_relative_to(root):
            checkpoint = state.get('session:' + str(path)) or {}
            if not checkpoint:
                return UNKNOWN, None
            identifier = session_id(path, runtime)
            current = checkpoint.get('inode') == st.st_ino
            current = current and append_state(path, checkpoint, st) == 'unchanged'
            return (HELD if current else BEHIND), identifier
    return None


def notes_state(state, path):
    for name, root in files.ROOTS:
        if not path.is_relative_to(root):
            continue
        relative = path.relative_to(root).as_posix()
        identifier = 'file:' + name + ':' + relative
        entry = (state.get('files:' + name) or {}).get(relative)
        if files.excluded_path(relative):
            return EXCLUDED, None
        if isinstance(entry, dict) and entry.get('ctx', {}).get('raw_sha256') == sha256(path):
            return HELD, identifier
        if files.credential_name(path):
            return EXCLUDED, None
        # An entry from before raw_sha256 is the facts list written once its bytes were recorded;
        # the files source still skips the file while its facts match, so custody agrees.
        if isinstance(entry, list) and entry == files.file_facts(path, path.lstat()):
            return HELD, identifier
        return (BEHIND, identifier) if entry else (UNKNOWN, None)
    return None


def judge(state, path):
    """A file that cannot be read, or a directory that cannot be listed, is never held."""
    try:
        st = path.lstat()
        if not stat.S_ISREG(st.st_mode):
            return UNKNOWN, None
        return session_state(state, path, st) or notes_state(state, path) or (UNKNOWN, None)
    except OSError:
        return UNKNOWN, None


def regular(path):
    try:
        return stat.S_ISREG(path.lstat().st_mode)
    except OSError:
        return False


def targets(values):
    """Each named path, and every regular file under a named directory; links are not followed."""
    for value in values:
        path = Path(os.path.abspath(os.path.expanduser(value)))
        if path.is_symlink() or not path.is_dir():
            if not os.path.lexists(path):
                raise ValueError(f'no such path: {path}')
            yield path
            continue
        unlisted = []
        for directory, dirs, names in os.walk(path, onerror=unlisted.append, followlinks=False):
            dirs.sort()
            children = (Path(directory) / name for name in sorted(names))
            yield from (child for child in children if regular(child))
        yield from (Path(error.filename) for error in unlisted)


def run(home, values):
    """One row per judged file; no lock, no ingest, and nothing written."""
    state = State(home)
    rows = []
    try:
        for path in targets(values):
            verdict, identifier = judge(state, path)
            rows.append(dict(path=str(path), state=verdict, id=identifier))
    finally:
        state.db.close()
    return rows
