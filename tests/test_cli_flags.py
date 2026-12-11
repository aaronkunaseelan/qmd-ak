"""CLI flags: the accepted --source names, the search limit, and the JSON shapes help names."""

import pytest

from qmd2.cli import GROUPS, build_parser
from qmd2.sources import SOURCES

# A lane name or a group label; both select documents search, browse and grep can return.
SOURCE_NAMES = [name for name, *_ in SOURCES] + list(GROUPS)

# The smallest argv that reaches --source for each verb that filters on it.
SOURCED = [
    ('search', ['search', 'x']),
    ('browse', ['browse']),
    ('grep', ['grep', 'x', '--since', '2026-01-01', '--until', '2026-01-02']),
]

JSON_HELP = [
    ('search', ['search', 'x'], 'A list of {id, source, title, time, snippet, score'),
    ('get', ['get', 'manual:0'], 'One {id, text, truncated, docs} object for one id'),
    ('thread', ['thread', 'gmail:a:1'], 'One {id, text, truncated, docs} object'),
    (
        'grep',
        ['grep', 'x', '--since', '2026-01-01', '--until', '2026-01-02'],
        '{id, time, sender, chat, line}',
    ),
    ('browse', ['browse'], 'One {results: [{id, source, title, time, snippet'),
    ('feed', ['feed', '--source', 'gmail', '--after', '0:0'], 'qmd.feed.v1 object'),
]


@pytest.mark.parametrize('verb,argv', SOURCED)
def test_unknown_source_is_a_usage_error(verb, argv):
    with pytest.raises(SystemExit) as error:
        build_parser().parse_args([*argv, '--source', 'nosuch'])
    assert error.value.code == 2


@pytest.mark.parametrize('verb,argv', SOURCED)
@pytest.mark.parametrize('source', SOURCE_NAMES)
def test_known_source_parses(verb, argv, source):
    args = build_parser().parse_args([*argv, '--source', source])
    assert args.source == ([source] if verb == 'grep' else source)


@pytest.mark.parametrize('group', GROUPS)
def test_feed_source_rejects_a_group_label(group):
    with pytest.raises(SystemExit) as error:
        build_parser().parse_args(['feed', '--source', group, '--after', '0:0', '--json'])
    assert error.value.code == 2


def test_search_help_names_the_limit_bound(capsys):
    with pytest.raises(SystemExit) as error:
        build_parser().parse_args(['search', 'x', '--help'])
    assert error.value.code == 0
    assert 'at most 100' in ' '.join(capsys.readouterr().out.split())


@pytest.mark.parametrize('verb,argv,fragment', JSON_HELP)
def test_help_names_the_json_shape(verb, argv, fragment, capsys):
    with pytest.raises(SystemExit) as error:
        build_parser().parse_args([*argv, '--help'])
    assert error.value.code == 0
    assert fragment in ' '.join(capsys.readouterr().out.split())
