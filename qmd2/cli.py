"""K6 process-per-query CLI; get always reads and renders the doc pack."""

import argparse
from contextlib import nullcontext
from datetime import datetime, timezone
import json
import os
import re
import shutil
import sys
import time
import tempfile
import uuid
from pathlib import Path

from .doc import capped, ceiling, dumps, page_selection, render, strict_date, visible
from .index import Index
from .packs import Packs
from .state import DEFAULT_HOME, State
from .reads import Reader
from .exits import EXIT_CODES, LEGEND


def get_docs(home, id, cold=False):
    reader = Reader(home, cold)
    try:
        return reader.get(id)
    finally:
        reader.close()


def status(home):
    return json.loads((Path(home) / 'status.json').read_text())


def read_command(home, args):
    reader = Reader(home, getattr(args, 'cold', False))
    try:
        if args.command == 'grep':
            return grep_command(reader, args)
        identifiers = args.ids if args.command == 'get' else [args.id]
        results, printed, missing, failed = [], [], False, False
        for identifier in identifiers:
            try:
                if (
                    getattr(args, 'materialise', False)
                    and identifier.startswith('x:')
                    and '/att/' not in identifier
                ):
                    from .sources.x import demand

                    docs = [demand(home, identifier)]
                elif getattr(args, 'materialise', False):
                    from .attachments import demand

                    row = demand(
                        home,
                        identifier,
                        lambda message: print(message, file=sys.stderr, flush=True),
                        args.pages,
                    )
                    if row['state'] != 'done':
                        results.append(
                            dict(id=row['id'], state=row['state'], reason=row.get('reason'))
                        )
                        failed |= row['state'] == 'failed'
                        continue
                    docs = [row['output']]
                else:
                    docs = (
                        reader.thread(identifier, args.around)
                        if args.command == 'thread'
                        else reader.get(identifier)
                    )
                results.append(read_result(reader, args, identifier, docs))
                printed.extend(docs)
            except LookupError:
                from .reads import read_identifier

                identifier = read_identifier(identifier)
                print(
                    'qmd2: not found: ' + json.dumps(identifier, ensure_ascii=False),
                    file=sys.stderr,
                )
                missing = True
        if args.json:
            print(dumps(results[0] if len(identifiers) == 1 and results else results))
        else:
            for result in results:
                if len(identifiers) > 1:
                    print(f"=== {result['id']} ===")
                print(result.get('text', dumps(result)))
        PRINTED.extend((doc['id'], doc.get('time')) for doc in printed)
        return EXIT_CODES['missing' if missing else 'failed' if failed else 'ok'][0]
    finally:
        reader.close()


def grep_command(reader, args):
    rows = list(
        reader.grep(
            args.pattern,
            args.since,
            args.until,
            args.source,
            args.limit,
            origins=args.origin,
            not_origins=args.not_origin,
            hosts=args.host,
            not_hosts=args.not_host,
        )
    )
    print(
        dumps(rows)
        if args.json
        else '\n'.join(
            f"{r['id']}  {r['time']}  {r['sender']}/{r['chat']}  {r['line']}" for r in rows
        )
    )
    PRINTED.extend((row['id'], row['time']) for row in rows)
    return EXIT_CODES['ok'][0]


def read_result(reader, args, identifier, docs):
    heads = int(args.attachments.split(':')[1]) if getattr(args, 'attachments', None) else None
    if args.json:
        docs = [
            dict(
                doc,
                attachments=[
                    dict(ref, head=reader.attachment_head_data(ref, heads))
                    for ref in doc['attachments']
                ],
            )
            if doc.get('attachments')
            else doc
            for doc in docs
        ]
    output = '\n\n'.join(
        (
            f"=== {d['id']}{' [asked]' if d['id'] == identifier else ''} ===\n"
            if args.command == 'thread'
            else ''
        )
        + reader.view(d, args.no_quoted, heads)
        for d in docs
    )
    output, truncated = capped(output, getattr(args, 'max_chars', None))
    if args.no_quoted:
        docs = [
            dict(d, parts=[p for p in d.get('parts', []) if p['kind'] != 'quoted']) for d in docs
        ]
    return dict(
        id=identifier,
        text=output,
        truncated=truncated,
        docs=docs if not truncated else None,
    )


DATE_HELP = 'ISO date/time (UTC if no offset); invalid dates are errors.'

# --source also takes one of these group labels (qmd2.index.Index.filters), which selects
# several lanes at once; feed takes one lane only.
GROUPS = ('mail', 'articles', 'sessions', 'meetings')


def flag_date(value):
    try:
        return strict_date(value).isoformat()
    except (ValueError, TypeError, OverflowError):
        raise argparse.ArgumentTypeError('invalid ISO date/time') from None


ORIGIN_HELP = 'Session origin: a comma list of steward, gsd, interactive.'


def origin_labels(value):
    from .sources.sessions import ORIGIN_LABELS

    labels = [label.strip() for label in value.split(',') if label.strip()]
    if not labels or any(label not in ORIGIN_LABELS for label in labels):
        raise argparse.ArgumentTypeError(ORIGIN_HELP)
    return labels


def origin_flags(parser):
    parser.add_argument(
        '--origin',
        type=origin_labels,
        metavar='LABELS',
        help=ORIGIN_HELP + ' Non-session items fail it.',
    )
    parser.add_argument(
        '--not-origin',
        type=origin_labels,
        metavar='LABELS',
        help=ORIGIN_HELP
        + ' Non-session items pass it; interactive there is a usage error.'
        ' QMD_NOT_ORIGIN unites with it.',
    )


HOST_HELP = 'Session host: a comma list of machine labels, oci for sessions from this machine.'


def host_labels(value):
    labels = [label.strip() for label in value.split(',') if label.strip()]
    if not labels:
        raise argparse.ArgumentTypeError(HOST_HELP)
    return labels


def host_flags(parser):
    parser.add_argument(
        '--host', type=host_labels, metavar='LABELS', help=HOST_HELP + ' Non-session items fail it.'
    )
    parser.add_argument(
        '--not-host',
        type=host_labels,
        metavar='LABELS',
        help=HOST_HELP + ' Non-session items pass it.',
    )


def add_read_parsers(commands, source_choices):
    get = commands.add_parser(
        'get',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        description=(
            'Fetch exact native ids; a session item id returns its entries.\n'
            'gmail:<account>:<message>; wa:<account>:<canonical chat>:<message>\n'
            'x:<account>:<tweet>; instapaper:<account>:<bookmark>\n'
            'fathom:<account>:<recording>; calendar:<calendar id>:<event>\n'
            'file:<root>:<relative path>; <claude|codex|pi>:<session>#<entry>\n'
            '<parent>/att/<position>[/<transcript|ocr|summary>]\n'
            'manual:<sha256>; link:<normalized URL sha256>; gsd-events:<change_set_id>\n'
            '--raw on an attachment id returns its original bytes; an output id its document.'
        ),
    )
    get.add_argument('ids', nargs='+')
    get.add_argument(
        '--max-chars', type=int, help='Cap rendered text, not raw bytes; JSON marks truncation.'
    )
    get.add_argument(
        '--json',
        action='store_true',
        help='One {id, text, truncated, docs} object for one id, a list for several;'
        ' a --materialise failure is {id, state, reason}.',
    )
    get.add_argument(
        '--raw', action='store_true', help='Original bytes for one id; no rendered options.'
    )
    get.add_argument(
        '--out', type=Path, help='Write --raw bytes to this file (required for credentials).'
    )
    get.add_argument(
        '--materialise',
        action='store_true',
        help='Refresh an X post and author context now, or capture/extract and store attachment or URL (cached terminal results reused). Fetches may use network; Azure audio/OCR is paid; HTML/text decode is local.',
    )
    get.add_argument('--pages', type=page_selection)
    get.add_argument('--no-quoted', action='store_true')
    get.add_argument('--attachments', metavar='head:N')
    thread = commands.add_parser(
        'thread',
        description='Gmail thread or WhatsApp chat around a message only; use get for sessions.',
    )
    thread.add_argument('id')
    thread.add_argument('--around', type=int, default=8)
    thread.add_argument('--no-quoted', action='store_true')
    thread.add_argument(
        '--json',
        action='store_true',
        help='One {id, text, truncated, docs} object; docs are the thread in order.',
    )
    grep = commands.add_parser(
        'grep', description='Regex over complete doc parts in an inclusive item-time window.'
    )
    grep.add_argument('regex')
    grep.add_argument('--since', required=True, type=flag_date, help=DATE_HELP)
    grep.add_argument('--until', required=True, type=flag_date, help=DATE_HELP)
    grep.add_argument('--source', action='append', choices=source_choices)
    grep.add_argument('--limit', type=int, default=100, help='default 100')
    grep.add_argument(
        '--json',
        action='store_true',
        help='A list of {id, time, sender, chat, line}, one row per matching line.',
    )
    origin_flags(grep)
    host_flags(grep)
    get.add_argument('--cold', action='store_true', help=argparse.SUPPRESS)


def build_parser():
    from .sources import SOURCES

    sources = [name for name, *_ in SOURCES]
    source_choices = sources + list(GROUPS)
    parser = argparse.ArgumentParser(
        prog='qmd2',
        epilog=LEGEND,
        description='Personal archive. QMD_UNTIL is an inclusive ISO replay ceiling for reads; explicit --until can only narrow it. QMD_NOT_ORIGIN hides named session origins (steward,gsd) from search, grep, browse and feed.',
    )
    parser.add_argument(
        '--home', type=Path, default=Path(os.environ.get('QMD2_HOME', DEFAULT_HOME))
    )
    commands = parser.add_subparsers(dest='command', required=True)
    search = commands.add_parser(
        'search',
        description='Lexical title/context/body matching, one result per item; ids are not searched: use get. QMD_UNTIL and --until are inclusive item-time ceilings.',
    )
    search.add_argument('query', nargs='?')
    search.add_argument('--lex', nargs='?', const=True)
    search.add_argument('--source', choices=source_choices)
    search.add_argument('--since', type=flag_date, help=DATE_HELP)
    search.add_argument('--until', type=flag_date, help=DATE_HELP)
    search.add_argument('--limit', type=int, default=10, help='at most 100 (default 10)')
    search.add_argument(
        '--json',
        action='store_true',
        help='A list of {id, source, title, time, snippet, score, ...}; files also carry'
        ' gone and also_at.',
    )
    origin_flags(search)
    host_flags(search)
    add_read_parsers(commands, source_choices)
    attachments = commands.add_parser('attachments').add_subparsers(
        dest='attachment_command', required=True
    )
    backfill = attachments.add_parser(
        'backfill',
        description='Operator verb: enqueue historical attachments, newest first; extraction may incur Azure cost.',
    )
    backfill.add_argument('source', choices=['x', 'whatsapp'])
    recovery = attachments.add_parser(
        'rescue',
        description='Operator verb: archive the original bytes of WhatsApp attachments captured in the last N days, oldest first; no extraction, no paid step.',
    )
    recovery.add_argument('--days', type=int, default=45)
    recovery.add_argument('--dry-run', action='store_true')
    index = attachments.add_parser(
        'index',
        description='Operator verb, once after an upgrade: record where each archived attachment record lives, by one walk of both lanes, so no worker, rescue or read path walks them; an interrupted run redoes the walk but its writes resume; read-only with --dry-run.',
    )
    index.add_argument('--dry-run', action='store_true')
    add = commands.add_parser(
        'add',
        description='Agents may add freely: stores bytes/extracted output in qmd manual source, group files, id manual:<sha256>. Uses the attachment pipeline (Azure extraction may be paid).',
    )
    add.add_argument('path')
    add.add_argument('--name')
    add.add_argument('--title')
    extract = commands.add_parser(
        'extract',
        help='Extract a path, stdin (-) or HTTP(S) URL without archiving or indexing.',
        description='A URL is fetched only when its name resolves to public addresses: loopback, private, link-local, carrier-grade and tailnet addresses are refused as blocked_address at every hop.',
    )
    extract.add_argument('path', metavar='PATH|-|URL')
    extract.add_argument(
        '--pages',
        type=page_selection,
        help='Pages sent to OCR: N for the first N pages, A-B for a span; ignored for other kinds.',
    )
    extract.add_argument(
        '--max-chars',
        type=int,
        help='Cut the text to at most N characters; JSON then says truncated.',
    )
    extract.add_argument('--json', action='store_true', required=True)
    browse = commands.add_parser(
        'browse',
        description='Current docs by item time, newest first; inclusive date filters. Use feed to enumerate arrivals, including late items.',
    )
    browse.add_argument('--source', choices=source_choices)
    browse.add_argument('--since', type=flag_date, help=DATE_HELP)
    browse.add_argument('--until', type=flag_date, help=DATE_HELP)
    browse.add_argument('--limit', type=int, default=10, help='at most 100 (default 10)')
    browse.add_argument('--cursor', type=int, default=0)
    browse.add_argument(
        '--json',
        action='store_true',
        help='One {results: [{id, source, title, time, snippet, ...}], cursor} object;'
        ' instapaper, x and calendar rows add where, bookmarked or end.',
    )
    origin_flags(browse)
    host_flags(browse)
    feed = commands.add_parser(
        'feed',
        description='Arrival order, not item time: includes late arrivals and stored versions. Response items carry changes; resume with next via --after, even when items is empty. QMD_UNTIL filters item time, not arrival.',
    )
    feed.add_argument('--source', required=True, choices=sources)
    start = feed.add_mutually_exclusive_group(required=True)
    start.add_argument('--after', help='Opaque next token from the preceding response.')
    start.add_argument('--since-arrival', type=flag_date, help=DATE_HELP)
    feed.add_argument('--limit', type=int, default=500, help='default 500')
    feed.add_argument(
        '--json',
        action='store_true',
        required=True,
        help='One qmd.feed.v1 object {schema, source, items, next, head, complete}.',
    )
    origin_flags(feed)
    host_flags(feed)
    contract = commands.add_parser('contract')
    contract.add_argument('id', choices=['qmd.status.v1', 'qmd.feed.v1', 'qmd.extract.v1'])
    stat = commands.add_parser(
        'status',
        description='fresh_through: every item published before this time is captured or explicitly excluded; null means unknown. Not an item-time enumeration boundary; use feed for late arrivals.',
    )
    stat.add_argument('--json', action='store_true')
    custody = commands.add_parser(
        'custody',
        description=(
            'Read-only: is each named file archived as it is now? A directory is walked,\n'
            'links not followed, and each regular file inside is judged on its own.\n'
            'States: held (its current bytes are archived), behind (archived but not\n'
            'current), excluded (the files source skips it on purpose), unknown (under no\n'
            'root, or never seen). Exit 0 when every file is held, 3 when any is not.'
        ),
    )
    custody.add_argument('paths', nargs='+', metavar='PATH')
    custody.add_argument('--json', action='store_true')
    reindex = commands.add_parser(
        'reindex',
        description='Operator verb: request an ingestd rebuild/reparse; --reset-source re-captures a source without touching its docs; --revive-reset rewrites the docs a reset tombstoned. Requires coordinated maintenance.',
    )
    mode = reindex.add_mutually_exclusive_group()
    mode.add_argument('--reparse', dest='source')
    mode.add_argument('--reset-source', dest='reset_source')
    mode.add_argument('--revive-reset', dest='revive_reset')
    verify = commands.add_parser(
        'verify',
        description='Operator verb: evaluates health and writes verify result/telemetry; --notify also appends local alerts on state change or daily red digest. No external messages.',
    )
    verify.add_argument('--notify', action='store_true')
    for verb in [*commands.choices.values(), backfill, recovery]:
        verb.epilog = LEGEND
    return parser


def parse_args(parser):
    args = parser.parse_args()
    if hasattr(args, 'limit') and (
        args.limit < 1 or (args.command in ('search', 'browse') and args.limit > 100)
    ):
        parser.error('limit must be positive (at most 100 for search/browse)')
    if args.command == 'search' and not (args.query or isinstance(args.lex, str)):
        parser.error('search requires a query')
    if getattr(args, 'max_chars', None) is not None and args.max_chars < 1:
        parser.error('max-chars must be positive')
    if args.command == 'get':
        if (args.out and not args.raw) or (
            args.raw
            and (
                args.json
                or args.max_chars
                or args.materialise
                or args.no_quoted
                or args.attachments
                or len(args.ids) != 1
            )
        ):
            parser.error(
                '--out requires --raw; --raw requires one id and no rendered-document options'
            )
        if args.pages is not None and not args.materialise:
            parser.error('--pages requires --materialise')
        if args.attachments and not re.fullmatch(r'head:\d+', args.attachments):
            parser.error('--attachments must be head:N')
        args.id = args.ids[0]
    if args.command == 'thread' and args.around < 0:
        parser.error('--around must be nonnegative')
    if args.command in ('search', 'grep', 'browse', 'feed'):
        # The environment can only narrow: an explicit --origin still applies beside it.
        scope = not_origin_scope(parser)
        if scope:
            args.not_origin = sorted(set(args.not_origin or ()) | set(scope))
    try:
        if args.command in ('search', 'get', 'thread', 'grep', 'browse', 'feed'):
            ceiling()
        if args.command == 'feed':
            from .feed import position

            if args.after is not None:
                position(args.after, args.source)
            if args.since_arrival is not None:
                args.since_arrival = strict_date(args.since_arrival).timestamp()
        if args.command == 'grep':
            args.pattern = re.compile(args.regex)
        if getattr(args, 'not_origin', None) and 'interactive' in args.not_origin:
            parser.error('--not-origin interactive is a usage error')
    except (ValueError, re.error):
        parser.error('invalid QMD_UNTIL, feed start or regular expression')
    return args


def not_origin_scope(parser):
    """QMD_NOT_ORIGIN: session origins the caller cannot read, united with --not-origin."""
    labels = [label.strip() for label in os.environ.get('QMD_NOT_ORIGIN', '').split(',')]
    labels = [label for label in labels if label]
    if any(label not in ('steward', 'gsd') for label in labels):
        parser.error('QMD_NOT_ORIGIN may name only steward or gsd')
    return labels


def search_command(home, args):
    rows = Index(home).search(
        args.query or args.lex,
        args.source,
        args.since,
        args.limit,
        args.until,
        origins=args.origin,
        not_origins=args.not_origin,
        hosts=args.host,
        not_hosts=args.not_host,
    )
    if args.json:
        print(dumps([discovery_row(row) for row in rows]))
    else:
        for row in rows:
            print(
                f"{row['id']}  {row['title']}{' [gone]' if row.get('gone') else ''}\n{row['snippet']}\n"
            )
    PRINTED.extend((row['id'], row.get('time')) for row in rows)


def add_command(home, args, parser):
    from .attachments import add

    if args.path == '-' and not args.name:
        parser.error('stdin requires --name')
    with (
        nullcontext(sys.stdin.buffer) if args.path == '-' else Path(args.path).open('rb') as source
    ):
        row = add(
            home,
            source,
            args.name or Path(args.path).name,
            args.title,
            lambda message: print(message, file=sys.stderr, flush=True),
        )
    print(row['id'])
    print(
        render(row['output'])
        if row['state'] == 'done'
        else dumps({'id': row['id'], 'state': row['state'], 'reason': row.get('reason')})
    )
    return EXIT_CODES['failed' if row['state'] == 'failed' else 'ok'][0]


def extract_command(args):
    from .attachments import extract, fetch, pages_view, stream, temporary_refusal, Unavailable

    result = dict(
        schema='qmd.extract.v1',
        kind=None,
        text=None,
        model=None,
        pages=None,
        error=None,
        title=None,
        author=None,
        published=None,
        fetched=None,
    )
    is_url = args.path.lower().startswith(('http://', 'https://'))
    row = {'ref': dict(source='link', url=args.path) if is_url else {}}
    if args.pages is not None:
        row['ref']['pages'] = args.pages
    try:
        with tempfile.TemporaryDirectory(prefix='qmd-extract-', dir='/tmp') as directory:
            path = Path(directory) / 'input'
            if is_url:
                fetch(Path(directory), row, path)
            else:
                with (
                    nullcontext(sys.stdin.buffer)
                    if args.path == '-'
                    else Path(args.path).open('rb') as source
                ):
                    stream(source, path)
            text, model, kind = extract(
                row, path, lambda message: print(message, file=sys.stderr, flush=True)
            )
            if not text.strip():
                raise Unavailable('no_text')
            text, truncated = capped(text, args.max_chars)
            result.update(kind=kind, text=text, model=model)
            if args.max_chars is not None:
                result['truncated'] = truncated
    except Exception as error:
        result['error'] = temporary_refusal(error)[1]
    result.update(row.get('metadata', {}))
    result['fetched'] = row.get('fetched')
    pages = pages_view(row)
    if pages is not None:
        result['pages'] = pages
    print(dumps(result))
    return EXIT_CODES['failed' if result['error'] else 'ok'][0]


def raw_command(home, args, parser):
    from .attachments import attachment_identifier, media_source, temporary_refusal

    loc, item_time = None, None
    if attachment_identifier(args.id):
        # An attachment id answers with its original bytes; an output id keeps its document.
        try:
            loc = media_source(
                home, args.id, lambda message: print(message, file=sys.stderr, flush=True)
            )
        except LookupError:
            raise
        except Exception as error:
            print(f'qmd2: unavailable ({temporary_refusal(error)[1]})', file=sys.stderr)
            return EXIT_CODES['failed'][0]
    entry = None
    if loc is None and args.id.startswith('file:'):
        _, root, relative = args.id.split(':', 2)
        entry = State(home).get('files:' + root, {}).get(relative)
    if loc is None:
        if isinstance(entry, dict) and entry.get('raw'):
            doc = dict(entry['ctx'], source='files', where=root + '/' + relative, raw=entry['raw'])
            if not visible(doc):
                raise LookupError()
            docs = [doc]
        else:
            docs = get_docs(home, args.id)
        from .sources.files import credential_name

        if len(docs) != 1:
            parser.error('--raw requires one document id')
        doc = docs[0]
        item_time = doc.get('time')
        if not args.out and (
            doc.get('credential')
            or (
                doc['source'] == 'files'
                and (doc.get('credential', True) or credential_name(doc['where']))
            )
        ):
            parser.error('credential raw bytes require --out')
        loc = doc['raw']
    packs = Packs(State(home))
    if isinstance(loc, Path):
        cold = False
    else:
        cold = args.cold or not any(
            packs.path(loc['stream'], loc['source'], loc['seq'], sealed).exists()
            for sealed in (False, True)
        )
        if cold:
            from .b2 import B2

            packs.b2 = B2()

    def copy(target):
        if isinstance(loc, Path):
            with loc.open('rb') as body:
                shutil.copyfileobj(body, target, 1024**2)
        else:
            packs.write_raw(loc, target, cold)

    try:
        if args.out:
            with tempfile.TemporaryDirectory(prefix='.qmd-raw-', dir=args.out.parent) as directory:
                temporary = Path(directory) / 'raw'
                with temporary.open('wb') as target:
                    os.fchmod(target.fileno(), 0o600)
                    copy(target)
                os.replace(temporary, args.out)
        else:
            copy(sys.stdout.buffer)
    finally:
        if isinstance(loc, Path):
            loc.unlink(missing_ok=True)
    PRINTED.append((args.id, item_time))
    return EXIT_CODES['ok'][0]


def discovery_row(row):
    return {k: v for k, v in row.items() if k not in ('pointer', 'version')}


def browse_command(home, args):
    rows = Index(home).browse(
        args.source,
        args.since,
        args.until,
        args.limit,
        args.cursor,
        origins=args.origin,
        not_origins=args.not_origin,
        hosts=args.host,
        not_hosts=args.not_host,
    )
    if args.json:
        reader = Reader(home)
        try:
            for row in rows:
                if row['source'] in ('calendar', 'instapaper', 'x'):
                    doc = reader.read(row)
                    row.update(where=doc.get('where') or None)
                    if 'bookmarked' in doc:
                        row['bookmarked'] = doc['bookmarked']
                    if row['source'] == 'calendar':
                        row['end'] = doc.get('context', {}).get('end')
        finally:
            reader.close()
        print(
            dumps(
                {'results': [discovery_row(row) for row in rows], 'cursor': args.cursor + len(rows)}
            )
        )
    else:
        print('\n'.join(f"{r['id']}  {r['title']}" for r in rows))
    PRINTED.extend((row['id'], row.get('time')) for row in rows)


def status_command(home, args):
    result = status(home)
    if args.json:
        from .status import view

        result = view(home, result)
    print(
        dumps(result)
        if args.json
        else '\n'.join(f"{s}: lag {r['lag_s']} s" for s, r in result['sources'].items())
    )


def custody_command(home, args, parser):
    from .custody import run

    try:
        rows = run(home, args.paths)
    except ValueError as error:
        parser.error(str(error))
    held = sum(row['state'] == 'held' for row in rows)
    if args.json:
        print(dumps(dict(files=rows, held=held, not_held=len(rows) - held)))
    else:
        for row in rows:
            print(f"{row['state']}  {row['path']}")
        print(f'held {held}, not held {len(rows) - held}')
    return EXIT_CODES['ok' if rows and held == len(rows) else 'missing'][0]


def reindex_command(home, args, parser):
    from .ingestd import atomic
    from .sources import SOURCES

    source = args.source or args.reset_source or args.revive_reset
    if source and source not in [s for s, _, _, _, *rest in SOURCES]:
        parser.error('unknown reparse source')
    heartbeat = json.loads((home / 'heartbeat.json').read_text())
    if time.time() - heartbeat['time'] > 300:
        raise OSError()
    request = home / 'reindex.request'
    if request.exists():
        raise OSError()
    id = uuid.uuid4().hex
    atomic(
        request,
        {
            'id': id,
            'source': source,
            'reset': bool(args.reset_source),
            'revive': bool(args.revive_reset),
        },
    )
    reported_wait = False
    while request.exists():
        try:
            maintenance = json.loads((home / 'status.json').read_text()).get('maintenance')
        except (OSError, ValueError):
            maintenance = None
        if maintenance and maintenance.get('stage') == 'waiting_for_lease' and not reported_wait:
            owner = maintenance.get('lease_owner') or 'owner unknown'
            print('reindex: waiting for heavy lease: ' + owner, file=sys.stderr, flush=True)
            reported_wait = True
        time.sleep(1)
    result = json.loads((home / 'reindex.result').read_text())
    if result.get('id') != id or not result.get('ok'):
        raise OSError()
    print(dumps(result['revived']) if args.revive_reset else 'reindex complete')


def feed_items(items, origins, not_origins, hosts=None, not_hosts=None):
    """Feed items carry their own origin and host; only session docs have them."""
    return [
        entry
        for entry in items
        if (not origins or entry['origin'] in origins)
        and entry['origin'] not in (not_origins or ())
        and (not hosts or entry['host'] in hosts)
        and entry['host'] not in (not_hosts or ())
    ]


READ_VERBS = ('search', 'get', 'thread', 'grep', 'browse', 'feed')
READ_LOG_BYTES = 20 * 1024**2
PRINTED = []  # the ids and item times a read printed, in output order


def read_time(value):
    """An item time as the log records it: the row's own ISO text, or epoch seconds as ISO."""
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, timezone.utc).isoformat()
    return value or None


def read_caller():
    """QMD_CALLER, else the parent process's name, else unknown."""
    if os.environ.get('QMD_CALLER'):
        return os.environ['QMD_CALLER']
    try:
        return Path(f'/proc/{os.getppid()}/comm').read_text().strip() or 'unknown'
    except OSError:
        return 'unknown'


def read_via():
    """`ssh <client address>` for SSH_CONNECTION (the Mac shim), else local."""
    fields = os.environ.get('SSH_CONNECTION', '').split()
    return f'ssh {fields[0]}' if fields else 'local'


def read_log(verb):
    """Append one line per successful read: its keys, times, count and caller, never query text.

    The file rotates to reads.jsonl.1 past 20 MiB; a failed write changes no output or exit code.
    """
    try:
        state = Path(os.environ.get('XDG_STATE_HOME', Path.home() / '.local/state'))
        path = state / 'qmd2' / 'reads.jsonl'
        path.parent.mkdir(parents=True, exist_ok=True)
        if path.exists() and path.stat().st_size > READ_LOG_BYTES:
            os.replace(path, Path(str(path) + '.1'))
        record = dict(
            at=datetime.now(timezone.utc).isoformat(),
            verb=verb,
            caller=read_caller(),
            via=read_via(),
            keys=[key for key, _ in PRINTED[:50]],
            times=[read_time(moment) for _, moment in PRINTED[:50]],
            n=len(PRINTED),
        )
        with path.open('a') as out:
            out.write(json.dumps(record, ensure_ascii=False) + '\n')
    except OSError:
        pass


def main():
    parser = build_parser()
    args = parse_args(parser)
    PRINTED.clear()
    try:
        home = args.home
        if args.command == 'contract':
            from importlib.resources import files

            print(files('qmd2').joinpath('contracts', args.id + '.json').read_text(), end='')
            return EXIT_CODES['ok'][0]
        if args.command == 'verify':
            os.environ.pop('QMD_UNTIL', None)
            from .verify import main as verify_main

            return verify_main(['--home', str(home)] + (['--notify'] if args.notify else []))
        if args.command == 'attachments':
            from .attachments import backfill, index_locators, rescue

            if args.attachment_command == 'rescue':
                result = rescue(home, args.days, args.dry_run)
                print(dumps(result))
                return EXIT_CODES['failed' if result.get('reason') else 'ok'][0]
            elif args.attachment_command == 'index':
                print(dumps(index_locators(home, args.dry_run)))
            else:
                print(dumps(backfill(home, args.source)))
            return EXIT_CODES['ok'][0]
        if args.command == 'add':
            return add_command(home, args, parser)
        if args.command == 'extract':
            return extract_command(args)
        code = EXIT_CODES['ok'][0]
        if args.command == 'search':
            search_command(home, args)
        elif args.command in ('thread', 'grep') or (args.command == 'get' and not args.raw):
            code = read_command(home, args)
        elif args.command == 'get':
            code = raw_command(home, args, parser)
        elif args.command == 'browse':
            browse_command(home, args)
        elif args.command == 'feed':
            from .feed import Feed

            feed = Feed(home, args.source)
            try:
                result = feed.read(args.after, args.since_arrival, args.limit)
                items = result['items']
                if args.origin or args.not_origin or args.host or args.not_host:
                    items = result['items'] = feed_items(
                        items, args.origin, args.not_origin, args.host, args.not_host
                    )
                PRINTED.extend((entry['id'], entry['time']) for entry in items)
                print(dumps(result))
            except ValueError as exc:
                parser.error(str(exc))
            finally:
                feed.close()
        elif args.command == 'status':
            status_command(home, args)
        elif args.command == 'custody':
            return custody_command(home, args, parser)
        elif args.command == 'reindex':
            reindex_command(home, args, parser)
        if code == EXIT_CODES['ok'][0] and args.command in READ_VERBS:
            read_log(args.command)
        return code
    except LookupError:
        print('qmd2: not found', file=sys.stderr)
        return EXIT_CODES['missing'][0]
    except Exception as e:
        print(f'qmd2: unavailable ({type(e).__name__})', file=sys.stderr)
        return EXIT_CODES['failed'][0]


if __name__ == '__main__':
    sys.exit(main())
