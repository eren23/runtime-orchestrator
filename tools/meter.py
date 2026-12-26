#!/usr/bin/env python3
"""meter.py: count what lean-cut shrinks, in Python and Go code. Stdlib only. Go goes through meter.go (`go run`).

For each PATH: the code lines (not blank, not a full-line comment), the branches (decision points), the bytes of the code
lines without indentation, and the suppressions (Python: noqa, type: ignore, ruff: noqa, mypy: ignore-errors,
pyright: ignore, and each use of the name Any or of cast; Go: nolint, lint:ignore, #nosec).
Test files (test_*.py, *_test.py, *_test.go, files under a tests or tests_plane folder inside PATH) go into "PATH [tests]".
It also lists the functions with the highest cyclomatic complexity, and the functions that no non-test code names.
That list is a start only: dynamic calls, entry points, framework hooks, config strings and other repositories are
invisible to it, and it is complete only when one run gets every source PATH of the repository.

  meter.py PATH... [--top N]
  meter.py PATH... --baseline FILE                      exit 1 when lines, branches or suppressions of a code group grew,
                                                        or a code group is new or missing. Tests and bytes: report only.
  meter.py PATH... --write-baseline FILE --reason TEXT  write FILE (a raise needs the owner's approval)
  meter.py --selftest
"""

import argparse
import ast
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path
from typing import TypedDict

HERE = Path(__file__).resolve().parent
SKIP = {'.git', '.venv', 'venv', 'node_modules', '.worktrees', '.work', '__pycache__', 'vendor', 'testdata', 'build', 'dist',
        '.agents', '.claude', '.mypy_cache', '.ruff_cache'}
PRAGMA = {'.py': re.compile(r'#\s*(noqa|type:\s*ignore|ruff:\s*noqa|mypy:\s*ignore-errors|pyright:\s*ignore)'),
          '.go': re.compile(r'//\s*nolint|lint:ignore|#nosec')}
COMMENT = {'.py': '#', '.go': '//'}
KEYS = ('lines', 'branches', 'bytes', 'suppressions')
RATCHET = ('lines', 'branches', 'suppressions')  # A type annotation adds bytes, and a new test adds test lines: both are wanted.
ENTRY = re.compile(r'(__\w+__|test\w*|setUp\w*|tearDown\w*|main|init|Test\w*|Benchmark\w*|Fuzz\w*|Example\w*)')
GENERATED = re.compile(r'Code generated .* DO NOT EDIT|@generated')


class Function(TypedDict):
    name: str
    line: int
    cc: int


class Measured(TypedDict):
    branches: int
    funcs: list[Function]
    refs: list[str]
    escapes: int  # Python: each use of the name Any or of cast. Go: 0.


class Hotspot(TypedDict):
    path: str
    name: str
    line: int
    cc: int


Groups = dict[str, dict[str, int]]


def decisions(node: ast.AST) -> int:
    """The branch points that one node adds. An elif is a nested If."""
    if isinstance(node, (ast.If, ast.For, ast.AsyncFor, ast.While, ast.IfExp, ast.ExceptHandler)):
        return 1
    if isinstance(node, ast.BoolOp):
        return len(node.values) - 1
    if isinstance(node, ast.comprehension):
        return 1 + len(node.ifs)
    if isinstance(node, ast.match_case):  # A capture or a wildcard case cannot fail. Its guard still counts.
        irrefutable = isinstance(node.pattern, ast.MatchAs) and node.pattern.pattern is None
        return (not irrefutable) + (node.guard is not None)
    return 0


def python(path: Path, text: str) -> Measured:
    tree = ast.parse(text, str(path))
    funcs: list[Function] = []

    def scope(node: ast.AST, prefix: str) -> int:  # The branches of node outside its nested functions.
        total = 0
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef)):
                cc = 1 + scope(child, f'{prefix}{child.name}.')
                funcs.append({'name': prefix + child.name, 'line': child.lineno, 'cc': cc})
            else:
                inner = f'{prefix}{child.name}.' if isinstance(child, ast.ClassDef) else prefix
                total += decisions(child) + scope(child, inner)
        return total

    module = scope(tree, '')
    refs: set[str] = set()
    names: list[str] = []
    for n in ast.walk(tree):
        if isinstance(n, ast.Name):
            names.append(n.id)
        elif isinstance(n, ast.Attribute):
            names.append(n.attr)
        elif isinstance(n, ast.Constant) and isinstance(n.value, str):  # 'module:function' strings name functions too.
            refs.update(re.findall(r'\w+', n.value))
    refs.update(names)
    return {'branches': module + sum(f['cc'] - 1 for f in funcs), 'funcs': funcs, 'refs': sorted(refs),
            'escapes': sum(name in ('Any', 'cast') for name in names)}


def go(paths: list[Path]) -> dict[Path, Measured]:
    if not paths:
        return {}
    if not shutil.which('go'):
        sys.exit('meter: Go files found, but no go command')
    run = subprocess.run(['go', 'run', 'meter.go'], cwd=HERE, input='\n'.join(str(p) for p in paths),
                         capture_output=True, text=True, env={**os.environ, 'GOWORK': 'off'}, check=False)
    if run.returncode:
        sys.exit(f'meter: go run meter.go failed: {run.stderr.strip()}')
    out = {}
    for line in run.stdout.splitlines():
        r = json.loads(line)
        if r.get('error'):
            sys.exit(f'meter: {r["path"]}: {r["error"]}')
        out[Path(r['path'])] = Measured(branches=r['branches'], funcs=r['funcs'], refs=r['refs'], escapes=0)
    return out


def files(arg: str) -> list[Path]:
    root = Path(arg).resolve()
    if not root.exists():
        sys.exit(f'meter: {arg} does not exist')
    if root.is_file():
        return [root]
    found = (f for f in root.rglob('*')
             if f.suffix in COMMENT and f.is_file() and not SKIP & set(f.relative_to(root).parts[:-1]))
    return sorted(f for f in found if not f.name.endswith('_pb2.py')
                  and not GENERATED.search(f.read_text(encoding='utf-8', errors='replace')[:400]))


def is_test(f: Path, root: Path) -> bool:  # Only the folders from PATH down count, not the parents of PATH.
    folders = {root.name, *f.relative_to(root).parts[:-1]} if root.is_dir() else set()
    return f.name.startswith('test_') or f.stem.endswith('_test') or bool({'tests', 'tests_plane'} & folders)


def measure(args: list[str]) -> tuple[Groups, list[Hotspot], list[str]]:
    every = {os.path.normpath(arg): files(arg) for arg in args}  # lab, lab/ and ./lab are one group.
    gostats = go([f for fs in every.values() for f in fs if f.suffix == '.go'])
    groups: Groups = {}
    hotspots: list[Hotspot] = []
    defs: list[tuple[str, Path, Function]] = []
    refs: dict[str, set[str]] = {'.py': set(), '.go': set()}  # Python and Go names never meet.
    for arg, fs in every.items():
        root = Path(arg).resolve()
        for f in fs:
            text = f.read_text(encoding='utf-8', errors='replace')
            try:
                m = gostats[f] if f.suffix == '.go' else python(f, text)
            except SyntaxError as e:
                sys.exit(f'meter: {f}: {e}')
            code = [s for s in (line.strip() for line in text.splitlines()) if s and not s.startswith(COMMENT[f.suffix])]
            test = is_test(f, root)
            g = groups.setdefault(f'{arg} [tests]' if test else arg, dict.fromkeys(('files', *KEYS), 0))
            for key, value in (('files', 1), ('lines', len(code)), ('branches', m['branches']), ('bytes', sum(map(len, code))),
                               ('suppressions', len(PRAGMA[f.suffix].findall(text)) + m['escapes'])):
                g[key] += value
            hotspots += [{'path': str(f), **fn} for fn in m['funcs']]
            if not test:
                refs[f.suffix].update(m['refs'])
                defs += [(f.suffix, f, fn) for fn in m['funcs'] if f.suffix == '.py' or '.' not in fn['name']]
    unused = [f'{path}:{fn["line"]} {fn["name"]}' for suffix, path, fn in defs
              if not ENTRY.fullmatch(name := fn['name'].rsplit('.', 1)[-1]) and name not in refs[suffix]]
    return groups, sorted(hotspots, key=lambda h: -h['cc']), unused


def report(groups: Groups, hotspots: list[Hotspot], unused: list[str], top: int) -> None:
    width = max([5, *map(len, groups)])
    print(f'{"group":<{width}}' + ''.join(f'{k:>14}' for k in ('files', *KEYS)))
    for name, g in groups.items():
        print(f'{name:<{width}}' + ''.join(f'{g[k]:>14,}' for k in ('files', *KEYS)))
    if top:
        print(f'\ntop {top} functions by cyclomatic complexity:')
        for h in hotspots[:top]:
            print(f'{h["cc"]:>5}  {h["path"]}:{h["line"]} {h["name"]}')
        print(f'\n{len(unused)} functions that no non-test code names (candidates: trace each one before you delete):')
        for line in unused[:top]:
            print(f'       {line}')


def check(groups: Groups, baseline: Path) -> int:
    base = {k: v for k, v in json.loads(baseline.read_text())['groups'].items() if not k.endswith(' [tests]')}
    code = {k: v for k, v in groups.items() if not k.endswith(' [tests]')}
    bad = [f'{name}: a new code group, not in the baseline' for name in code if name not in base]
    bad += [f'{name}: in the baseline, but not measured (give the same PATHs as the baseline)' for name in base if name not in code]
    bad += [f'{name} {k}: {code[name][k]:,} > {v[k]:,}' for name, v in base.items() if name in code
            for k in RATCHET if code[name][k] > v[k]]
    for line in bad:
        print(f'meter: {line}')
    print(f'meter: ratchet {"FAILED" if bad else "ok"} against {baseline}')
    return 1 if bad else 0


SAMPLE_PY = '''def f(a, b):
    if a and b or a:
        return [x for x in b if x]
    elif b:
        pass
    for i in a:
        while i:
            i = i - 1 if i else 0
    try:
        pass
    except ValueError:
        pass
    match a:
        case 1 if b:
            pass
        case _:
            pass
    return 0


class C:
    # a comment line. The word Any in a comment is not a suppression.
    def g(self):
        return cast(int, 1)  # noqa: X
'''

SAMPLE_GO = '''package p

// f has seven branches.
func f(a, b bool, c []int, ch chan int) int {
\tif a && b || a {
\t\treturn 1
\t}
\tfor range c {
\t}
\tswitch {
\tcase a:
\tcase b:
\tdefault:
\t}
\tselect {
\tcase <-ch:
\tdefault:
\t}
\treturn 0 //nolint:x
}

func g() int { return f(true, false, nil, nil) }
'''


def selftest() -> None:
    """Known counts for each construct: py f has 12 branches (if 1, and/or 2, comprehension 2, elif 1, for 1, while 1,
    ternary 1, except 1, case 1, guard 1, wildcard 0). go f has 7 (if, &&, ||, range, 2 cases, 1 comm case).
    The ratchet: a new test or a longer line passes, a new branch, a missing group or a new group fails."""
    with tempfile.TemporaryDirectory() as d:
        src, tests = Path(d, 'src'), Path(d, 'src', 'tests')
        tests.mkdir(parents=True)
        (src / 'sample.py').write_text(SAMPLE_PY)
        (src / 'sample.go').write_text(SAMPLE_GO)
        groups, hotspots, unused = measure([str(src)])
        g = groups[str(src)]
        got = {(Path(h['path']).suffix, h['name']): h['cc'] for h in hotspots}
        assert (g['files'], g['lines'], g['branches'], g['suppressions']) == (2, 40, 19, 3), g
        assert got == {('.py', 'f'): 13, ('.py', 'C.g'): 1, ('.go', 'f'): 8, ('.go', 'g'): 1}, got
        assert sorted(u.rsplit(' ', 1)[1] for u in unused) == ['C.g', 'f', 'g'], unused  # go f is called by go g.
        base = Path(d, 'base.json')
        base.write_text(json.dumps({'groups': groups}))
        (tests / 'test_x.py').write_text('def test_x():\n    assert 1\n')
        (src / 'sample.py').write_text(SAMPLE_PY.replace('return 0', 'return 0  # a longer line, the same branches'))
        assert check(measure([str(src)])[0], base) == 0
        (src / 'sample.py').write_text(SAMPLE_PY.replace('return 0', 'return 0 if a else 1'))
        assert check(measure([str(src)])[0], base) == 1
        assert check(measure([str(tests)])[0], base) == 1  # Only tests measured: the src code group is missing.
    print('meter selftest ok')


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument('paths', nargs='*')
    p.add_argument('--top', type=int, default=15)
    p.add_argument('--baseline', type=Path)
    p.add_argument('--write-baseline', type=Path)
    p.add_argument('--reason')
    p.add_argument('--selftest', action='store_true')
    a = p.parse_args()
    if sys.version_info < (3, 10):  # noqa: UP036 - a clear message on the system python3 (3.9): ast needs 3.10 for match.
        p.error('needs Python 3.10 or later, for example: python3.12 meter.py')
    if a.selftest:
        selftest()
        return 0
    if not a.paths:
        p.error('give at least one PATH')
    groups, hotspots, unused = measure(a.paths)
    report(groups, hotspots, unused, a.top)
    if a.write_baseline:
        if not a.reason:
            p.error('--write-baseline needs --reason')
        record = {'date': datetime.now(timezone.utc).strftime('%Y-%m-%d'), 'reason': a.reason, 'groups': groups}
        a.write_baseline.write_text(json.dumps(record, indent=1) + '\n')
        print(f'meter: wrote {a.write_baseline}. A raise of an existing baseline needs the owner approval in the PR.')
    return check(groups, a.baseline) if a.baseline else 0


if __name__ == '__main__':
    sys.exit(main())
