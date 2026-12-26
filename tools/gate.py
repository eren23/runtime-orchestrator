#!/usr/bin/env python3
"""gate.py: the lean-cut gate of the kernel. `make gate` runs it. Stdlib only, Python 3.9 or later, and go for meter.go.
tools/meter.py and tools/meter.go are byte copies of the same files in the lab (https://github.com/eren23/emergence). Check a resync with cmp.

It measures the Go code with tools/meter.py and checks the totals against .lean-cut.json:
- code: the Go files under cmd/ and internal/ that are not _test.go. Its lines, branches and suppressions can only go down.
- tests [tests]: the _test.go files. The gate reports them. Only their suppressions can not grow.
A growth fails the gate, and so does a change of tools/meter.py, tools/meter.go or this file. A shrink passes, and the gate
says that the baseline can go down. A file can move inside its group without a raise.
The gate also fails when it cannot see a Go file: a file outside cmd/ and internal/ (tools/meter.go excepted), a file that
the meter skips (a generated header, a build/, dist/ or testdata/ folder), a Go file that git ignores, a .py file, and a Go
file that the meter puts in the tests group but Go compiles as code (a test_ name or a tests/ folder). A raise does not fix these.

  python3 tools/gate.py                 check
  python3 tools/gate.py --lower REASON  write the new totals, only when the check passes
  python3 tools/gate.py --raise REASON  write the new totals after a growth. The owner approves it in the PR.

Do not use meter.py --write-baseline on .lean-cut.json: it drops the digest of the rules and gives each path its own group.
"""

import argparse
import hashlib
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import meter

ROOT = Path(__file__).resolve().parent.parent
BASELINE = Path('.lean-cut.json')  # relative to ROOT, like PATHS
PATHS = ['cmd', 'internal']  # The meter gives each path a code group and a test group. The gate adds them into two groups.
CODE, TESTS = 'code', 'tests [tests]'
RULES = ['tools/meter.py', 'tools/meter.go', 'tools/gate.py']  # They set the counts, so the baseline keeps their digest.
RUN = 'python3 tools/gate.py'
GROWTH = f'gate: FAILED. A total grew. Remove the growth, or raise the baseline with {RUN} --raise REASON. The owner approves a raise in the PR.'
UNSEEN = 'gate: FAILED. The ratchet cannot see the files above. Move, rename or remove them. A raise does not fix this.'


def measure() -> meter.Groups:
    """The meter totals of PATHS in the two groups CODE and TESTS."""
    groups: meter.Groups = {}
    for name, g in meter.measure(PATHS)[0].items():
        into = groups.setdefault(TESTS if name.endswith(' [tests]') else CODE, dict.fromkeys(g, 0))
        for key, value in g.items():
            into[key] += value
    return groups


def unseen() -> list[str]:
    """The files that git lists and the meter does not count, the reverse, and the code that the meter counts as tests."""
    out = subprocess.run(['git', 'ls-files', '-z', '--cached', '--others', '--exclude-standard', '--', '*.go'],  # -z: a non-ASCII name as it is
                         capture_output=True, text=True, check=True).stdout
    listed = {f for f in out.split('\0') if f and Path(f).exists()} - {'tools/meter.go'}  # tools/meter.go is the meter, not kernel code.
    here = Path.cwd().resolve()
    counted = {str(f.relative_to(here)): meter.is_test(f, Path(p).resolve()) for p in PATHS for f in meter.files(p)}
    bad = [f'{f}: git lists it, and the meter does not count it (outside {" and ".join(PATHS)}, a generated header or a skipped folder)'
           for f in sorted(listed - counted.keys())]
    bad += [f'{f}: the meter counts it, and git lists no such Go file (an ignored file, or a .py file)' for f in sorted(counted.keys() - listed)]
    bad += [f'{f}: the meter counts it as a test, and Go compiles it as code (a test_ name or a tests folder)'
            for f, test in sorted(counted.items()) if test and not f.endswith('_test.go')]
    return bad


def check(rules: str, groups: meter.Groups) -> tuple[str, bool]:
    """Compare the totals with the baseline. Give the failure line ('' when the gate passes) and whether a total went down."""
    base = json.loads(BASELINE.read_text())
    bad = unseen()
    grew = [f'{g} has more suppressions' for g, v in base['groups'].items()
            if g.endswith(' [tests]') and g in groups and groups[g]['suppressions'] > v['suppressions']]  # the meter ratchets code groups only
    grew += ['tools/meter.py, tools/meter.go or tools/gate.py changed'] if base.get('rules') != rules else []
    for line in bad + grew:
        print(f'gate: {line}')
    shrank = any(groups[g][k] < v[k] for g, v in base['groups'].items() if g in groups and not g.endswith(' [tests]')
                 for k in meter.RATCHET)
    if bad:
        return UNSEEN, shrank
    return (GROWTH if meter.check(groups, BASELINE) != 0 or grew else ''), shrank


def nonempty(text: str) -> str:
    if not text.strip():
        raise argparse.ArgumentTypeError('give a REASON')
    return text


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    write = p.add_mutually_exclusive_group()
    write.add_argument('--lower', type=nonempty, metavar='REASON', help='write the new totals, only when the check passes')
    write.add_argument('--raise', dest='up', type=nonempty, metavar='REASON', help='write the new totals. The owner approves it in the PR.')
    a = p.parse_args()
    os.chdir(ROOT)
    groups = measure()
    meter.report(groups, [], [], 0)
    rules = hashlib.sha256(json.dumps([Path(f).read_text() for f in RULES]).encode()).hexdigest()[:16]
    if not a.up:
        failed, shrank = check(rules, groups)
        if failed:
            print(failed)
            return 1
        if not a.lower:
            print('gate: ok' + (f'. A total went down, so the baseline can go down: {RUN} --lower REASON' if shrank else ''))
            return 0
    reason = a.up or a.lower
    record = {'date': datetime.now(timezone.utc).strftime('%Y-%m-%d'), 'reason': reason, 'rules': rules, 'groups': groups}
    BASELINE.write_text(json.dumps(record, indent=1) + '\n')
    print(f'gate: wrote {BASELINE} ({reason}).' + (' The owner approves this raise in the PR.' if a.up else ''))
    return 0


if __name__ == '__main__':
    sys.exit(main())
