#!/usr/bin/env python3
"""Local regression tests for range sampling, independent of the Hadoop comparator."""
import gzip
import os
from pathlib import Path
import random
import shutil
import subprocess

ROOT = Path(__file__).resolve().parents[1]
WORK = ROOT / 'out/sort-regression'


def order(raw):
    gram, value = raw.rstrip('\n').split('\t')
    a, b, c = gram.split(' ')
    return ((a + ' ' + b).encode('utf-8'), -float(value), c.encode('utf-8'))


def run(label, source, records, maximum_share=None):
    dest = WORK / label
    dependencies = (ROOT / 'target/classpath.txt').read_text(encoding='utf-8-sig').strip()
    cp = str(ROOT / 'target/classes') + os.pathsep + dependencies
    with (WORK / (label + '.log')).open('w') as log:
        subprocess.run(['java', '-Xmx768m', '-cp', cp, 'dsp.sort.Step4Sort',
                        '-Dmapreduce.framework.name=local', '-Dfs.defaultFS=file:///',
                        '-Dsort.reducers=8', str(source), str(dest)], cwd=ROOT,
                       env=dict(os.environ, LC_ALL='C.UTF-8'), stdout=log,
                       stderr=subprocess.STDOUT, check=True)
    files = sorted(dest.glob('part-r-*'))
    actual = [line for file in files for line in file.read_text().splitlines(keepends=True)]
    assert actual == sorted(records, key=order), label + ': differs from Python reference'
    if records and maximum_share is not None:
        counts = [sum(1 for _ in file.open()) for file in files]
        share = max(counts) / len(records)
        assert share < maximum_share, (label, share)
        print('PASS:', label, len(records), 'rows; largest part {:.1%}'.format(share))
    else:
        print('PASS:', label, len(records), 'rows')


def main():
    if WORK.exists():
        shutil.rmtree(WORK)
    WORK.mkdir(parents=True)
    tiny = (ROOT / 'sample/sample-probabilities.txt').read_text().splitlines(keepends=True)
    run('ties', ROOT / 'sample/sample-probabilities.txt', tiny)
    empty = WORK / 'empty.txt'
    empty.write_text('')
    run('empty', empty, [])
    folder = WORK / 'skewed-input'
    folder.mkdir()
    rows = []
    # Eight very small shards and one large sorted shard reproduce the original bias.
    for i in range(8):
        record = ['prefix{:06d} common word{:03d}\t0.25\n'.format(i * 100 + j, j)
                  for j in range(100)]
        (folder / ('part-%02d' % i)).write_text(''.join(record))
        rows.extend(record)
    big = ['prefix{:06d} common word{:03d}\t{}\n'.format(
        i + 1000, i % 100, (i % 99 + 1) / 100.0) for i in range(50000)]
    (folder / 'part-08').write_text(''.join(big))
    rows.extend(big)
    run('skewed', folder, rows, maximum_share=0.23)
    # A compressed input exercises the non-seekable-codec fallback on a large file.
    rng = random.Random(4)
    compressed_rows = ['gzip{:06d} common word{:016x}\t0.5\n'.format(i, rng.getrandbits(64))
                       for i in range(20000)]
    compressed = WORK / 'input.txt.gz'
    with gzip.open(compressed, 'wt', encoding='utf-8') as file:
        file.writelines(compressed_rows)
    assert compressed.stat().st_size > 65536
    run('gzip', compressed, compressed_rows)


if __name__ == '__main__':
    main()
