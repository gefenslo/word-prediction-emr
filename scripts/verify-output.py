#!/usr/bin/env python3
"""Check the attached final output offline. Optional comparison ignores part boundaries."""
import argparse
import hashlib
import json
import math
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def parts(directory):
    found = sorted(directory.glob('part-r-*'))
    if not found:
        raise ValueError('No part-r-* files in ' + str(directory))
    return found


def concatenated_hash(directory):
    digest = hashlib.sha256()
    for file in parts(directory):
        with file.open('rb') as stream:
            for block in iter(lambda: stream.read(1024 * 1024), b''):
                digest.update(block)
    return digest.hexdigest()


def verify(directory, expected):
    digest = hashlib.sha256()
    md5 = hashlib.md5()
    count = 0
    previous = None
    prefix_now = None
    words_now = set()
    sizes = []
    for file in parts(directory):
        rows = 0
        with file.open('rb') as stream:
            for raw in stream:
                digest.update(raw)
                md5.update(raw)
                gram, probability = raw.decode('utf-8').rstrip('\n').split('\t')
                words = gram.split(' ')
                if len(words) != 3 or not all(words) or not raw.endswith(b'\n') or b'\r' in raw:
                    raise ValueError('Invalid record in ' + str(file))
                value = float(probability)
                if not math.isfinite(value) or not 0 <= value <= 1:
                    raise ValueError('Invalid probability: ' + gram)
                prefix = ' '.join(words[:2])
                key = (prefix.encode('utf-8'), -value, words[2].encode('utf-8'))
                if previous is not None and previous > key:
                    raise ValueError('Output is out of order at ' + gram)
                if prefix != prefix_now:
                    prefix_now, words_now = prefix, set()
                if words[2] in words_now:
                    raise ValueError('Duplicate trigram: ' + gram)
                words_now.add(words[2])
                previous = key
                rows += 1
                count += 1
        sizes.append({'file': file.name, 'rows': rows, 'bytes': file.stat().st_size})
    result = {'records': count, 'sha256': digest.hexdigest(), 'md5': md5.hexdigest(), 'parts': sizes}
    for key in ('records', 'sha256', 'md5'):
        if result[key] != expected[key]:
            raise ValueError('Expected ' + key + '=' + str(expected[key]) + ', got ' + str(result[key]))
    total = int((directory / '_N_TOTAL').read_text().strip())
    if total != expected['N_TOTAL']:
        raise ValueError('N_TOTAL does not match the original run')
    print('PASS:', count, 'sorted, unique records; N_TOTAL=' + str(total))
    print('SHA-256:', result['sha256'])
    print('Largest part: {:.2%} of records'.format(max(p['rows'] for p in sizes) / count))
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--final', type=Path, default=ROOT / 'output/final')
    parser.add_argument('--compare-final', type=Path,
                        help='Compare a downloaded pairs/stripes final directory in filename order')
    args = parser.parse_args()
    expected = json.loads((ROOT / 'reports/final-output-validation.json').read_text())
    result = verify(args.final, expected)
    if args.compare_final:
        if concatenated_hash(args.compare_final) != result['sha256']:
            raise ValueError('The other final output differs (or its parts are incomplete)')
        print('PASS: other output is byte-identical after concatenating part files')


if __name__ == '__main__':
    try:
        main()
    except (ValueError, OSError, KeyError) as error:
        raise SystemExit('FAIL: ' + str(error))
