#!/usr/bin/env python3
"""Validate downloaded pipeline evidence and generate statistics; Python 3, standard library only."""
import argparse
import hashlib
import json
import math
import re
import sys
from pathlib import Path

TASK = 'org.apache.hadoop.mapreduce.TaskCounter'
OWN = 'dsp.common.Counters'
JOB = 'org.apache.hadoop.mapreduce.JobCounter'
PAIRS = ['public health', 'stock market', 'social security', 'human rights', 'high school',
         'blood pressure', 'air force', 'supreme court', 'White House', 'world war']


def require(condition, message):
    if not condition:
        raise ValueError(message)


def counters(path):
    rows = path.read_text(encoding='utf-8-sig').splitlines()
    require(rows and rows[0] == 'group\tcounter\tvalue', 'Bad counters header: ' + str(path))
    result = {}
    for row in rows[1:]:
        group, key, value = row.split('\t')
        require((group, key) not in result, 'Duplicate counter in ' + str(path))
        result[group, key] = int(value)
    return result


def output_count(step, values, style):
    key = 'MAP_OUTPUT_RECORDS' if step == 'step3' and style == 'stripes' else 'REDUCE_OUTPUT_RECORDS'
    require((TASK, key) in values, 'Missing output count: ' + step + '/' + key)
    return values[TASK, key]


def inspect_run(root, style):
    steps = {}
    for step in ['step1', 'step2', 'step3', 'final']:
        folder = root / step
        require((folder / '_SUCCESS').is_file(), 'Missing success marker: ' + str(folder))
        require((folder / '_SUCCESS').stat().st_size == 0, 'Nonempty success marker: ' + str(folder))
        steps[step] = counters(folder / '_COUNTERS.tsv')
        for (group, key), value in steps[step].items():
            if group == 'Shuffle Errors' or (group == TASK and key == 'FAILED_SHUFFLE'):
                require(value == 0, 'Shuffle failure: ' + style + '/' + step + '/' + key)
        require(steps[step].get((OWN, 'MALFORMED_STEP_INPUT_LINES'), 0) == 0,
                'Malformed intermediate data: ' + style + '/' + step)
    first = steps['step1']
    n = int((root / 'step1' / '_N_TOTAL').read_text(encoding='utf-8-sig').strip())
    require(n > 0 and first.get((OWN, 'N_TOTAL')) == n, 'N metadata/counter disagreement: ' + style)
    require(first[TASK, 'MAP_INPUT_RECORDS'] == first[TASK, 'MAP_OUTPUT_RECORDS'] +
            sum(first.get((OWN, k), 0) for k in ['MALFORMED_INPUT_LINES', 'NON_POSITIVE_INPUT_LINES',
                                                'STOP_WORD_INPUT_LINES']), 'Input accounting disagreement: ' + style)
    reasons = ['MALFORMED_FEW_FIELDS', 'MALFORMED_WORD_COUNT', 'MALFORMED_NUMBER']
    if any((OWN, k) in first for k in reasons):
        require(sum(first.get((OWN, k), 0) for k in reasons) == first.get((OWN, 'MALFORMED_INPUT_LINES'), 0),
                'Malformed-reason accounting disagreement: ' + style)
    types = output_count('step1', first, style)
    table_rows = output_count('step2', steps['step2'], style)
    probabilities = output_count('step3', steps['step3'], style)
    require(steps['step2'][TASK, 'MAP_INPUT_RECORDS'] == types, 'Step 1 -> 2 count disagreement: ' + style)
    expected_input = types + (table_rows if style == 'pairs' else 0)
    require(steps['step3'][TASK, 'MAP_INPUT_RECORDS'] == expected_input, 'Step 3 input count disagreement: ' + style)
    skipped = steps['step3'].get((OWN, 'SKIPPED_ZERO_DENOMINATOR'), 0)
    require(probabilities + skipped == types, 'Step 3 retained/skipped count disagreement: ' + style)
    require(steps['final'][TASK, 'MAP_INPUT_RECORDS'] == probabilities, 'Step 3 -> 4 count disagreement: ' + style)
    require(output_count('final', steps['final'], style) == probabilities, 'Step 4 loses records: ' + style)
    return {'root': str(root), 'N_TOTAL': n, 'trigram_types': types, 'r_table_rows': table_rows,
            'probability_records': probabilities, 'skipped': skipped, 'steps': steps}


def inspect_final(folder, expected):
    files = sorted(folder.glob('part-r-*'))
    require(bool(files), 'No final part files: ' + str(folder))
    require(all(re.fullmatch(r'part-r-[0-9]+', p.name) for p in files), 'Unexpected part filename')
    digest = hashlib.sha256()
    previous = None
    prefix = None
    third_words = set()
    maximum = 0
    prefix_count = 0
    top = {p: [] for p in PAIRS}
    total = 0
    positive_min = None
    greatest = 0.0
    probability_sum = 0.0
    compensation = 0.0
    zeroes = 0
    byte_count = 0
    file_hashes = []
    for path in files:
        file_digest = hashlib.sha256()
        with path.open('rb') as stream:
            for raw in stream:
                digest.update(raw)
                file_digest.update(raw)
                byte_count += len(raw)
                require(raw.endswith(b'\n'), 'Incomplete last line: ' + str(path))
                fields = raw.decode('utf-8').rstrip('\r\n').split('\t')
                require(len(fields) == 2, 'Bad final record: ' + str(path))
                words = fields[0].split(' ')
                require(len(words) == 3 and all(words), 'Bad trigram: ' + fields[0])
                probability = float(fields[1])
                require(math.isfinite(probability) and 0 <= probability <= 1, 'Invalid probability')
                current_prefix = ' '.join(words[:2])
                key = (current_prefix.encode('utf-8'), -probability, words[2].encode('utf-8'))
                require(previous is None or key >= previous, 'Final files are not globally ordered: ' + fields[0])
                previous = key
                if prefix != current_prefix:
                    maximum = max(maximum, len(third_words))
                    prefix_count += 1
                    prefix = current_prefix
                    third_words.clear()
                require(words[2] not in third_words, 'Duplicate trigram: ' + fields[0])
                third_words.add(words[2])
                if current_prefix in top and len(top[current_prefix]) < 5:
                    top[current_prefix].append({'word': words[2], 'probability': fields[1]})
                y = probability - compensation
                temp = probability_sum + y
                compensation = (temp - probability_sum) - y
                probability_sum = temp
                if probability == 0:
                    zeroes += 1
                else:
                    positive_min = probability if positive_min is None else min(positive_min, probability)
                greatest = max(greatest, probability)
                total += 1
        file_hashes.append({'file': path.name, 'bytes': path.stat().st_size, 'sha256': file_digest.hexdigest()})
    maximum = max(maximum, len(third_words))
    require(total == expected, 'Final data/counter record count disagreement')
    return {'records': total, 'bytes': byte_count, 'sha256_concatenated': digest.hexdigest(),
            'part_files': file_hashes, 'distinct_prefixes': prefix_count, 'max_continuations_per_prefix': maximum,
            'probability_sum': probability_sum, 'positive_min': positive_min, 'max_probability': greatest,
            'zero_probabilities': zeroes, 'top_five': top, 'global_order_verified': True,
            'unique_trigrams_verified': True}


def write_report(runs, output, metadata_only):
    metrics = ['MAP_INPUT_RECORDS', 'MAP_OUTPUT_RECORDS', 'MAP_OUTPUT_BYTES', 'REDUCE_INPUT_RECORDS',
               'REDUCE_SHUFFLE_BYTES', 'REDUCE_INPUT_GROUPS', 'COMBINE_INPUT_RECORDS', 'COMBINE_OUTPUT_RECORDS']
    lines = ['# Verified pipeline statistics', '',
             'Generated from the supplied `_COUNTERS.tsv` files, not copied from the narrative report.', '',
             '| Step | Metric | Pairs | Stripes |', '| --- | --- | ---: | ---: |']
    for step in ['step1', 'step2', 'step3', 'final']:
        for metric in metrics:
            cells = []
            for style in ['pairs', 'stripes']:
                value = runs[style]['steps'][step].get((TASK, metric))
                if style == 'stripes' and step == 'step3' and metric.startswith(('REDUCE_', 'COMBINE_')):
                    cells.append('N/A (map-only)')
                else:
                    cells.append('not recorded' if value is None else f'{value:,}')
            lines.append('| ' + ' | '.join([step, metric] + cells) + ' |')
    lines += ['', 'MAP_OUTPUT_* is measured before combining; REDUCE_INPUT_RECORDS measures records actually',
              'consumed by reducers. Shuffle bytes describe the intermediate representation, not final text size.', '']
    if metadata_only:
        lines += ['Only metadata was verified; final contents and ordering were not inspected.', '']
    else:
        lines += ['Both final outputs passed record-count, probability-range, duplicate, and global-order checks.',
                  'SHA-256 of the concatenated final part files: `' + runs['pairs']['final']['sha256_concatenated'] + '`.', '']
        top = ['# Top five continuations from verified output', '',
               '| Prefix | Words and probabilities |', '| --- | --- |']
        for prefix in PAIRS:
            values = runs['pairs']['final']['top_five'][prefix]
            text = ', '.join('`' + x['word'] + '` (' + x['probability'] + ')' for x in values) or 'not present'
            top.append('| ' + prefix + ' | ' + text + ' |')
        (output / 'verified-top-five.md').write_text('\n'.join(top) + '\n', encoding='utf-8')
    (output / 'verified-statistics.md').write_text('\n'.join(lines), encoding='utf-8')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence', type=Path, required=True, help='Directory created by collect-evidence.ps1')
    parser.add_argument('--metadata-only', action='store_true', help='Skip final file inspection; not release validation')
    parser.add_argument('--expected-n', type=int)
    parser.add_argument('--expected-records', type=int)
    args = parser.parse_args()
    root = args.evidence.resolve()
    output = root / 'verification'
    output.mkdir(parents=True, exist_ok=True)
    receipt = output / 'validation.json'
    try:
        manifest = json.loads((root / 'manifest.json').read_text(encoding='utf-8-sig'))
        expected_n = args.expected_n if args.expected_n is not None else manifest.get('expected_n')
        expected_records = (args.expected_records if args.expected_records is not None
                            else manifest.get('expected_final_records'))
        runs = {}
        for style in ['pairs', 'stripes']:
            relative = Path(manifest['runs'][style]['local_directory'])
            folder = (root / relative).resolve()
            require(folder.is_relative_to(root), 'Run path escapes evidence directory')
            run = inspect_run(folder, style)
            if expected_n is not None:
                require(run['N_TOTAL'] == expected_n, 'Unexpected N: ' + style)
            if expected_records is not None:
                require(run['probability_records'] == expected_records, 'Unexpected final records: ' + style)
            if not args.metadata_only:
                run['final'] = inspect_final(folder / 'final', run['probability_records'])
            runs[style] = run
        for field in ['N_TOTAL', 'trigram_types', 'r_table_rows', 'probability_records', 'skipped']:
            require(runs['pairs'][field] == runs['stripes'][field], 'Styles disagree: ' + field)
        require(runs['pairs']['steps']['step1'].get((TASK, 'MAP_INPUT_RECORDS')) ==
                runs['stripes']['steps']['step1'].get((TASK, 'MAP_INPUT_RECORDS')), 'Styles read different input counts')
        for key in ['STOP_WORD_INPUT_LINES', 'MALFORMED_INPUT_LINES', 'NON_POSITIVE_INPUT_LINES']:
            require(runs['pairs']['steps']['step1'].get((OWN, key), 0) ==
                    runs['stripes']['steps']['step1'].get((OWN, key), 0), 'Styles disagree on filtering: ' + key)
        if not args.metadata_only:
            require(runs['pairs']['final']['sha256_concatenated'] == runs['stripes']['final']['sha256_concatenated'],
                    'Pairs and stripes final bytes differ')
        write_report(runs, output, args.metadata_only)
        for run in runs.values():
            run['steps'] = {step: {group + '/' + key: value for (group, key), value in values.items()}
                            for step, values in run['steps'].items()}
        receipt.write_text(json.dumps({'status': 'passed', 'scope': 'metadata-only' if args.metadata_only else 'full-output',
                                      'manifest': manifest, 'runs': runs}, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        print('PASS:', 'metadata only' if args.metadata_only else 'metadata, output equality, uniqueness and global ordering')
        print('Reports:', output)
    except Exception as error:
        receipt.write_text(json.dumps({'status': 'failed', 'error': str(error)}, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
        print('FAIL:', error, file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
