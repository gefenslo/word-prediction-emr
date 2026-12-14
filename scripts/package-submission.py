#!/usr/bin/env python3
"""Package a clean Git snapshot and, for a final submission, verified output. Python 3.9+."""
import argparse
import hashlib
import json
import subprocess
import sys
import zipfile
from pathlib import Path

ROOTS = {'src', 'resources', 'sample', 'scripts', 'reports', 'docs'}
SUFFIXES = {'.java', '.txt', '.tsv', '.md', '.json', '.png', '.sh', '.py', '.ps1', '.xml'}
FILES = {'pom.xml', 'README.md', '.gitignore', '.gitattributes'}


def require(value, text):
    if not value:
        raise ValueError(text)


def sha(path):
    digest = hashlib.sha256()
    with path.open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path('out/assignment2-submission.zip'))
    parser.add_argument('--evidence', type=Path)
    parser.add_argument('--source-only', action='store_true', help='Produce a source snapshot, not a complete submission')
    args = parser.parse_args()
    project = Path(__file__).resolve().parent.parent
    try:
        head = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=project, text=True).strip()
        dirty = subprocess.check_output(['git', 'status', '--porcelain'], cwd=project, text=True)
        require(not dirty.strip(), 'Commit all source/report changes before packaging, then rerun the local checks.')
        require(args.source_only or args.evidence is not None, 'Final submission requires --evidence; use --source-only for a code snapshot.')
        tracked = subprocess.check_output(['git', 'ls-files', '-z'], cwd=project).decode('utf-8').split('\0')
        items = []
        for name in filter(None, tracked):
            relative = Path(name)
            if name in FILES or (relative.parts[0] in ROOTS and (relative.suffix in SUFFIXES or name.endswith('/_N_TOTAL'))):
                source = project / relative
                require(source.is_file() and not source.is_symlink(), 'Not a regular source file: ' + name)
                items.append((source, 'word-prediction-emr/' + relative.as_posix()))
        manifest = {'source_commit': head, 'kind': 'source-only' if args.source_only else 'source-and-verified-output',
                    'jar': 'Build from the included Maven sources with mvn package.', 'files': []}
        if not args.source_only:
            evidence = args.evidence.resolve()
            receipt = evidence / 'verification/validation.json'
            validation = json.loads(receipt.read_text(encoding='utf-8'))
            require(validation.get('status') == 'passed' and validation.get('scope') == 'full-output',
                    'Evidence needs a successful full-output verification, not metadata-only validation.')
            evidence_manifest = validation['manifest']
            for style in ['pairs', 'stripes']:
                folder = (evidence / evidence_manifest['runs'][style]['local_directory']).resolve()
                require(folder.is_relative_to(evidence), 'Evidence path escapes its root')
                entries = validation['runs'][style]['final']['part_files']
                expected = {x['file']: x for x in entries}
                files = {p.name: p for p in (folder / 'final').glob('part-r-*')}
                require(files.keys() == expected.keys(), 'Final file set changed after verification: ' + style)
                for name, file in files.items():
                    require(file.stat().st_size == expected[name]['bytes'] and sha(file) == expected[name]['sha256'],
                            'Output changed after verification: ' + str(file))
                    items.append((file, 'evidence/' + style + '/final/' + name))
                for step in ['step1', 'step2', 'step3', 'final']:
                    for name in ['_COUNTERS.tsv', '_SUCCESS'] + (['_N_TOTAL'] if step == 'step1' else []):
                        items.append((folder / step / name, 'evidence/' + style + '/' + step + '/' + name))
            for name in ['manifest.json', 'clusters.json']:
                if (evidence / name).is_file():
                    items.append((evidence / name, 'evidence/' + name))
            for path in sorted((evidence / 'verification').glob('*')):
                if path.is_file() and path.suffix in {'.json', '.md'}:
                    items.append((path, 'evidence/verification/' + path.name))
            manifest['output_sha256_concatenated'] = validation['runs']['pairs']['final']['sha256_concatenated']
            manifest['run_roots'] = {k: v['s3_root'] for k, v in evidence_manifest['runs'].items()}
        destination = args.output.resolve()
        destination.parent.mkdir(parents=True, exist_ok=True)
        require(all(destination != p.resolve() for p, _ in items), 'Archive would include itself')
        require(len({name for _, name in items}) == len(items), 'Duplicate archive entry')
        with zipfile.ZipFile(destination, 'w', zipfile.ZIP_DEFLATED, compresslevel=6) as archive:
            for path, name in items:
                require(path.is_file() and not path.is_symlink(), 'Missing/nonregular evidence file: ' + str(path))
                manifest['files'].append({'path': name, 'bytes': path.stat().st_size, 'sha256': sha(path)})
                archive.write(path, name)
            archive.writestr('SUBMISSION-MANIFEST.json', json.dumps(manifest, indent=2) + '\n')
        with zipfile.ZipFile(destination) as archive:
            require(archive.testzip() is None, 'Archive integrity check failed')
        print('Created:', destination)
        print('Kind:', manifest['kind'])
        print('Source commit:', head)
        print('Archive SHA-256:', sha(destination))
    except Exception as error:
        print('FAIL:', error, file=sys.stderr)
        return 1
    return 0


if __name__ == '__main__':
    sys.exit(main())
