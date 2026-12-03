"""Package source and selected verification evidence without local credentials."""
import argparse
import subprocess
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED

ROOT = Path(__file__).resolve().parents[1]
LOCAL_ONLY = {'scripts/build_report.py', 'scripts/build_presentation.py'}
EXCLUDED = {'.git', '__pycache__', '.pytest_cache', '.venv', '.venv312', 'node_modules', 'secrets', 'tmp', 'logs', 'data'}
SOURCE_DIRS = {'market', 'infra', 'sql', 'scripts', 'tests', 'docs', 'fixtures'}
SOURCE_ROOT = {'README.md', 'TODO.md', 'Dockerfile', 'compose.yaml', 'dagster.yaml',
               'requirements.txt', 'requirements.lock', 'pytest.ini', '.env.example',
               '.gitignore', '.dockerignore', '.gitattributes'}


def source_paths():
    if (ROOT / '.git').exists():
        names = subprocess.check_output(['git', 'ls-files', '-z'], cwd=ROOT).decode().split('\0')
        return [ROOT / name for name in names if name]
    return [p for p in ROOT.rglob('*') if p.relative_to(ROOT).parts[0] in SOURCE_DIRS
            or p.relative_to(ROOT).as_posix() in SOURCE_ROOT]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--include-deliverables', action='store_true',
                        help='Also include local PDF, Word and PowerPoint files in output/')
    args = parser.parse_args()
    paths = source_paths()
    if args.include_deliverables:
        paths.extend(p for p in (ROOT / 'output').rglob('*') if p.suffix.lower() in ('.pdf', '.docx', '.pptx'))
    out = ROOT / 'output/Market_Surveillance_UIR.zip'
    out.parent.mkdir(exist_ok=True)
    with ZipFile(out, 'w', ZIP_DEFLATED) as archive:
        for path in sorted(set(paths)):
            if not path.is_file() or not path.resolve().is_relative_to(ROOT.resolve()):
                continue
            rel = path.relative_to(ROOT)
            if any(part in EXCLUDED for part in rel.parts) or rel.as_posix() in LOCAL_ONLY:
                continue
            if (rel.name == '.env' or rel.name.startswith('.env.')) and rel.name != '.env.example':
                continue
            if rel.parts[0] == 'output' and not args.include_deliverables:
                continue
            archive.write(path, 'market-surveillance/' + rel.as_posix())
    with ZipFile(out) as archive:
        assert archive.testzip() is None
        assert not any(name.endswith('/.env') or '/.git/' in name for name in archive.namelist())
        print(f'{out}: {len(archive.namelist())} files, {out.stat().st_size:,} bytes')


if __name__ == '__main__':
    main()
