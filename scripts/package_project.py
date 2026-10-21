"""Create a portable source/evidence archive without credentials or environments."""
from pathlib import Path
from zipfile import ZipFile, ZIP_DEFLATED

ROOT=Path(__file__).resolve().parents[1]


def main():
    out=ROOT/'output/Market_Surveillance_UIR.zip'
    out.parent.mkdir(exist_ok=True)
    allowed_dirs={'market','infra','sql','scripts','tests','docs','fixtures'}
    allowed_root={'README.md','TODO.md','Dockerfile','compose.yaml','dagster.yaml',
                  'requirements.txt','requirements.lock','pytest.ini','.env.example','.gitignore','.dockerignore'}
    paths=[ROOT/name for name in allowed_root if (ROOT/name).is_file()]
    for folder in allowed_dirs:
        paths.extend((ROOT/folder).rglob('*'))
    artifacts={'final-tests.xml','integration.json','integration-primary.json','clean-integration.json',
               'clean-start.json','recovery.json','flink-recovery.json','benchmark.json',
               'dashboard-check.json','final-snapshot.json','hardware.json','live-validation.json'}
    paths.extend(ROOT/'artifacts'/name for name in artifacts)
    paths.extend((ROOT/'artifacts/screenshots').glob('live-final.png'))
    paths.extend((ROOT/'artifacts/screenshots').glob('dagster.png'))
    paths.extend((ROOT/'output/pdf').glob('*.pdf'))
    paths.extend((ROOT/'output/presentation').glob('*.pptx'))
    with ZipFile(out,'w',ZIP_DEFLATED) as archive:
        for path in paths:
            if not path.is_file():
                continue
            rel=path.relative_to(ROOT)
            if any(x in ('__pycache__','.pytest_cache','.venv','.venv312','.git','node_modules') for x in rel.parts):
                continue
            include=(len(rel.parts)==1 and rel.name in allowed_root) or rel.parts[0] in allowed_dirs
            include=include or (rel.parts[0]=='artifacts' and path.suffix in ('.json','.xml','.png'))
            include=include or (rel.parts[:2]==('output','pdf') and path.suffix=='.pdf')
            include=include or (rel.parts[:2]==('output','presentation') and path.suffix=='.pptx')
            if include:
                archive.write(path,'market-surveillance/'+rel.as_posix())
    with ZipFile(out) as archive:
        assert archive.testzip() is None
        assert not any(x.endswith('/.env') or '/.venv' in x for x in archive.namelist())
        print(f'{out}: {len(archive.namelist())} files, {out.stat().st_size:,} bytes')


if __name__=='__main__':
    main()
