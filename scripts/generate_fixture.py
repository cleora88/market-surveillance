import json
import sys
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from market.common import now_ms
from market.feed import SyntheticMarket


def main():
    root=Path(__file__).resolve().parents[1]
    (root/'fixtures').mkdir(exist_ok=True)
    market=SyntheticMarket(run_id='historical-fixture-v1')
    base=(now_ms()//60000-20)*60000
    events=[market.next(base+i*500) for i in range(360)]
    (root/'fixtures/history.jsonl').write_text('\n'.join(json.dumps(x) for x in events)+'\n',encoding='utf-8')
    print(f'Created {len(events)} explicitly synthetic historical events')


if __name__=='__main__':
    main()
