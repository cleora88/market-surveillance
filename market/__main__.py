import argparse
import os
import signal

from market.common import log, now_ms, redis_client, retry_forever


def main():
    def stop(signum, frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, stop)
    parser = argparse.ArgumentParser()
    parser.add_argument('command', choices=['bootstrap','feed','collector','sinks','alerts','monitor',
                                         'submit','export-sql','replay','import','summary','quality','health'])
    parser.add_argument('--channel', default='live', choices=['live','replay'])
    parser.add_argument('--start', default='')
    parser.add_argument('--end', default='')
    parser.add_argument('--symbols', default='')
    parser.add_argument('--source-mode', default='live', choices=['live','synthetic'])
    parser.add_argument('--speed', type=float, default=10)
    parser.add_argument('--run-id', default='')
    parser.add_argument('--path', default='fixtures/history.jsonl')
    parser.add_argument('--day', default='')
    args = parser.parse_args()
    if args.command in ('feed','collector','monitor'):
        module = __import__('market.' + args.command, fromlist=['main'])
        retry_forever(module.main, args.command)
    elif args.command in ('bootstrap','sinks','alerts'):
        from market import storage
        fn = getattr(storage, args.command)
        fn() if args.command == 'bootstrap' else retry_forever(fn, args.command)
    elif args.command == 'submit':
        from market.flink import submit
        print(submit(args.channel, replay_run_id=args.run_id or None))
    elif args.command == 'export-sql':
        from market.flink import export_sql
        export_sql()
    elif args.command == 'health':
        import sys
        service = os.getenv('SERVICE_NAME', '') or (sys.argv[0])
        # Container process role is set explicitly by Compose.
        state = redis_client().hgetall('health:' + service)
        if not state or now_ms()-int(state['at']) > 60000:
            raise SystemExit(1)
    else:
        from market import jobs
        if args.command == 'replay':
            print(jobs.replay(args.start,args.end,args.symbols,args.speed,args.run_id,args.source_mode))
        elif args.command == 'import':
            print(jobs.import_history(args.path))
        elif args.command == 'summary':
            print(jobs.daily_summary(args.day))
        else:
            print(jobs.quality_check())


if __name__ == '__main__':
    main()
