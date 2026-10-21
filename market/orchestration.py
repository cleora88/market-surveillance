from dagster import (Config, DefaultScheduleStatus, DefaultSensorStatus, Definitions,
                     RunRequest, ScheduleDefinition, SkipReason, job, op, sensor)

from market.common import redis_client
from market.flink import submit
from market.jobs import daily_summary, import_history, quality_check, replay


@op
def ensure_streaming(context):
    context.log.info(str(submit('live')))


@job
def streaming_job():
    ensure_streaming()


class ReplayConfig(Config):
    source_mode: str = 'live'
    start: str = ''
    end: str = ''
    symbols: str = ''
    speed: float = 10.0
    run_id: str = ''


@op
def replay_interval(context, config: ReplayConfig):
    context.log.info(str(replay(**config.model_dump())))


@job
def replay_job():
    replay_interval()


class ImportConfig(Config):
    path: str = 'fixtures/history.jsonl'


@op
def load_history(context, config: ImportConfig):
    context.log.info(str(import_history(config.path)))


@job
def historical_import_job():
    load_history()


@op
def inspect_quality(context):
    context.log.info(str(quality_check()))


@job
def quality_job():
    inspect_quality()


class SummaryConfig(Config):
    day: str = ''


@op
def summarize_day(context, config: SummaryConfig):
    context.log.info(str(daily_summary(config.day)))


@job
def daily_summary_job():
    summarize_day()


@sensor(job=streaming_job, minimum_interval_seconds=60, default_status=DefaultSensorStatus.RUNNING)
def streaming_watchdog(context):
    import os
    import requests
    try:
        jobs = requests.get(os.getenv('FLINK_REST', 'http://jobmanager:8081') + '/jobs/overview', timeout=5).json()['jobs']
        if any(j['name']=='market-live-analytics' and j['state'] in ('RUNNING','RESTARTING','CREATED') for j in jobs):
            return SkipReason('Live Flink job is active')
    except requests.RequestException:
        return SkipReason('Flink is starting or unreachable')
    return RunRequest()


defs = Definitions(
    jobs=[streaming_job, replay_job, historical_import_job, quality_job, daily_summary_job],
    sensors=[streaming_watchdog],
    schedules=[
        ScheduleDefinition(job=quality_job, cron_schedule='*/5 * * * *',
                           execution_timezone='Africa/Casablanca', default_status=DefaultScheduleStatus.RUNNING),
        ScheduleDefinition(job=daily_summary_job, cron_schedule='0 2 * * *',
                           execution_timezone='Africa/Casablanca', default_status=DefaultScheduleStatus.RUNNING),
    ])
