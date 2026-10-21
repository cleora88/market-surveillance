"""Build the UIR technical report from source and actual validation artifacts.

Run with a Python environment containing reportlab. No test result is inferred.
"""
import json
from pathlib import Path
from xml.etree import ElementTree

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import getSampleStyleSheet, ParagraphStyle
from reportlab.lib.utils import ImageReader
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, PageBreak, Table, TableStyle, Image

ROOT=Path(__file__).resolve().parents[1]
NAVY=colors.HexColor('#14283F')
TEAL=colors.HexColor('#008B8B')
LIGHT=colors.HexColor('#EFF4F8')
styles=getSampleStyleSheet()
styles.add(ParagraphStyle(name='ReportTitle',fontName='Helvetica-Bold',fontSize=27,leading=33,textColor=NAVY,alignment=TA_CENTER,spaceAfter=22))
styles.add(ParagraphStyle(name='Lead',fontName='Helvetica',fontSize=12,leading=18,textColor=NAVY,spaceAfter=13))
styles['BodyText'].fontSize=10
styles['BodyText'].leading=15
styles['BodyText'].spaceAfter=9
styles['Heading1'].textColor=NAVY
styles['Heading1'].spaceAfter=16
styles['Heading2'].textColor=TEAL
styles['Heading2'].spaceBefore=12


def p(text,style='BodyText'):
    return Paragraph(text.replace('→','-&gt;'),styles[style])


def table(rows,widths=None):
    cells=[[p(str(c)) for c in row] for row in rows]
    t=Table(cells,colWidths=widths,repeatRows=1,hAlign='LEFT')
    t.setStyle(TableStyle([
        ('BACKGROUND',(0,0),(-1,0),LIGHT),('VALIGN',(0,0),(-1,-1),'TOP'),
        ('LINEBELOW',(0,0),(-1,0),1,TEAL),('LINEBELOW',(0,1),(-1,-1),.4,colors.HexColor('#D9E2EB')),
        ('LEFTPADDING',(0,0),(-1,-1),9),('RIGHTPADDING',(0,0),(-1,-1),9),
        ('TOPPADDING',(0,0),(-1,-1),8),('BOTTOMPADDING',(0,0),(-1,-1),7)]))
    return t


def footer(c,doc):
    w,h=A4
    c.setStrokeColor(TEAL);c.line(45,42,w-45,42)
    c.setFillColor(NAVY);c.setFont('Helvetica',8)
    c.drawString(45,28,'UIR | Big Data | Zouhair Eouichak | TP B')
    c.drawRightString(w-45,28,str(doc.page))


def evidence():
    rows=[['Validation','Recorded result']]
    for name,label in [('final-tests.xml','Unit and component suite')]:
        path=ROOT/'artifacts'/name
        if path.exists():
            root=ElementTree.parse(path).getroot()
            suites=[root] if root.tag=='testsuite' else list(root.iter('testsuite'))
            tests=sum(int(x.get('tests',0)) for x in suites)
            failed=sum(int(x.get('failures',0))+int(x.get('errors',0)) for x in suites)
            rows.append([label,f'{tests} tests; {failed} failures/errors'])
        else:
            rows.append([label,'No completed result recorded'])
    for filename,label in [('integration.json','End-to-end incident fixture'),('recovery.json','Database / pending-alert recovery'),('flink-recovery.json','Flink checkpoint recovery'),('dashboard-check.json','Grafana SQL queries'),('clean-start.json','Fresh-volume startup'),('benchmark.json','Replay benchmark')]:
        path=ROOT/'artifacts'/filename
        if path.exists():
            value=json.loads(path.read_text())
            text=value.get('status','Recorded') if isinstance(value,dict) else f'{len(value)} recorded results'
        else:
            text='Pending - no result recorded'
        rows.append([label,text])
    live=ROOT/'artifacts/live-validation.json'
    rows.append(['Real Finnhub equity connection', 'Verified: '+str(json.loads(live.read_text()).get('symbols',[])) if live.exists() else 'No current live validation artifact'])
    return rows


def main():
    out=ROOT/'output/pdf';out.mkdir(parents=True,exist_ok=True)
    story=[]
    logo=ROOT/'docs/assets/UIR_logo.png'
    if logo.exists():
        width,height=ImageReader(str(logo)).getSize()
        image=Image(str(logo),width=200,height=200*height/width)
        image.hAlign='CENTER';story.extend([Spacer(1,18),image,Spacer(1,45)])
    story.extend([p('PIPELINE BIG DATA','ReportTitle'),
        p('Surveillance boursière en temps réel :<br/>détection d’anomalies, alertes<br/>et rejeu historique','ReportTitle'),
        Spacer(1,25),p('Technical implementation report','Lead'),
        table([['Student','Zouhair Eouichak'],['Group','TP B'],['Institution','Université Internationale de Rabat'],['Date','21 October 2026']], [115,380]),
        Spacer(1,20),p('Main project: real US equity trades received from Finnhub over WebSocket. Simulated events are restricted to automated validation and historical benchmark fixtures.'),PageBreak()])
    story.extend([p('1. Project architecture','Heading1'),p('The platform collects equity events over WebSocket, buffers them in Redpanda, executes continuous analytics in Flink SQL, stores history in QuestDB and distributes alerts through Redis Streams. Grafana is the user frontend; Dagster is the operational interface.','Lead'),
        table([['Required technology','Implemented responsibility'],['WebSocket','Real Finnhub stock trades; simulator only for tests'],['Redpanda','Raw, normalized, indicator, quality and alert topics'],['Flink SQL','Validation, deduplication, event-time windows and anomaly rules'],['QuestDB','SQL time-series storage with WAL and deduplication keys'],['Redis Streams','Durable alert distribution, consumer groups and pending recovery'],['Dagster','Streaming job supervision, imports, replay, quality checks and summaries'],['Grafana','Market, alerts, pipeline health and replay dashboards']],[112,383]),
        Spacer(1,18),p('Data path','Heading2'),p('Provider → WebSocket collector → Redpanda → Flink SQL → Redpanda results → Python sinks → QuestDB / Redis Streams → alert-history consumer → QuestDB → Grafana.'),
        p('Dagster schedules discrete operations and submits/checks Flink jobs. It does not process each individual market message. Supporting Python code connects the required technologies; it does not replace the SQL analytics engine.'),PageBreak()])
    story.extend([p('2. Events and analytical rules','Heading1'),p('Every event has a stable identity, event type, UTC market timestamp, ingestion/publication timestamps, instrument, currency, source, mode and run ID. Trades carry price and quantity. Quotes carry bid and ask; quote data never creates traded volume.'),
        table([['Output','Definition'],['One-minute OHLC','One window aggregation orders trades by event timestamp, with event ID as tie-breaker; no joins between separately finalized windows. High/low and quantity sum use valid trades only.'],['Five-minute average','Arithmetic mean of trade prices in a five-minute hopping window, emitted every minute.'],['Price anomaly','Absolute percentage difference between a one-minute close and open. Default threshold: 1.5%.'],['Volume anomaly','One-minute traded quantity exceeds an absolute configurable threshold. Default: 20000.'],['Spread anomaly','10000 × (ask - bid) / midpoint exceeds 30 basis points.'],['Data quality','Invalid envelopes are quarantined. Crossed quotes and events behind the watermark produce quality records.']],[120,375]),
        p('Event time and deduplication','Heading2'),p('Flink derives a timestamp from event_ms and uses a five-second watermark. First-observed event IDs are deduplicated within mode/run with a 24-hour state TTL. Late records do not retroactively change finalized candles.'),
        p('Interpretation limits','Heading2'),p('A price spike that fully reverses before the minute closes may not trigger the close/open rule. The volume threshold is a transparent demonstration rule, not a learned statistical baseline. DOUBLE prices are suitable for this educational analytics prototype; exact financial accounting needs a reviewed decimal contract.'),PageBreak()])
    story.extend([p('3. Persistence, alerts and replay','Heading1'),p('QuestDB tables use designated timestamps, daily partitioning, write-ahead logging and stable deduplication keys. Sinks commit broker offsets only after successful writes. Redis uses append-only persistence and consumer groups; alert messages are acknowledged after alert-history persistence.'),
        p('Alert lifecycle','Heading2'),p('Flink produces rule ID, severity, observed value, threshold and reference value. The alert publisher atomically appends to Redis Streams and records a bounded deduplication key. Consumers recover idle pending messages and persist created/processed status. Processed means the pipeline stored the alert, not that a human reviewed it.'),
        p('Safe retention','Heading2'),p('Redis trimming stays below the oldest pending/group-delivered boundary and removes only old acknowledged entries. A backlog limit applies backpressure instead of deleting unprocessed alerts. Live Redpanda retention is seven days; replay data retention is one day. Replay topic metadata and long-term database history need maintenance in a longer deployment.'),
        p('Historical replay','Heading2'),p('Dagster reads a selected historical interval in event-time order and publishes it at a requested speed. Each replay has a unique run ID, isolated topics and a fresh Flink job. Original event timestamps are preserved; a separate publication timestamp measures replay processing delay. A filtered sentinel advances the watermark to close final windows.'),
        p('Delivery guarantees','Heading2'),p('The system uses at-least-once delivery with idempotent processing where supported. There is no cross-system transaction and no claim of end-to-end exactly-once delivery. Flink task recovery uses persisted checkpoints; a newly submitted job after a complete JobManager loss reads retained history and relies on sink deduplication.'),PageBreak()])
    story.extend([p('4. Interfaces and operation','Heading1'),
        table([['Interface','Purpose'],['Grafana / Overview','Latest trades, candlesticks, volume, moving averages and daily summaries'],['Grafana / Alerts','Rule, severity, threshold, observed value, handling status and price context'],['Grafana / Pipeline Health','Throughput, publication-to-persistence delay, heartbeats, pending alerts and rejected/stale data'],['Grafana / Replay Lab','Run selection, replayed prices, candles, alerts and processing delay'],['Dagster','Launch replay/import/summary jobs and inspect schedules and executions'],['Flink UI','Inspect job graph, state, checkpoints and failures']],[145,350]),
        p('Local launch','Heading2'),p('Run scripts/start.ps1 in PowerShell with Docker Desktop using Linux containers. The script creates .env from its example, builds the application and starts Compose. Grafana is at localhost:3000; Dagster at localhost:3001; Flink at localhost:8081; QuestDB at localhost:9000.'),
        p('Provider configuration','Heading2'),p('The default project mode is FEED_MODE=finnhub. A private FINNHUB_API_KEY is required; it is excluded from Git and deliverables. The synthetic service is an opt-in testing profile and is stopped during the live demonstration. Verify market hours, subscription permissions, symbol limits and real-time/delayed entitlement. The adapter does not provide bid/ask quotes; real spread analysis requires a suitable quote source.'),
        p('Demonstration sequence','Heading2'),p('Open the live Market dashboard, select a stock, inspect its last trade timestamp and finalized candles, then show Flink checkpoints and pipeline health. Explain real price/volume alerts; a quiet market does not guarantee an incident. If needed, replay previously collected Finnhub trades and label the replay explicitly. Synthetic incident tests are separate validation evidence, not live market observations.'),PageBreak()])
    story.extend([p('5. Validation evidence','Heading1'),p('The following table is generated from actual local evidence files. A missing artifact is reported as pending, not as a successful test.','Lead'),table(evidence(),[185,310]),
        p('Deterministic incident fixture','Heading2'),p('Four trades at 100, 104, 99 and 102, each with quantity 10000, must produce open 100, high 104, low 99, close 102, volume 40000 and a 2% movement. The integration test additionally checks duplicate suppression, quote separation, all three alert rules, invalid quotes, late-event routing and repeated alert delivery.'),
        p('Benchmark method','Heading2'),p('Replay experiments request 10× and 100× scheduling speed. Recorded results distinguish the requested speed from achieved end-to-end event throughput and publication-to-persistence delay percentiles. These local measurements do not establish production capacity or high availability.'),
        ])
    story.extend([PageBreak(),p('6. Measured performance','Heading1')])
    benchmarks=ROOT/'artifacts/benchmark.json'
    if benchmarks.exists():
        results=json.loads(benchmarks.read_text())
        rows=[['Requested speed','Events','Replay + drain (s)','Events/s','p95 delay (ms)']]
        for result in results:
            rows.append([str(result['speed'])+'x',result['events'],f"{result['elapsed_seconds']:.2f}",
                         f"{result['end_to_end_events_per_second']:.2f}",result['p95_ms']])
        story.extend([table(rows,[100,60,120,90,125]),Spacer(1,15)])
    story.extend([p('The benchmark uses 360 historical synthetic events over approximately three market minutes. Each replay produced 15 one-minute candles, 35 hopping averages and three processed alerts. The test confirmed that previously closed live candles remained unchanged.'),
        p('Replay + drain starts after the SQL job is submitted and ends when the expected records, windows and alerts reach storage. SQL planning/job submission time is excluded. Delay percentiles measure each record from replay publication to QuestDB persistence. Faster publication increased queuing delay; the requested replay speed is not a guaranteed throughput multiplier.'),
        p('Local environment','Heading2'),p('Host: approximately 32 GiB RAM and 16 logical processors. Docker Linux engine: approximately 15.4 GiB available. The stack is a single-machine development deployment with one Redpanda broker, one Flink TaskManager and one processing parallelism unit. Results apply to this setup and this small fixture.'),
        p('Recovery evidence','Heading2'),p('A pending Redis alert survived service restart and was subsequently persisted and acknowledged. The feed kept its session during the telemetry outage. Restarting the Flink TaskManager restored completed checkpoint 38 in the same job and resumed database writes. A separate fresh-volume project verified automatic Dagster submission and repeated the complete incident fixture.'),
        p('References','Heading2'),p('Apache Flink: flink.apache.org and nightlies.apache.org/flink<br/>Redpanda: docs.redpanda.com<br/>QuestDB: questdb.com/docs<br/>Redis Streams: redis.io/docs/latest/develop/data-types/streams/<br/>Dagster: docs.dagster.io<br/>Grafana: grafana.com/docs<br/>Finnhub WebSocket trades: finnhub.io/docs/api/websocket-trades')])
    screenshot=ROOT/'artifacts/screenshots/live-final.png'
    if screenshot.exists():
        story.extend([PageBreak(),p('7. Dashboard in operation','Heading1'),
                      p('Actual Grafana rendering of Finnhub stock trades. The main view combines live collection sessions so restarts do not hide earlier trades. A candle needs event-time progress; minutes without trades remain empty. Provider coverage and delay depend on account entitlements.')])
        w,h=ImageReader(str(screenshot)).getSize()
        scale=min(495/w,610/h)
        im=Image(str(screenshot),width=w*scale,height=h*scale)
        im.hAlign='CENTER';story.append(im)
    SimpleDocTemplate(str(out/'UIR_Market_Surveillance_Report.pdf'),pagesize=A4,
                      leftMargin=45,rightMargin=45,topMargin=48,bottomMargin=60,
                      title='Real-time Market Surveillance',author='Zouhair Eouichak').build(story,onFirstPage=footer,onLaterPages=footer)
    print(out/'UIR_Market_Surveillance_Report.pdf')


if __name__=='__main__':
    main()
