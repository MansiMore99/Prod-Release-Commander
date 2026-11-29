"""Release Commander app backend: the page, its API, the chat with the agent, worker controls, the Slack listener, and
a mock of production (deploy API + metrics) for the demo service.

Run:  .venv/bin/python app.py   then open http://127.0.0.1:8090
"""

import asyncio
import json
import os
import random
import re
import secrets
import signal
import subprocess
import sys
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import uvicorn  # noqa: E402
from fastapi import FastAPI, HTTPException, Request  # noqa: E402
from fastapi.responses import FileResponse, JSONResponse  # noqa: E402
from temporalio.api.enums.v1 import PendingActivityState  # noqa: E402
from temporalio.client import Client, WorkflowUpdateFailedError  # noqa: E402
from temporalio.service import RPCError  # noqa: E402

from rocketride import RocketRideClient  # noqa: E402
from rocketride.schema import Question  # noqa: E402

import settings  # noqa: E402
import slack_notify  # noqa: E402

WORKFLOW_TYPE = 'DeployWorkflow'
OLD_TYPES = ('DeployWorkflow',)  # what a demo reset ends
STATIC = settings.HERE / 'static'
DAY = 86400


class Production:
    """A stand-in for Brightcart's deploy API and metrics, so the rollout has real HTTP calls to make and fail."""

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        now = time.time()
        self.version = settings.PRODUCTION_VERSION
        self.canary: dict | None = None
        # Demo history for the landing page; real deploys made in the demo are added on top.
        self.history: list[dict] = [
            {'version': 'v2.9.1', 'at': now - 2 * DAY - 3 * 3600, 'status': 'live', 'note': 'canary passed'},
            {'version': 'v2.9.0', 'at': now - 5 * DAY - 6 * 3600, 'status': 'replaced', 'note': 'canary passed'},
            {'version': 'v2.8.4', 'at': now - 9 * DAY, 'status': 'rolled back', 'note': 'canary unhealthy'},
        ]
        self.calls: list[dict] = []
        self.by_key: dict[str, dict] = {}
        self.failed: set[str] = set()
        self.seq = 1900
        # The first deploy call of each workflow gets a 503, to show Temporal's retry with the same key.
        self.fail_first = os.environ.get('RELEASE_COMMANDER_DEPLOY_FAILS_ONCE', '1') == '1'

    def live(self) -> dict:
        return {'p95_ms': random.randint(286, 322), 'error_rate_pct': round(random.uniform(0.2, 0.4), 1)}


prod = Production()
state: dict = {
    'temporal': None,
    'rr': None,
    'token': None,
    'progress': {},
    'outages': [],
    'slack': None,
    'approvers': [],
}
samples: deque = deque(maxlen=150)  # checkout-api, one sample a second: the page's latency chart


def backfill_samples() -> None:
    """Start the chart with two minutes of the mock's current state, so the page never opens on an empty chart."""
    now = int(time.time() * 1000)
    samples.clear()
    samples.extend({'t': now - (120 - i) * 1000, **prod.live()} for i in range(120))


async def sample_production() -> None:
    """Measure checkout-api once a second, so the page can draw the last two minutes as soon as it opens."""
    while True:
        samples.append({'t': int(time.time() * 1000), **prod.live()})
        await asyncio.sleep(1)


# ---------------------------------------------------------------- RocketRide


async def rocketride_token() -> str:
    """The running pipeline's token; starts the pipeline if nothing runs it (or the engine restarted)."""
    rr: RocketRideClient = state['rr']
    if not rr.is_connected():
        await rr.connect()
    if not state['token']:
        state['token'] = (
            await rr.use(filepath=str(settings.PIPE), use_existing=True, pipelineTraceLevel='full', ttl=0)
        )['token']
    return state['token']


async def ask_agent(text: str) -> str:
    for attempt in (1, 2):
        try:
            question = Question()
            question.addQuestion(text)
            answers = (await state['rr'].chat(token=await rocketride_token(), question=question)).get('answers') or []
            return str(answers[0]) if answers else '(the agent returned no answer)'
        except Exception:
            state['token'] = None  # the pipeline may have stopped; start or re-attach once
            if attempt == 2:
                raise
    return ''


async def seed_files() -> int:
    """Put the demo evidence in the RocketRide file store, where the agent's file tool reads it."""
    try:
        await state['rr'].fs_rmdir(settings.STORE_DIR, recursive=True)  # only this demo's folder, so no stale files
    except RuntimeError:
        pass  # not there yet
    count = 0
    for path in sorted(settings.DATA.rglob('*')):
        if path.is_file():
            await state['rr'].fs_write_string(
                f'{settings.STORE_DIR}/{path.relative_to(settings.DATA).as_posix()}', path.read_text()
            )
            count += 1
    return count


# ---------------------------------------------------------------- Slack


async def record_decision(web, wid: str, user: dict, decision: str, feedback: str, channel: str | None) -> None:
    """A decision from Slack becomes the workflow's review Update, the same call the page makes."""
    name = await slack_notify.real_name(web, user.get('id', ''), user.get('name') or user.get('username') or 'someone')
    try:
        await (
            state['temporal']
            .get_workflow_handle(wid)
            .execute_update(
                'review',
                {'decision': decision, 'approver': name, 'via': 'Slack', 'feedback': feedback},
                rpc_timeout=timedelta(seconds=20),
            )
        )
    except (WorkflowUpdateFailedError, RPCError) as e:
        cause = getattr(e, 'cause', None)
        reason = getattr(cause, 'message', None) or getattr(e, 'message', None) or str(e)
        if channel:
            await web.chat_postEphemeral(channel=channel, user=user.get('id'), text=f'Not recorded: {reason}')
        else:
            await web.chat_postMessage(channel=user.get('id'), text=f'Not recorded: {reason}')


async def on_slack_action(web, payload: dict) -> None:
    """Approve records the decision; Reject opens a form for feedback, and the form's submission records it."""
    user = payload.get('user') or {}
    if payload.get('type') == 'block_actions' and payload.get('actions'):
        action = payload['actions'][0]
        if action.get('action_id') == 'approve':
            await record_decision(web, action['value'], user, 'approve', '', (payload.get('channel') or {}).get('id'))
        elif action.get('action_id') in ('fix_start', 'fix_done'):
            name = await slack_notify.real_name(web, user.get('id', ''), user.get('name') or 'someone')
            step = 'start_fix' if action['action_id'] == 'fix_start' else 'finish_fix'
            try:
                await update(action['value'], step, {'by': name, 'via': 'Slack'})
            except HTTPException as e:
                await web.chat_postEphemeral(
                    channel=(payload.get('channel') or {}).get('id'),
                    user=user.get('id'),
                    text=f'Not recorded: {e.detail}',
                )
        elif action.get('action_id') == 'reject':
            wid, _, version = action['value'].partition('|')
            # Slack allows 3 s from the click to open the form, so open it first; the Update's validator checks state.
            await web.views_open(trigger_id=payload['trigger_id'], view=slack_notify.reject_form(wid, version))
    elif (
        payload.get('type') == 'view_submission' and (payload.get('view') or {}).get('callback_id') == 'reject_feedback'
    ):
        view = payload['view']
        values = (view.get('state') or {}).get('values') or {}
        feedback = ((values.get('feedback') or {}).get('text') or {}).get('value') or ''
        await record_decision(web, view['private_metadata'], user, 'reject', feedback.strip(), None)


async def start_slack() -> None:
    """Listen for Slack clicks and form submissions (Socket Mode, so it works on localhost)."""
    if not settings.slack_enabled():
        print('Slack not configured: approvals happen in the app (see README to add Slack)')
        return
    from slack_sdk.socket_mode.aiohttp import SocketModeClient
    from slack_sdk.socket_mode.response import SocketModeResponse

    async def listen(app_token: str, web):
        client = SocketModeClient(app_token=app_token, web_client=web)

        async def on_request(sm, req) -> None:
            await sm.send_socket_mode_response(SocketModeResponse(envelope_id=req.envelope_id))
            if req.type == 'interactive':
                try:
                    await on_slack_action(web, req.payload or {})
                except Exception as e:  # one bad click must not stop the listener
                    print(f'Slack action failed: {e}')

        client.socket_mode_request_listeners.append(on_request)
        await client.connect()
        return client

    web = slack_notify.web()
    state['slack'] = await listen(settings.SLACK_APP_TOKEN, web)
    if settings.fix_listens():
        # The second app (fix tasks) gets its own connection, so clicks on its buttons reach the workflow too.
        state['slack_fix'] = await listen(settings.SLACK_FIX_APP_TOKEN, slack_notify.fix_web())
        print(f'Slack connected: fix tasks come from {settings.FIX_APP_NAME}')
    targets = settings.slack_targets()
    state['approvers'] = [await slack_notify.real_name(web, t, t) for t in targets if settings.is_user(t)]
    print(f'Slack connected: approval requests go to {", ".join(state["approvers"]) or settings.SLACK_CHANNEL}')


@asynccontextmanager
async def lifespan(_: FastAPI):
    settings.LOGS.mkdir(parents=True, exist_ok=True)
    state['temporal'] = await Client.connect(settings.TEMPORAL)
    state['rr'] = RocketRideClient(
        uri=settings.ENGINE,
        auth='local',
        env=settings.rocketride_env(),
        persist=True,
        client_name='release-commander-app',
    )
    await state['rr'].connect()
    print(f'Seeded {await seed_files()} files to the RocketRide file store under {settings.STORE_DIR}/')
    # Restart the pipeline if it is already running, so it runs the .pipe as it is on disk now.
    pipe = json.loads(settings.PIPE.read_text())
    try:
        await state['rr'].terminate(await state['rr'].get_task_token(pipe['project_id'], 'chat_1'))
    except RuntimeError:
        pass  # not running yet, which is the normal case after an engine start
    await rocketride_token()
    try:
        await start_slack()
    except Exception as e:  # a bad token should not stop the demo; approvals fall back to the app
        print(f'Slack not connected ({e}); approvals happen in the app')
    print(f'{settings.APP_NAME} pipeline running. Open {settings.APP_URL}')
    backfill_samples()
    sampler = asyncio.create_task(sample_production())
    yield
    sampler.cancel()
    for key in ('slack', 'slack_fix'):
        if state.get(key):
            await state[key].close()
    await state['rr'].disconnect()


app = FastAPI(lifespan=lifespan)


# ---------------------------------------------------------------- page


@app.get('/')
async def index():
    return FileResponse(STATIC / 'index.html', headers={'Cache-Control': 'no-store'})


# ---------------------------------------------------------------- the deployment: Temporal state


def _pending(desc) -> list[dict]:
    out = []
    for pa in desc.raw_description.pending_activities:
        out.append(
            {
                'activity': pa.activity_type.name,
                'attempt': pa.attempt,
                'state': PendingActivityState.Name(pa.state).removeprefix('PENDING_ACTIVITY_STATE_'),
                'last_failure': pa.last_failure.message if pa.HasField('last_failure') else '',
                'last_heartbeat_secs_ago': (
                    round(time.time() - pa.last_heartbeat_time.ToSeconds(), 1)
                    if pa.HasField('last_heartbeat_time')
                    else None
                ),
            }
        )
    return out


async def progress_of(wid: str) -> tuple[dict | None, bool]:
    """The workflow's state from its Query; with no worker to answer, the last state seen (it is safe in Temporal)."""
    try:
        progress = await state['temporal'].get_workflow_handle(wid).query('progress', rpc_timeout=timedelta(seconds=2))
        state['progress'][wid] = progress
        return progress, True
    except Exception:
        return state['progress'].get(wid), False


@app.get('/api/deploy/{wid}')
async def deployment(wid: str):
    handle = state['temporal'].get_workflow_handle(wid)
    try:
        desc = await handle.describe()
    except RPCError as e:
        raise HTTPException(404, f'no workflow {wid}: {e.message}')
    if desc.workflow_type != WORKFLOW_TYPE:
        raise HTTPException(404, f'{wid} is not a deploy (it is a {desc.workflow_type})')
    progress, answered = await progress_of(wid)
    info = desc.raw_description.workflow_execution_info
    return {
        'workflow_id': wid,
        'run_id': desc.run_id,
        'temporal_status': desc.status.name if desc.status else 'UNKNOWN',
        'temporal_link': settings.temporal_link(wid),
        'history_events': info.history_length,
        'started_at': desc.start_time.isoformat() if desc.start_time else None,
        'progress': progress,
        'progress_is_live': answered,
        'pending': _pending(desc),
    }


async def update(wid: str, name: str, arg: dict):
    """Send an Update to the deploy; a refusal from its validator comes back as a 409 with the reason."""
    try:
        return await (
            state['temporal'].get_workflow_handle(wid).execute_update(name, arg, rpc_timeout=timedelta(seconds=20))
        )
    except WorkflowUpdateFailedError as e:
        raise HTTPException(409, getattr(e.cause, 'message', None) or str(e))
    except RPCError as e:
        raise HTTPException(503, f'Temporal could not deliver it: {e.message}')


@app.post('/api/deploy/{wid}/assign')
async def assign(wid: str, body: dict):
    """The release owner assigns the fix after a rejection: a team and a person."""
    arg = {'team': body.get('team'), 'name': str(body.get('name') or '').strip(), 'by': body.get('by') or ''}
    return {'message': await update(wid, 'assign', arg)}


@app.post('/api/deploy/{wid}/fix-start')
async def fix_start(wid: str, body: dict):
    return {'message': await update(wid, 'start_fix', {'by': body.get('by') or '', 'via': 'the app'})}


@app.post('/api/deploy/{wid}/fix-done')
async def fix_done(wid: str, body: dict):
    return {'message': await update(wid, 'finish_fix', {'by': body.get('by') or '', 'via': 'the app'})}


@app.post('/api/deploy/{wid}/review')
async def review(wid: str, body: dict):
    handle = state['temporal'].get_workflow_handle(wid)
    decision = {
        'decision': body.get('decision'),
        'approver': body.get('approver') or '',
        'via': 'the app',
        'feedback': str(body.get('feedback') or '').strip(),
    }
    try:
        message = await handle.execute_update('review', decision, rpc_timeout=timedelta(seconds=20))
    except WorkflowUpdateFailedError as e:
        raise HTTPException(409, getattr(e.cause, 'message', None) or str(e))
    except RPCError as e:
        raise HTTPException(503, f'Temporal could not deliver the decision: {e.message}')
    return {'message': message}


# ---------------------------------------------------------------- chat → agent → Temporal


def deploy_brief(wid: str, p: dict) -> dict:
    """What the agent needs to act on a chat message about one deployment, and to answer questions about it."""
    a = p.get('approval') or {}
    return {
        'workflow_id': wid,
        'status': p['status'],
        'paused': p['paused'],
        'can_stop': p.get('can_stop'),
        'version': p['version'],
        'round': p['round'],
        'production_runs': prod.version,
        'steps': [{k: s.get(k) for k in ('title', 'status', 'summary', 'attempts')} for s in p['steps']],
        'agent_review': {k: a.get(k) for k in ('risk', 'recommendation', 'summary', 'tests', 'security', 'watch')},
        'approvals_required': p['required'],
        'approval_request_sent_to': (p.get('notice') or {}).get('channel_name') or 'the app only (Slack off)',
        'decisions': p['decisions'],
        'earlier_rounds': p['history'],
        'chat_controls_used': p['signals'],
        'fix_after_rejection': p.get('fix'),
        'result': p['result'],
        'links': {'temporal_ui': settings.temporal_link(wid), 'dashboard': f'{settings.APP_URL}/#{wid}'},
    }


async def new_deploy(answer: str, since: datetime) -> str | None:
    """The DeployWorkflow the agent just started, if it started one (its reply names the workflow id)."""
    for wid in dict.fromkeys(re.findall(r'deploy-[a-z0-9][a-z0-9-]*[a-z0-9]', answer)):
        try:
            desc = await state['temporal'].get_workflow_handle(wid).describe()
        except RPCError:
            continue
        if desc.workflow_type == WORKFLOW_TYPE and desc.start_time and desc.start_time >= since - timedelta(seconds=2):
            return wid
    return None


@app.post('/api/agent')
async def agent(body: dict):
    """One chat message to the RocketRide agent. With a deployment open, the agent gets its live state and acts on
    it through its Temporal tool (pause, resume, stop, retry); otherwise it can start a new deployment.
    """
    text = str(body.get('text') or '').strip()[:500]
    if not text:
        raise HTTPException(400, 'type a message first')
    wid = str(body.get('workflow_id') or '').strip()
    progress = (await progress_of(wid))[0] if wid else None
    suffix = f'New deploy id suffix: {secrets.token_hex(2)}'
    if progress:
        brief = json.dumps(deploy_brief(wid, progress), default=str)
        message = f'[chat about deployment {wid}] Current state from Temporal: {brief}\n{suffix}\nRelease owner: {text}'
    else:
        message = (
            f'[chat, no deployment open] Production runs {settings.SERVICE} {prod.version}. '
            f'Temporal UI: {settings.TEMPORAL_UI}\n{suffix}\nRelease owner: {text}'
        )
    since = datetime.now(timezone.utc)
    answer = await ask_agent(message)
    started = await new_deploy(answer, since)
    return {'answer': answer.replace('**', '').strip(), 'workflow_id': started if started != wid else None}


# ---------------------------------------------------------------- worker controls


def worker_pid() -> int | None:
    try:
        pid = int(settings.WORKER_PIDFILE.read_text().strip())
    except (OSError, ValueError):
        return None
    try:
        # A worker this app started is its child: once killed it stays a zombie (and looks alive) until reaped here.
        if os.waitpid(pid, os.WNOHANG)[0] == pid:
            return None
    except ChildProcessError:
        pass  # not our child (started from a terminal); its parent reaps it
    try:
        os.kill(pid, 0)
        return pid
    except OSError:
        return None


ANSI = re.compile(r'\x1b\[[0-9;]*m')  # the Temporal SDK colours its log lines


def log_tail(lines: int = 7) -> list[str]:
    try:
        text = ANSI.sub('', settings.WORKER_LOG.read_text(errors='replace'))
        return [line[:220] for line in text.splitlines()[-lines:]]
    except OSError:
        return []


def track_worker(online: bool) -> None:
    """Record when the worker went down and came back."""
    now = datetime.now(timezone.utc).isoformat()
    outages = state['outages']
    is_open = bool(outages) and outages[-1]['up_at'] is None
    if not online and not is_open:
        outages.append({'down_at': now, 'up_at': None})
        del outages[:-20]
    elif online and is_open:
        outages[-1]['up_at'] = now


@app.get('/api/ops')
async def ops():
    pid = worker_pid()
    track_worker(pid is not None)
    last = samples[-1] if samples else prod.live()
    slack_on = settings.slack_enabled()
    return {
        'app_name': settings.APP_NAME,
        'worker': {'online': pid is not None, 'pid': pid, 'log': log_tail()},
        'production': {
            'service': settings.SERVICE,
            'version': prod.version,
            'canary': prod.canary,
            'p95_ms': last['p95_ms'],
            'error_rate_pct': last['error_rate_pct'],
            'slo_ms': settings.SLO_P95_MS,
            'slo_error_pct': settings.SLO_ERROR_PCT,
            'deploys': prod.history[:4],
        },
        'policy': {
            'required': settings.required_approvals(),
            'approvers': state['approvers'] or ([settings.SLACK_CHANNEL] if slack_on else []),
            'via': 'Slack' if slack_on else 'this app',
            'canary_percent': settings.CANARY_PERCENT,
            'watch_secs': settings.WATCH_SECS,
        },
        'temporal_ui': settings.TEMPORAL_UI,
        'outages': state['outages'],
        'history': list(samples),
        'slack': {'enabled': slack_on, 'connected': state['slack'] is not None, 'channel': settings.SLACK_CHANNEL},
    }


@app.post('/api/ops/worker/kill')
async def kill_worker():
    pid = worker_pid()
    if pid is None:
        raise HTTPException(409, 'the worker is not running')
    os.kill(pid, signal.SIGKILL)
    track_worker(False)
    with settings.WORKER_LOG.open('a') as f:
        f.write(f'{time.strftime("%H:%M:%S")} ---- process {pid} killed with SIGKILL (kill -9) ----\n')
    return {'killed': pid, 'signal': 'SIGKILL'}


@app.post('/api/ops/worker/start')
async def start_worker():
    if (pid := worker_pid()) is not None:
        return {'pid': pid, 'already_running': True}
    settings.WORKER_PIDFILE.unlink(missing_ok=True)
    with settings.WORKER_LOG.open('a') as log:
        subprocess.Popen(
            [sys.executable, str(settings.HERE / 'worker.py')],
            cwd=settings.HERE,
            stdout=log,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
    for _ in range(50):
        if (pid := worker_pid()) is not None:
            track_worker(True)
            return {'pid': pid, 'already_running': False}
        await asyncio.sleep(0.1)
    raise HTTPException(500, f'the worker did not start; see {settings.WORKER_LOG}')


async def publish_production() -> None:
    """Keep production.json in the file store true to the mock, so the agent's next check reads what really runs."""
    data = json.loads((settings.DATA / 'production.json').read_text())
    if prod.version != data['current_version']:
        data.update(current_version=prod.version, deployed='just now')
    await state['rr'].fs_write_json(f'{settings.STORE_DIR}/production.json', data)


@app.post('/api/reset')
async def reset(body: dict | None = None):
    """End open deployments. Unless keep_production is set, also put production back to its starting version."""
    ended = []
    types = ' OR '.join(f"WorkflowType='{t}'" for t in OLD_TYPES)
    async for wf in state['temporal'].list_workflows(f"({types}) AND ExecutionStatus='Running'"):
        await state['temporal'].get_workflow_handle(wf.id).terminate('demo reset')
        ended.append(wf.id)
    if (body or {}).get('keep_production'):
        prod.canary = None
    else:
        prod.reset()
        backfill_samples()
        await publish_production()
    state['progress'].clear()
    state['outages'].clear()
    return {'terminated': ended}


# ---------------------------------------------------------------- mock production


@app.post('/mock/deploy')
async def mock_deploy(request: Request):
    key = request.headers.get('Idempotency-Key', '')
    body = await request.json()
    wid = key.split(':')[0]
    prod.calls.append({'key': key, 'at': time.time()})
    if key and key in prod.by_key:
        return {**prod.by_key[key], 'replayed': True}
    if prod.fail_first and wid and wid not in prod.failed:
        prod.failed.add(wid)
        return JSONResponse({'error': 'deploy controller busy, try again'}, status_code=503)
    version, percent = str(body.get('version', '')), int(body.get('percent', -1))
    if (
        body.get('service') != settings.SERVICE
        or not version.startswith('v')
        or percent not in (0, settings.CANARY_PERCENT, 100)
    ):
        return JSONResponse({'error': f'unknown service, version or stage: {body}'}, status_code=400)
    from_version = prod.version
    if percent == 0:
        prod.canary = None
    elif percent < 100:
        prod.canary = {'version': version, 'percent': percent}
    else:
        prod.version, prod.canary = version, None
        for d in prod.history:
            if d['status'] == 'live':
                d['status'] = 'replaced'
        prod.history.insert(
            0,
            {'version': version, 'at': time.time(), 'status': 'live', 'note': f'approved by {body.get("approved_by")}'},
        )
        try:
            await publish_production()
        except RuntimeError as e:
            print(f'Could not update production.json in the file store: {e}')
    prod.seq += 1
    deploy = {
        'deploy_id': f'd-{prod.seq}',
        'service': settings.SERVICE,
        'from_version': from_version,
        'to_version': version,
        'percent': percent,
        'at': datetime.now(timezone.utc).strftime('%H:%M:%S UTC'),
    }
    if key:
        prod.by_key[key] = deploy
    return deploy


@app.get('/mock/metrics/live/{service}')
async def mock_metrics(service: str):
    return {'service': service, 'version': prod.version, 'canary': prod.canary, **prod.live()}


if __name__ == '__main__':
    uvicorn.run(app, host='127.0.0.1', port=settings.APP_PORT, log_level='warning')
