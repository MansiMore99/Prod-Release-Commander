"""Release Commander activities: one agent turn on RocketRide, the plain-code steps that touch production, and Slack."""

import ast
import asyncio
import json
import logging
import re
import urllib.error
import urllib.request

from temporalio import activity
from temporalio.exceptions import ApplicationError

from rocketride import RocketRideClient
from rocketride.schema import Question

import settings
import slack_notify

HEARTBEAT_EVERY_SECS = 2
log = logging.getLogger('release-commander')


def _parse_json(text) -> dict:
    """The agent's answer as a dict; tolerates a fenced block or prose around the JSON."""
    if isinstance(text, (dict, list)):
        return text if isinstance(text, dict) else {'items': text}
    text = str(text or '').strip()
    fenced = re.search(r'```(?:json)?\s*(.*?)```', text, re.S)
    if fenced:
        text = fenced.group(1).strip()
    start, end = text.find('{'), text.rfind('}')
    if start == -1 or end <= start:
        raise ApplicationError(f'the agent did not return JSON: {text[:200]!r}')
    body = text[start : end + 1]
    try:
        return json.loads(body)
    except json.JSONDecodeError:
        # Some models answer with a Python dict (single quotes, True/None); accept that too.
        value = ast.literal_eval(body)
        if isinstance(value, dict):
            return value
        raise


@activity.defn
async def agent_step(step: str, task: str, findings: dict) -> dict:
    """Ask the RocketRide agent to do one check; heartbeat while it works so a dead worker is noticed."""
    info = activity.info()
    log.info('%s: asking the RocketRide agent (attempt %s)', step, info.attempt)
    async with RocketRideClient(uri=settings.ENGINE, auth='local', env=settings.rocketride_env()) as client:
        # Attach to the pipeline the app (or the canvas) already runs; start it if nothing does.
        token = (await client.use(filepath=str(settings.PIPE), use_existing=True, pipelineTraceLevel='full', ttl=0))[
            'token'
        ]
        question = Question(expectJson=True)
        question.addQuestion(f'[workflow step: {step}] {task}')
        question.addContext(f'Workflow {info.workflow_id}. Findings so far (from Temporal): {json.dumps(findings)}')
        chat = asyncio.ensure_future(client.chat(token=token, question=question))
        while not chat.done():
            activity.heartbeat(f'{step}: waiting for the agent')
            await asyncio.wait({chat}, timeout=HEARTBEAT_EVERY_SECS)
        answers = chat.result().get('answers') or []
    if not answers:
        raise ApplicationError(f'the agent returned no answer for {step}')
    log.info('%s: agent answered; Temporal records the result in history', step)
    return {'output': _parse_json(answers[0]), 'attempt': info.attempt}


def _http(method: str, path: str, body: dict | None = None, headers: dict | None = None) -> tuple[int, dict]:
    req = urllib.request.Request(
        settings.APP_URL + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={'Content-Type': 'application/json', **(headers or {})},
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read() or b'{}')
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b'{}')


@activity.defn
async def deploy(service: str, version: str, percent: int, approved_by: str) -> dict:
    """Call the deploy API. The idempotency key is the workflow, version and stage, so a retry never deploys twice."""
    info = activity.info()
    key = f'{info.workflow_id}:{version}:{percent}'
    log.info('deploy %s %s to %s%% (attempt %s, key %s)', service, version, percent, info.attempt, key)
    status, body = await asyncio.to_thread(
        _http,
        'POST',
        '/mock/deploy',
        {'service': service, 'version': version, 'percent': percent, 'approved_by': approved_by},
        {'Idempotency-Key': key},
    )
    if status >= 500:
        log.info('deploy API returned %s, Temporal will retry', status)
        # Retryable: Temporal backs off and calls again with the same key.
        raise ApplicationError(f'deploy API returned {status}: {body.get("error", "unavailable")}')
    if status >= 400:
        raise ApplicationError(f'deploy API refused the deploy: {body}', non_retryable=True)
    return {**body, 'attempt': info.attempt}


@activity.defn
async def check_health(service: str) -> dict:
    """Read live metrics and compare them to the SLO."""
    status, body = await asyncio.to_thread(_http, 'GET', f'/mock/metrics/live/{service}')
    if status != 200:
        raise ApplicationError(f'metrics API returned {status}')
    body['healthy'] = body['p95_ms'] < settings.SLO_P95_MS and body['error_rate_pct'] < settings.SLO_ERROR_PCT
    return {**body, 'attempt': activity.info().attempt}


@activity.defn
async def notify(kind: str, payload: dict) -> dict:
    """Slack: the approval request to each approver ('approval'), its outcome ('decided'), or a thread update.

    Returns {'sent': False} when Slack is not configured, so the deploy runs the same with or without it.
    """
    if not settings.slack_enabled():
        return {'sent': False, 'reason': 'Slack is not configured', 'required': settings.required_approvals()}
    from slack_sdk.errors import SlackApiError

    wid = activity.info().workflow_id
    client = slack_notify.web()
    try:
        if kind == 'approval':
            a, messages = payload['approval'], []
            for target in settings.slack_targets():
                posted = await client.chat_postMessage(
                    channel=target, text=slack_notify.approval_text(a), blocks=slack_notify.approval_blocks(wid, a)
                )
                link = await client.chat_getPermalink(channel=posted['channel'], message_ts=posted['ts'])
                dm = settings.is_user(target)
                name = await slack_notify.real_name(client, target, 'an approver') if dm else target
                messages.append(
                    {
                        'name': name,
                        'dm': dm,
                        'channel': posted['channel'],
                        'ts': posted['ts'],
                        'permalink': link['permalink'],
                    }
                )
            log.info(
                'approval request sent to %s; the workflow waits for the answer', ', '.join(m['name'] for m in messages)
            )
            return {
                'sent': True,
                'messages': messages,
                'approvers': [m['name'] for m in messages if m['dm']],
                'channel_name': ', '.join(m['name'] for m in messages),
                'permalink': messages[0]['permalink'],
                'required': settings.required_approvals(),
            }
        if kind in ('fix', 'fix_done', 'fix_update'):
            client = slack_notify.fix_web()  # the second app, when set up
        if kind == 'fix':
            f, target = payload['fix'], settings.fix_target()
            posted = await client.chat_postMessage(
                channel=target,
                text=slack_notify.fix_text(f),
                blocks=slack_notify.fix_blocks(wid, f, payload['approval']),
            )
            link = await client.chat_getPermalink(channel=posted['channel'], message_ts=posted['ts'])
            name = await slack_notify.real_name(client, target, 'a person') if settings.is_user(target) else target
            log.info('fix task for %s sent to %s', f.get('assignee'), name)
            return {
                'sent': True,
                'dm': settings.is_user(target),
                'app': settings.fix_sender(),
                'channel_name': name,
                'channel': posted['channel'],
                'ts': posted['ts'],
                'permalink': link['permalink'],
            }
        if kind in ('fix_done', 'fix_update'):
            f = payload['fix']
            if (f.get('slack') or {}).get('sent'):
                await client.chat_update(
                    channel=f['slack']['channel'],
                    ts=f['slack']['ts'],
                    text=payload['outcome'] or slack_notify.fix_text(f),
                    blocks=slack_notify.fix_blocks(wid, f, payload['approval'], outcome=payload['outcome'] or None),
                )
            return {'sent': True}
        messages = payload['notice'].get('messages') or []
        for m in messages:
            if kind == 'decided':
                await client.chat_update(
                    channel=m['channel'],
                    ts=m['ts'],
                    text=payload['text'],
                    blocks=slack_notify.approval_blocks(wid, payload['approval'], outcome=payload['text']),
                )
            else:
                await client.chat_postMessage(channel=m['channel'], thread_ts=m['ts'], text=payload['text'])
        log.info('Slack %s: %s', kind, payload.get('text', '')[:80])
        return {'sent': True}
    except SlackApiError as e:
        error = e.response.get('error', str(e))
        if error == 'ratelimited':
            raise  # Temporal retries it
        hint = {
            'channel_not_found': f'check SLACK_CHANNEL in .env ({settings.SLACK_CHANNEL})',
            'not_in_channel': f'invite the bot to {settings.SLACK_CHANNEL}',
            'invalid_auth': 'SLACK_BOT_TOKEN in .env is wrong',
        }.get(error, '')
        log.warning('Slack refused the %s message: %s%s', kind, error, f' ({hint})' if hint else '')
        raise ApplicationError(f'Slack refused the message: {error}', non_retryable=True) from e
