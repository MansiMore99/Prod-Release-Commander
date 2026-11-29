"""DeployWorkflow: a durable production release.

The RocketRide agent checks the release (one Activity per check). People approve or reject it in Slack or the app
(an Update); a rejection carries feedback and the workflow waits, in the same run, for a retry with a new version or
a stop. Plain code then rolls it out: a canary, a durable timer to watch it, then everyone. The release owner can
pause, resume, stop or retry from chat at any point; those arrive as Signals from the agent's Temporal tool.
"""

import asyncio
import re
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError

with workflow.unsafe.imports_passed_through():
    import settings
    from activities import agent_step, check_health, deploy, notify

APPROVAL_TIMEOUT = timedelta(hours=24)
RETRY_TIMEOUT = timedelta(days=3)
AGENT_RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_attempts=5)
# Production calls retry until they succeed; the idempotency key makes that safe.
DEPLOY_RETRY = RetryPolicy(
    initial_interval=timedelta(seconds=1), backoff_coefficient=2.0, maximum_interval=timedelta(seconds=10)
)
# Slack is best effort: if it stays down, the deploy still waits for a decision from the app.
NOTIFY_RETRY = RetryPolicy(initial_interval=timedelta(seconds=1), maximum_attempts=4)

CANARY = settings.CANARY_PERCENT
STEPS = [
    ('changes', 'What changed', 'agent'),
    ('quality', 'Tests and security', 'agent'),
    ('production', 'Production health', 'agent'),
    ('brief', 'Risk and recommendation', 'agent'),
    ('approval', 'Approval', 'person'),
    ('canary', f'Canary · {CANARY}% of traffic', 'code'),
    ('watch', 'Watch the canary', 'code'),
    ('rollout', 'Roll out to 100%', 'code'),
    ('verify', 'Verify', 'code'),
]
CHECKS = [s[0] for s in STEPS if s[2] == 'agent']

TASKS = {
    'changes': (
        'Read release-commander/release/changes.json. Return JSON {"count": <number of pull requests>, '
        '"highlights": ["<the 3 most important changes, a few words each>"], '
        '"risky": [{"pr": "#<number>", "why": "<under 12 words>"}] (at most 2, only what the file shows), '
        '"migration": true|false}.'
    ),
    'quality': (
        'Read release-commander/release/ci.json and release-commander/release/staging.json in one wave. Return JSON '
        '{"tests": "<passed and failed counts, a few words>", "security": "<findings by severity, a few words>", '
        '"staging": "<soak hours, p95 and error rate, a few words>", '
        '"issues": ["<anything that should worry an approver; empty if none>"]}.'
    ),
    'production': (
        'Read release-commander/production.json and release-commander/deploy-policy.md in one wave. Return JSON '
        '{"current_version": "", "healthy": true|false, "p95_ms": 0, "error_rate_pct": 0, '
        '"error_budget_left_pct": 0, "change_freeze": true|false, "open_incidents": 0, "notes": "<one line>"}.'
    ),
    'brief': (
        'Using the findings so far and release-commander/deploy-policy.md, brief the approvers on deploying '
        '{version}.{feedback} Return JSON {"risk": "low|medium|high", "recommendation": "approve|hold", '
        '"summary": "<at most 35 words for the approvers, only facts from the findings>", '
        '"watch": "<under 15 words: what to watch during the canary>"}.'
    ),
    'route': (
        'An approver rejected the deploy of {version} with this feedback: "{feedback}". Read '
        'release-commander/release/changes.json and release-commander/teams.md in one wave. Find the pull request '
        'the feedback is about and the team that should do the fix. Return JSON {"pr": "#<number>, or empty if no '
        'pull request fits", "title": "<its title>", "author": "<its author>", "team": "engineering|devops|gtm", '
        '"task": "<the fix to do, under 15 words>", "why": "<why this pull request and team, under 15 words>"}.'
    ),
}
TEAMS = {'engineering': 'Engineering team', 'devops': 'DevOps team', 'gtm': 'GTM team'}


def normalize_version(value: Any) -> str:
    """'v3', '3', 'v.122', 'V.2', 'version 12' -> 'v3', 'v3', 'v122', 'v2', 'v12'."""
    text = str(value or '').strip().lower().replace(' ', '')
    text = re.sub(r'^(version|ver|v)\.?', '', text).strip('.')
    text = re.sub(r'[^0-9a-z.\-]', '', text)
    return f'v{text}' if text else ''


def _text(value: Any) -> str:
    """A signal argument as text: the agent may send a string or an object such as {"reason": "..."}."""
    if isinstance(value, dict):
        return str(value.get('reason') or value.get('note') or value.get('text') or '').strip()
    return str(value or '').strip()


def _summary(step: str, out: dict) -> str:
    """A one-line description of a finished check."""
    g = out.get
    if step == 'changes':
        return f'{g("count", "?")} pull requests · ' + '; '.join((g('highlights') or [])[:3])
    if step == 'quality':
        return f'Tests: {g("tests", "?")} · Security: {g("security", "?")}'
    if step == 'production':
        return f'{g("current_version", "?")} healthy: {g("healthy")} · error budget left {g("error_budget_left_pct", "?")}%'
    if step == 'brief':
        return f'Risk {g("risk", "?")} · recommend {g("recommendation", "?")}'
    return ''


@workflow.defn
class DeployWorkflow:
    def __init__(self) -> None:
        self.request: dict = {}
        self.status = 'CHECKING'
        self.round = 0
        self.version = ''
        self.steps: list[dict] = []
        self.past: list[dict] = []  # earlier rounds, so a rejected round stays visible after the retry
        self.findings: dict = {}
        self.approval: dict | None = None
        self.required = 1
        self.decisions: list[dict] = []
        self.history: list[dict] = []
        self.notice: dict = {}
        self.paused = False
        self.stop_note: str | None = None
        self.retry_request: dict | None = None
        self.fix: dict | None = None  # after a rejection: the fix, who it is assigned to, and whether it is done
        self.signals: list[dict] = []
        self.rollout_started = False
        self.result: dict | None = None

    # ------------------------------------------------------------ helpers

    def _new_round(self, version: str) -> None:
        if self.steps:
            self.past.append({'round': self.round, 'version': self.version, 'steps': self.steps, 'notice': self.notice})
        self.round += 1
        self.version = version
        self.status = 'CHECKING'
        self.steps = [{'id': i, 'title': t, 'by': b, 'status': 'pending', 'attempts': 0} for i, t, b in STEPS]
        self.findings, self.approval, self.decisions, self.notice, self.fix = {}, None, [], {}, None

    def _step(self, step_id: str) -> dict:
        return next(s for s in self.steps if s['id'] == step_id)

    def _begin(self, step_id: str) -> dict:
        s = self._step(step_id)
        s.update(status='running', started_at=workflow.now().isoformat())
        return s

    def _end(self, step_id: str, status: str, summary: str = '', attempts: int = 1, output=None) -> None:
        s = self._step(step_id)
        s.update(status=status, ended_at=workflow.now().isoformat(), summary=summary, attempts=attempts, output=output)

    def _finish(self, status: str, **result) -> dict:
        self.status = status
        self.paused = False
        for s in self.steps:
            if s['status'] in ('pending', 'running'):
                s['status'] = 'skipped'
        self.result = {'status': status, 'service': self.request.get('service'), 'version': self.version, **result}
        return self.result

    def _approvals(self) -> list[dict]:
        return [d for d in self.decisions if d['decision'] == 'approve']

    def _rejection(self) -> dict | None:
        return next((d for d in self.decisions if d['decision'] == 'reject'), None)

    async def _notify(self, kind: str, payload: dict) -> dict:
        """Tell the approvers in Slack; a Slack outage never blocks or fails the deploy."""
        if kind != 'approval' and not self.notice.get('sent'):
            return {'sent': False}
        try:
            return await workflow.execute_activity(
                notify,
                args=[kind, {**payload, 'notice': self.notice} if kind != 'approval' else payload],
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=NOTIFY_RETRY,
            )
        except ActivityError as e:
            return {'sent': False, 'reason': str(e.cause or e)}

    async def _post_fix(self, kind: str, outcome: str = '') -> dict:
        """The fix task in Slack ('fix'), or its outcome ('fix_done'). Best effort, like every Slack message."""
        try:
            return await workflow.execute_activity(
                notify,
                args=[kind, {'fix': self.fix, 'approval': self.approval, 'outcome': outcome}],
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=NOTIFY_RETRY,
            )
        except ActivityError as e:
            return {'sent': False, 'reason': str(e.cause or e)}

    async def _route(self, version: str, rejection: dict) -> None:
        """The agent matches the feedback to a pull request and suggests the team that should fix it."""
        task = TASKS['route'].replace('{version}', version).replace('{feedback}', rejection['feedback'])
        try:
            done = await workflow.execute_activity(
                agent_step,
                args=['route', task, {'request': self.request, 'version': version, **self.findings}],
                start_to_close_timeout=timedelta(minutes=3),
                heartbeat_timeout=timedelta(seconds=10),
                retry_policy=AGENT_RETRY,
            )
            out = done['output']
        except ActivityError:
            out = {}  # the owner can still assign the fix by hand
        team = str(out.get('team') or '').lower()
        self.fix.update(
            pr=str(out.get('pr') or ''),
            title=str(out.get('title') or ''),
            author=str(out.get('author') or ''),
            suggested=team if team in TEAMS else '',
            task=str(out.get('task') or rejection['feedback']),
            why=str(out.get('why') or ''),
            routed_at=workflow.now().isoformat(),
            status='unassigned',
        )

    async def _gate(self) -> bool:
        """Between steps: wait while paused. True when the release owner has stopped the deploy."""
        if self.paused and self.stop_note is None:
            await workflow.wait_condition(lambda: not self.paused or self.stop_note is not None)
        return self.stop_note is not None

    async def _deploy(self, version: str, percent: int, by: str) -> dict:
        return await workflow.execute_activity(
            deploy,
            args=[self.request['service'], version, percent, by],
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=DEPLOY_RETRY,
        )

    async def _stopped(self, after: str) -> dict:
        await self._notify(
            'decided',
            {
                'approval': self.approval,
                'text': f':octagonal_sign: *Stopped* by the release owner {after}. Production is unchanged.',
            },
        )
        return self._finish('STOPPED', reason=self.stop_note, after=after)

    async def _stop_canary(self, version: str) -> dict:
        await self._deploy(version, 0, 'stopped by the release owner')
        await self._notify(
            'decided',
            {
                'approval': self.approval,
                'text': ':octagonal_sign: *Stopped* by the release owner. The canary was rolled back.',
            },
        )
        return self._finish('STOPPED', reason=self.stop_note, after='during the canary; the canary was rolled back')

    # ------------------------------------------------------------ the release

    @workflow.run
    async def run(self, request: Any) -> dict:
        req = request if isinstance(request, dict) else {'version': request}
        self.request = {
            'service': req.get('service') or settings.SERVICE,
            'requested_by': str(req.get('requested_by') or 'the release owner'),
            'note': str(req.get('note') or ''),
        }
        version = normalize_version(req.get('version'))
        if not version:
            self._new_round('')
            return self._finish('NEEDS_HUMAN', reason='no version to deploy was given')
        feedback = ''

        while True:
            self._new_round(version)

            # 1-4: the agent checks the release, one durable turn per check. Findings live in workflow state,
            # so a crash loses at most the check that was running, and each check sees everything found before it.
            for step_id in CHECKS:
                if await self._gate():
                    return await self._stopped('during the checks')
                self._begin(step_id)
                task = TASKS[step_id].replace('{version}', version).replace('{feedback}', feedback)
                try:
                    done = await workflow.execute_activity(
                        agent_step,
                        args=[step_id, task, {'request': self.request, 'version': version, **self.findings}],
                        start_to_close_timeout=timedelta(minutes=3),
                        heartbeat_timeout=timedelta(seconds=10),
                        retry_policy=AGENT_RETRY,
                    )
                except ActivityError as e:
                    self._end(step_id, 'failed', str(e.cause or e))
                    return self._finish('NEEDS_HUMAN', reason=f'{step_id} failed: {e.cause or e}')
                self.findings[step_id] = done['output']
                self._end(step_id, 'done', _summary(step_id, done['output']), done['attempt'], done['output'])
            if await self._gate():
                return await self._stopped('during the checks')

            # 5: ask the approvers and wait. Nothing runs while it waits; the wait survives worker restarts.
            f = self.findings
            brief, prod, quality = f.get('brief') or {}, f.get('production') or {}, f.get('quality') or {}
            self.approval = {
                'service': self.request['service'],
                'from_version': prod.get('current_version') or settings.PRODUCTION_VERSION,
                'to_version': version,
                'requested_by': self.request['requested_by'],
                'round': self.round,
                'risk': brief.get('risk', ''),
                'recommendation': brief.get('recommendation', ''),
                'summary': brief.get('summary', ''),
                'watch': brief.get('watch', ''),
                'tests': quality.get('tests', ''),
                'security': quality.get('security', ''),
                'previous': self.history[-1] if self.history else None,
            }
            self.status = 'WAITING_APPROVAL'
            self._begin('approval')
            self.notice = await self._notify('approval', {'approval': self.approval})
            self.required = int(self.notice.get('required') or 1)
            try:
                await workflow.wait_condition(
                    lambda: (
                        self.stop_note is not None
                        or self._rejection() is not None
                        or len(self._approvals()) >= self.required
                    ),
                    timeout=APPROVAL_TIMEOUT,
                )
            except asyncio.TimeoutError:
                self._end('approval', 'failed', 'Nobody answered in 24 h')
                await self._notify(
                    'decided',
                    {'approval': self.approval, 'text': ':alarm_clock: No answer in 24 h. Nothing was deployed.'},
                )
                return self._finish('EXPIRED', reason='nobody answered in 24 h')
            if self.stop_note is not None:
                self._end('approval', 'failed', 'Stopped before anyone answered')
                return await self._stopped('before approval')

            rejection = self._rejection()
            if rejection is None:
                break
            # A rejection keeps the run: record the feedback, then wait for a retry with a new version, or a stop.
            self._end('approval', 'rejected', f'Rejected by {rejection["approver"]}', output=rejection)
            self.history.append({'round': self.round, 'version': version, 'outcome': 'rejected', **rejection})
            self.status = 'CHANGES_REQUESTED'
            await self._notify(
                'decided',
                {
                    'approval': self.approval,
                    'text': f':no_entry: *Rejected* by {rejection["approver"]}: "{rejection["feedback"]}"\n'
                    'The workflow is waiting for the fix.',
                },
            )
            # The fix: the agent finds the pull request and a team, the release owner assigns a person (Update
            # `assign`), the person gets the task in Slack and marks it done (Update `finish_fix`). Then the same
            # workflow checks the release again and asks for approval again.
            self.fix = {'status': 'routing', 'feedback': rejection['feedback'], 'approver': rejection['approver']}
            self.history[-1]['fix'] = self.fix
            await self._route(version, rejection)
            try:
                await workflow.wait_condition(
                    lambda: (
                        self.stop_note is not None or self.retry_request is not None or self.fix['status'] == 'done'
                    ),
                    timeout=RETRY_TIMEOUT,
                )
            except asyncio.TimeoutError:
                return self._finish('EXPIRED', reason='no fix within 3 days of the rejection')
            if self.stop_note is not None:
                return self._finish('STOPPED', reason=self.stop_note, after='after the rejection')
            said = f'with this feedback: "{rejection["feedback"]}".'
            if self.retry_request is None:
                f = self.fix
                who = f'{f["done_by"]} ({f["team_label"]})'
                await self._post_fix(
                    'fix_done', f':white_check_mark: *Done* by {who}. The agent is checking `{version}` again.'
                )
                await self._notify(
                    'thread',
                    {'text': f':white_check_mark: Fix done by {who}: {f["task"]}. Checking `{version}` again.'},
                )
                changed = f'{who} marked this fix done: "{f["task"]}".'
            else:
                retry, self.retry_request = self.retry_request, None
                self.signals.append(
                    {
                        'kind': 'retry',
                        'at': workflow.now().isoformat(),
                        'note': retry['note'],
                        'version': retry['version'],
                    }
                )
                changed = f'The release owner now asks for {retry["version"] or version} and says: "{retry["note"] or "no note"}".'
                version = retry['version'] or version
            feedback = (
                f' The previous round was rejected by {rejection["approver"]} {said} {changed} Start the summary by '
                'saying what changed since the rejection; do not claim anything not stated here.'
            )

        approvers = ', '.join(d['approver'] for d in self._approvals())
        self._end('approval', 'done', f'Approved by {approvers}', output=self._approvals())
        self.history.append({'round': self.round, 'version': version, 'outcome': 'approved', **self._approvals()[0]})
        self.status = 'DEPLOYING'
        await self._notify(
            'decided',
            {
                'approval': self.approval,
                'text': f':white_check_mark: *Approved* by {approvers}. Temporal is rolling out `{version}` now.',
            },
        )

        # 6: the canary, through the deploy API, retried with one idempotency key.
        if await self._gate():
            return await self._stopped('before the canary')
        self._begin('canary')
        canary = await self._deploy(version, CANARY, approvers)
        self._end(
            'canary', 'done', f'{CANARY}% of traffic on {version} ({canary["deploy_id"]})', canary['attempt'], canary
        )
        retried = (
            ' The first call failed; Temporal retried it with the same idempotency key.'
            if canary['attempt'] > 1
            else ''
        )
        await self._notify(
            'thread', {'text': f':hatching_chick: Canary: {CANARY}% of traffic on `{version}`.{retried}'}
        )

        # 7: a durable timer, then the canary against the SLO.
        s = self._begin('watch')
        s['summary'] = f'Watching {settings.WATCH_SECS} s (durable timer)'
        self.status = 'VERIFYING'
        try:
            # A durable timer that a stop from chat cuts short.
            await workflow.wait_condition(
                lambda: self.stop_note is not None, timeout=timedelta(seconds=settings.WATCH_SECS)
            )
        except asyncio.TimeoutError:
            pass
        if self.stop_note is not None:
            self._end('watch', 'failed', 'Stopped from chat during the watch')
            return await self._stop_canary(version)
        health = await workflow.execute_activity(
            check_health,
            self.request['service'],
            start_to_close_timeout=timedelta(seconds=15),
            retry_policy=DEPLOY_RETRY,
        )
        if not health['healthy']:
            self._end(
                'watch',
                'failed',
                f'Canary unhealthy: p95 {health["p95_ms"]} ms · errors {health["error_rate_pct"]}%',
                output=health,
            )
            await self._deploy(version, 0, 'automatic rollback')
            await self._notify('thread', {'text': ':rewind: Canary unhealthy, rolled back automatically.'})
            return self._finish('ROLLED_BACK', health=health)
        self._end(
            'watch',
            'done',
            f'Canary healthy: p95 {health["p95_ms"]} ms · errors {health["error_rate_pct"]}%',
            output=health,
        )
        if await self._gate():
            return await self._stop_canary(version)

        # 8: everyone, then a last check.
        self.status = 'DEPLOYING'
        self.rollout_started = True  # from here on a stop is too late
        self._begin('rollout')
        full = await self._deploy(version, 100, approvers)
        self._end('rollout', 'done', f'{full["from_version"]} → {version} ({full["deploy_id"]})', full['attempt'], full)
        self.status = 'VERIFYING'
        self._begin('verify')
        live = await workflow.execute_activity(
            check_health,
            self.request['service'],
            start_to_close_timeout=timedelta(seconds=15),
            retry_policy=DEPLOY_RETRY,
        )
        self._end(
            'verify',
            'done' if live['healthy'] else 'failed',
            f'p95 {live["p95_ms"]} ms · errors {live["error_rate_pct"]}%',
            output=live,
        )
        await self._notify(
            'thread',
            {
                'text': (
                    f':large_green_circle: `{version}` is live: p95 {live["p95_ms"]} ms, errors {live["error_rate_pct"]}%.'
                    if live['healthy']
                    else ':red_circle: Live but unhealthy; needs a human.'
                )
            },
        )
        return self._finish(
            'LIVE' if live['healthy'] else 'NEEDS_HUMAN', approved_by=approvers, health=live, deploy=full
        )

    # ------------------------------------------------------------ chat controls (Signals from the agent's Temporal tool)

    @workflow.signal
    def pause(self, note: Any = None) -> None:
        if self.result is None and not self.paused:
            self.paused = True
            self.signals.append({'kind': 'pause', 'at': workflow.now().isoformat(), 'note': _text(note)})

    @workflow.signal
    def resume(self, note: Any = None) -> None:
        if self.paused:
            self.paused = False
            self.signals.append({'kind': 'resume', 'at': workflow.now().isoformat(), 'note': _text(note)})

    @workflow.signal
    def stop(self, note: Any = None) -> None:
        if self.result is None and self.stop_note is None and not self.rollout_started:
            self.stop_note = _text(note) or 'stopped by the release owner'
            self.signals.append({'kind': 'stop', 'at': workflow.now().isoformat(), 'note': self.stop_note})

    @workflow.signal
    def retry(self, request: Any = None) -> None:
        if self.status != 'CHANGES_REQUESTED' or self.retry_request is not None:
            return
        req = request if isinstance(request, dict) else {'version': request}
        self.retry_request = {'version': normalize_version(req.get('version')), 'note': _text(req)}

    # ------------------------------------------------------------ state and decisions

    @workflow.query
    def progress(self) -> dict:
        return {
            'status': self.status,
            'paused': self.paused,
            'request': self.request,
            'round': self.round,
            'version': self.version,
            'steps': self.steps,
            'past': self.past,
            'fix': self.fix,
            'approval': self.approval,
            'required': self.required,
            'decisions': self.decisions,
            'history': self.history,
            'notice': self.notice,
            'signals': self.signals,
            'stop_note': self.stop_note,
            'can_stop': self.result is None and not self.rollout_started,
            'result': self.result,
        }

    @workflow.update
    async def assign(self, req: dict) -> str:
        team, name = str(req['team']), str(req['name']).strip()
        self.fix.update(
            team=team,
            team_label=TEAMS[team],
            assignee=name,
            assigned_by=str(req.get('by') or self.request['requested_by']),
            assigned_at=workflow.now().isoformat(),
            status='assigned',
        )
        self.fix['slack'] = await self._post_fix('fix')
        await self._notify(
            'thread', {'text': f':bust_in_silhouette: Assigned to {name} ({TEAMS[team]}): {self.fix["task"]}'}
        )
        return f'assigned to {name}, {TEAMS[team]}'

    @assign.validator
    def check_assign(self, req: dict) -> None:
        if self.status != 'CHANGES_REQUESTED' or not self.fix or self.fix['status'] != 'unassigned':
            raise ValueError('there is no fix waiting to be assigned')
        if req.get('team') not in TEAMS:
            raise ValueError('team must be engineering, devops or gtm')
        if not str(req.get('name') or '').strip():
            raise ValueError('name the person who will do the fix')

    @workflow.update
    async def start_fix(self, req: dict) -> str:
        """The assignee says they are on it (In progress in Slack or on the page)."""
        self.fix.update(
            status='in_progress',
            started_by=str(req.get('by') or self.fix['assignee']).strip(),
            started_via=str(req.get('via') or 'the app'),
            started_at=workflow.now().isoformat(),
        )
        await self._post_fix('fix_update')
        return f'fix in progress, {self.fix["started_by"]}'

    @start_fix.validator
    def check_start_fix(self, req: dict) -> None:
        if self.status != 'CHANGES_REQUESTED' or not self.fix or self.fix['status'] != 'assigned':
            raise ValueError('the fix is not waiting to be started')

    @workflow.update
    def finish_fix(self, req: dict) -> str:
        self.fix.update(
            status='done',
            done_by=str(req.get('by') or self.fix['assignee']).strip(),
            done_via=str(req.get('via') or 'the app'),
            done_at=workflow.now().isoformat(),
        )
        return f'fix done by {self.fix["done_by"]}'

    @finish_fix.validator
    def check_finish_fix(self, req: dict) -> None:
        if self.status != 'CHANGES_REQUESTED' or not self.fix or self.fix['status'] not in ('assigned', 'in_progress'):
            raise ValueError('there is no open fix to mark done')

    @workflow.update
    def review(self, decision: dict) -> str:
        self.decisions.append(
            {
                'decision': decision['decision'],
                'approver': str(decision['approver']).strip(),
                'via': decision.get('via') or 'app',
                'feedback': str(decision.get('feedback') or '').strip(),
                'at': workflow.now().isoformat(),
            }
        )
        return f'{decision["decision"]} recorded for {decision["approver"]}'

    @review.validator
    def check_review(self, decision: dict) -> None:
        # A rejected Update never reaches history: a stale click or a typo cannot change the outcome.
        if self.status != 'WAITING_APPROVAL' or self.stop_note is not None:
            raise ValueError('this deploy is not waiting for approval')
        if decision.get('decision') not in ('approve', 'reject'):
            raise ValueError('decision must be approve or reject')
        who = str(decision.get('approver') or '').strip()
        if not who:
            raise ValueError('approver is required')
        if any(d['approver'] == who for d in self.decisions):
            raise ValueError(f'{who} has already answered')
        if decision['decision'] == 'reject' and not str(decision.get('feedback') or '').strip():
            raise ValueError('a rejection needs feedback for the release owner')
