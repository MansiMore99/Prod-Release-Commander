"""Slack for Release Commander.

The workflow posts through the `notify` activity: the approval request with Approve / Reject buttons, its outcome,
and thread updates as the rollout moves on. The app runs the Socket Mode listener: Approve becomes the workflow's
`review` Update; Reject first opens a form for feedback, and its submission becomes the Update. The decision reaches
Temporal the same way whether it comes from Slack or the page.
"""

from datetime import datetime

from slack_sdk.web.async_client import AsyncWebClient

import settings


def web() -> AsyncWebClient:
    return AsyncWebClient(token=settings.SLACK_BOT_TOKEN)


def fix_web() -> AsyncWebClient:
    """The client that sends fix tasks: the second app when it is set up, else Release Commander itself."""
    return AsyncWebClient(token=settings.SLACK_FIX_BOT_TOKEN) if settings.fix_bot() else web()


def approval_text(a: dict) -> str:
    return f'Approval needed: deploy {a["service"]} {a["to_version"]} to production'


def approval_blocks(wid: str, a: dict, outcome: str | None = None) -> list[dict]:
    """The approval request. With an outcome, the buttons are replaced by the decision."""
    round_note = f' · round {a["round"]}' if a.get('round', 1) > 1 else ''
    blocks: list[dict] = [
        {'type': 'header', 'text': {'type': 'plain_text', 'text': f'Deploy request · {a["service"]}'}},
        {
            'type': 'section',
            'text': {
                'type': 'mrkdwn',
                'text': f'*Deploy `{a["service"]}` `{a["to_version"]}` to production?*\n'
                f'`{a["from_version"]}` → `{a["to_version"]}` · requested by {a.get("requested_by") or "the release owner"}'
                f'{round_note}',
            },
        },
        {
            'type': 'section',
            'text': {
                'type': 'mrkdwn',
                'text': f'*Agent review* · risk *{a.get("risk") or "?"}* · recommends *{a.get("recommendation") or "?"}*\n'
                f'{a.get("summary") or ""}',
            },
        },
        {
            'type': 'context',
            'elements': [
                {'type': 'mrkdwn', 'text': f'Tests: {a.get("tests") or "?"}  ·  Security: {a.get("security") or "?"}'}
            ],
        },
    ]
    prev = a.get('previous')
    if prev and prev.get('outcome') == 'rejected':
        blocks.append(
            {
                'type': 'context',
                'elements': [
                    {
                        'type': 'mrkdwn',
                        'text': f'Round {prev["round"]} ({prev["version"]}) was rejected by {prev["approver"]}: '
                        f'"{prev.get("feedback", "")}"',
                    }
                ],
            }
        )
    if outcome:
        blocks.append({'type': 'section', 'text': {'type': 'mrkdwn', 'text': outcome}})
    else:
        blocks.append(
            {
                'type': 'actions',
                'block_id': 'review',
                'elements': [
                    {
                        'type': 'button',
                        'action_id': 'approve',
                        'style': 'primary',
                        'value': wid,
                        'text': {'type': 'plain_text', 'text': 'Approve deploy'},
                        'confirm': {
                            'title': {'type': 'plain_text', 'text': 'Deploy to production?'},
                            'text': {
                                'type': 'mrkdwn',
                                'text': f'`{a["service"]}` goes from `{a["from_version"]}` to `{a["to_version"]}`, '
                                f'{settings.CANARY_PERCENT}% of traffic first.',
                            },
                            'confirm': {'type': 'plain_text', 'text': 'Approve'},
                            'deny': {'type': 'plain_text', 'text': 'Cancel'},
                        },
                    },
                    {
                        'type': 'button',
                        'action_id': 'reject',
                        'style': 'danger',
                        'value': f'{wid}|{a["to_version"]}',
                        'text': {'type': 'plain_text', 'text': 'Reject'},
                    },
                ],
            }
        )
    blocks.append(
        {
            'type': 'context',
            'elements': [
                {
                    'type': 'mrkdwn',
                    'text': f'Deploy `{wid}` · checked by the RocketRide agent · '
                    'the Temporal workflow is waiting for this answer',
                }
            ],
        }
    )
    return blocks


def reject_form(wid: str, version: str) -> dict:
    """The form Reject opens: the approver says what has to change. Its submission is the rejection."""
    return {
        'type': 'modal',
        'callback_id': 'reject_feedback',
        'private_metadata': wid,
        'title': {'type': 'plain_text', 'text': 'Reject deploy'},
        'submit': {'type': 'plain_text', 'text': 'Reject'},
        'close': {'type': 'plain_text', 'text': 'Cancel'},
        'blocks': [
            {
                'type': 'section',
                'text': {
                    'type': 'mrkdwn',
                    'text': f'Tell the release owner what has to change before `{version}` can go to production.',
                },
            },
            {
                'type': 'input',
                'block_id': 'feedback',
                'label': {'type': 'plain_text', 'text': 'Feedback'},
                'element': {
                    'type': 'plain_text_input',
                    'action_id': 'text',
                    'multiline': True,
                    'min_length': 3,
                    'placeholder': {'type': 'plain_text', 'text': 'For example: run the migration on staging first'},
                },
            },
        ],
    }


def fix_text(f: dict) -> str:
    return f'Fix needed before deploy, assigned to {f.get("assignee")}: {f.get("task")}'


def _when(iso: str) -> str:
    """A time Slack shows in each reader's own time zone."""
    return f'<!date^{int(datetime.fromisoformat(iso).timestamp())}^{{time}}|{iso[11:16]} UTC>'


def fix_status(f: dict) -> str:
    if f.get('status') == 'in_progress':
        return f':large_yellow_circle: *In progress* · {f.get("started_by")} since {_when(f["started_at"])}'
    if f.get('status') == 'done':
        return f':white_check_mark: *Done* by {f.get("done_by")} at {_when(f["done_at"])}'
    return ':white_circle: *Not started*'


def fix_blocks(wid: str, f: dict, a: dict, outcome: str | None = None) -> list[dict]:
    """The fix task after a rejection: the pull request, the approver's feedback, its status and the buttons."""
    pr = (
        f'*{f["pr"]}* {f.get("title", "")} · by {f.get("author") or "?"}' if f.get('pr') else '_No single pull request_'
    )
    blocks: list[dict] = [
        {'type': 'header', 'text': {'type': 'plain_text', 'text': f'Fix needed before deploy · {a["service"]}'}},
        {
            'type': 'section',
            'text': {
                'type': 'mrkdwn',
                'text': f'*Assigned to {f.get("assignee")}* · {f.get("team_label")} · by {f.get("assigned_by")}\n'
                f'*Task:* {f.get("task")}',
            },
        },
        {'type': 'section', 'text': {'type': 'mrkdwn', 'text': f'*Pull request:* {pr}'}},
        {
            'type': 'section',
            'text': {'type': 'mrkdwn', 'text': f'*Feedback from {f.get("approver")}:* "{f.get("feedback")}"'},
        },
    ]
    if not outcome:
        blocks.append({'type': 'section', 'text': {'type': 'mrkdwn', 'text': f'*Status:* {fix_status(f)}'}})
    if outcome:
        blocks.append({'type': 'section', 'text': {'type': 'mrkdwn', 'text': outcome}})
    elif not settings.fix_buttons():
        # The second app has no interactivity: the task is marked done on the Release Commander dashboard.
        blocks.append(
            {
                'type': 'section',
                'text': {
                    'type': 'mrkdwn',
                    'text': f'When it is done, click *Mark done* on the <{settings.APP_URL}/#{wid}|Release Commander dashboard>.',
                },
            }
        )
    else:
        buttons = (
            []
            if f.get('status') != 'assigned'
            else [
                {
                    'type': 'button',
                    'action_id': 'fix_start',
                    'value': wid,
                    'text': {'type': 'plain_text', 'text': 'In progress'},
                }
            ]
        )
        buttons.append(
            {
                'type': 'button',
                'action_id': 'fix_done',
                'style': 'primary',
                'value': wid,
                'text': {'type': 'plain_text', 'text': 'Mark done'},
            }
        )
        blocks.append({'type': 'actions', 'block_id': 'fix', 'elements': buttons})
    blocks.append(
        {
            'type': 'context',
            'elements': [
                {
                    'type': 'mrkdwn',
                    'text': f'`{a["to_version"]}` is waiting in Temporal (`{wid}`). When this is done, the agent checks '
                    'the release again and asks for approval again.',
                }
            ],
        }
    )
    return blocks


async def real_name(client: AsyncWebClient, user_id: str, fallback: str) -> str:
    try:
        user = (await client.users_info(user=user_id))['user']
        return user.get('real_name') or user.get('profile', {}).get('real_name') or fallback
    except Exception:
        return fallback
