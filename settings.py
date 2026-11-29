"""Release Commander demo settings shared by the app, the worker and the activities."""

import os
from pathlib import Path

HERE = Path(__file__).resolve().parent
PIPE = HERE / 'release-commander.pipe'
DATA = HERE / 'data'
LOGS = Path(os.environ.get('RELEASE_COMMANDER_LOGS', HERE / 'logs'))
WORKER_PIDFILE = LOGS / 'release-commander-worker.pid'
WORKER_LOG = LOGS / 'release-commander-worker.log'

# The agent's name on the page and in Slack text. (The Slack bot's own name is set in the Slack app's settings.)
APP_NAME = os.environ.get('RELEASE_AGENT_NAME', 'Release Commander')

ENGINE = os.environ.get('RELEASE_COMMANDER_ENGINE', 'ws://127.0.0.1:5565')
TEMPORAL = os.environ.get('RELEASE_COMMANDER_TEMPORAL', 'localhost:7233')
TEMPORAL_UI = os.environ.get('RELEASE_COMMANDER_TEMPORAL_UI', 'http://localhost:8233')
TASK_QUEUE = 'release-commander'
APP_PORT = int(os.environ.get('RELEASE_COMMANDER_PORT', '8090'))
APP_URL = f'http://127.0.0.1:{APP_PORT}'

# Where the agent finds the release evidence in the RocketRide file store.
STORE_DIR = 'release-commander'

# The demo service and its rollout: a canary first, a durable timer to watch it, then everyone.
SERVICE = 'checkout-api'
PRODUCTION_VERSION = 'v2.9.1'
CANARY_PERCENT = 10
WATCH_SECS = int(os.environ.get('RELEASE_COMMANDER_WATCH_SECS', '15'))
SLO_P95_MS = 500
SLO_ERROR_PCT = 1.0


def temporal_link(workflow_id: str) -> str:
    return f'{TEMPORAL_UI}/namespaces/default/workflows/{workflow_id}'


def env(name: str, default: str = '') -> str:
    """A setting from the environment, else from .env next to this file."""
    if value := os.environ.get(name):
        return value
    dotenv = HERE / '.env'
    for line in dotenv.read_text().splitlines() if dotenv.exists() else []:
        key, _, value = line.partition('=')
        if key.strip() == name:
            return value.strip().strip('"\'')
    return default


def anthropic_key() -> str:
    return env('ROCKETRIDE_ANTHROPIC_KEY')


def rocketride_env() -> dict:
    """The only variable the pipeline needs; an explicit env stops the client sending every ROCKETRIDE_* it finds."""
    return {'ROCKETRIDE_ANTHROPIC_KEY': anthropic_key()}


# Slack (optional). With both tokens set, the workflow sends the approval request to SLACK_CHANNEL with Approve /
# Reject buttons and the app listens for the clicks over Socket Mode. Without them, approval happens in the app.
# SLACK_CHANNEL is a #channel, or one or more Slack user IDs (comma separated): each user is an approver and gets a
# direct message from the bot. REQUIRED_APPROVALS defaults to the number of approvers (1 for a channel).
SLACK_BOT_TOKEN = env('SLACK_BOT_TOKEN')
SLACK_APP_TOKEN = env('SLACK_APP_TOKEN')
SLACK_CHANNEL = env('SLACK_CHANNEL', '#releases')
REQUIRED_APPROVALS = int(env('REQUIRED_APPROVALS', '0') or 0)
# Where a fix goes after a rejection: a #channel (for example #release-fixes), or a user ID for a direct message.
# Unset, it goes to the first approver as a direct message.
SLACK_FIX_CHANNEL = env('SLACK_FIX_CHANNEL')
# Optional second Slack app (slack-fix-app-manifest.yaml): fix tasks then come from it, in their own conversation.
SLACK_FIX_BOT_TOKEN = env('SLACK_FIX_BOT_TOKEN')
SLACK_FIX_APP_TOKEN = env('SLACK_FIX_APP_TOKEN')  # its Socket Mode token: makes its buttons work
FIX_APP_NAME = env('RELEASE_FIX_APP_NAME') or 'Release Fixes'


def slack_enabled() -> bool:
    return SLACK_BOT_TOKEN.startswith('xoxb-') and SLACK_APP_TOKEN.startswith('xapp-')


def slack_targets() -> list[str]:
    return [t.strip() for t in SLACK_CHANNEL.split(',') if t.strip()]


def is_user(target: str) -> bool:
    return target[:1] in ('U', 'W')


def required_approvals() -> int:
    users = sum(is_user(t) for t in slack_targets()) if slack_enabled() else 0
    return REQUIRED_APPROVALS or users or 1


def fix_target() -> str:
    users = [t for t in slack_targets() if is_user(t)]
    return SLACK_FIX_CHANNEL or (users[0] if users else SLACK_CHANNEL)


def fix_bot() -> bool:
    """True when fix tasks are sent by the second app; it has no buttons, so they are marked done on the dashboard."""
    return SLACK_FIX_BOT_TOKEN.startswith('xoxb-')


def fix_listens() -> bool:
    """True when the second app receives clicks, so its fix task can carry buttons."""
    return fix_bot() and SLACK_FIX_APP_TOKEN.startswith('xapp-')


def fix_buttons() -> bool:
    """The fix task has In progress / Mark done buttons unless it comes from a second app that cannot hear clicks."""
    return not fix_bot() or fix_listens()


def fix_sender() -> str:
    """The Slack app that sends fix tasks."""
    return FIX_APP_NAME if fix_bot() else APP_NAME
