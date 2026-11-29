<h1 align="center">🚦 Prod Release Commander</h1>
<h3 align="center">An AI release agent that checks every deploy, waits for a person in Slack, and ships on a workflow that survives crashes.</h3>

<p align="center">
  <img src="https://img.shields.io/badge/RocketRide-Agent%20Pipeline-F93822?style=for-the-badge" alt="RocketRide"/>
  <img src="https://img.shields.io/badge/Temporal-Durable%20Execution-141414?style=for-the-badge&logo=temporal&logoColor=white" alt="Temporal"/>
  <img src="https://img.shields.io/badge/Claude-Sonnet%204.6-D97757?style=for-the-badge&logo=anthropic&logoColor=white" alt="Claude"/>
  <img src="https://img.shields.io/badge/Slack-Socket%20Mode-4A154B?style=for-the-badge&logo=slack&logoColor=white" alt="Slack"/>
  <img src="https://img.shields.io/badge/A%20person-approves%20every%20deploy-2EA043?style=for-the-badge" alt="A person approves every deploy"/>
</p>

> *Tell it "deploy v3". It reads the release, briefs the approver in Slack, and rolls out only after a yes. Kill the worker halfway and it carries on from the step it was on.*

<p align="center"><img src="assets/architecture.svg" width="900" alt="Architecture: you chat with a RocketRide agent, which starts a Temporal DeployWorkflow. Four agent checks run as Activities, a person approves in Slack, then a canary, a durable timer, 100% and an SLO check."/></p>

---

## 🎯 The Problem

An agent can already read the pull requests, check CI and write the release notes. Letting it *deploy* is a different problem. A deploy runs for minutes or hours, waits on a person, calls flaky APIs and touches production. If the process that holds all of that dies, you lose your place, or you deploy twice.

So the work is split. **RocketRide runs the agent** that does the thinking. **Temporal runs the deploy**, so the state survives a crash, a retry or a three-hour wait for approval.

---

## 🎬 What It Does

- **Starts from chat.** "Hey, let's deploy v3" (or `12`, `v.122`). The agent starts a durable `DeployWorkflow` and replies with its Temporal link.
- **Checks the release** in four agent steps: what changed (6 pull requests), tests and security, production health, risk. The approver gets a 35-word brief.
- **Asks a person in Slack.** Approve or Reject. A rejection needs feedback.
- **Routes the rejection.** The agent matches the feedback to a pull request and suggests a team (Engineering, DevOps, GTM). The release owner picks the person. They get the task from a second Slack app with **In progress** and **Mark done**. Mark done starts round 2 in the same workflow, with the feedback.
- **Rolls out:** 10% canary, a 15-second durable timer, 100%, then an SLO check. An unhealthy canary rolls back on its own.
- **Steers from chat:** pause, resume, stop, status, "where's the Temporal workflow?"

---

## 🧩 Who Does What

| | **RocketRide** | **Temporal** |
| :-- | :-- | :-- |
| Job | Reads the evidence, writes the brief, maps feedback to a pull request | Holds the deploy: steps, approvals, rounds, timers |
| Lives in | `release-commander.pipe`: chat → agent → answers, with Claude Sonnet 4.6, memory, read-only release files, Python and the Temporal tool | `workflow.py`: `DeployWorkflow`, Activities, Updates, Signals and a Query |
| Calls the other | Temporal tool: `start_workflow`, `signal_workflow` | `agent_step` Activity → the pipeline, through the RocketRide Python SDK |
| A crash costs | One model call; the Activity retries it | Nothing; a new worker replays history and continues |

---

## 🗺️ The Deploy, Step by Step

| Step | Who | What | Temporal primitive |
| :-- | :-- | :-- | :-- |
| 01–04 | RocketRide agent | What changed · Tests + security · Production health · Risk | Activity, 10 s heartbeat, up to 5 attempts |
| 05 | Approver | Approve or Reject, in Slack or on the page | Update `review` + validator |
| ↺ | Agent → owner → assignee | Feedback → pull request + team → person → In progress → Mark done | Updates `assign`, `start_fix`, `finish_fix` |
| 06 | Code | Canary at 10% through the deploy API | Activity, retried with one idempotency key |
| 07 | Code | Watch the canary for 15 s | Durable timer; `stop` cuts it short and rolls back |
| 08 | Code | 100% of traffic | Activity |
| **09** | **Code** | **SLO check → LIVE** | **Activity** |

---

## 🔒 What Stops It Going Wrong

| Guardrail | Catches |
| :-- | :-- |
| **Update validator** | A decision when nothing is waiting, a second answer from the same person, a rejection without feedback |
| **Idempotency key** | `{workflow}:{version}:{percent}`. The mock deploy API fails the first call with a 503; Temporal retries; it deploys once |
| **Read-only evidence** | The agent's file tool can read and list `release-commander/` and nothing else |
| **No claim without proof** | The agent never says a deploy, approval or signal happened unless a tool result shows it |
| **Automatic rollback** | A canary over p95 500 ms or 1% errors goes back to 0% |
| **Stop has a window** | `stop` works until the 100% rollout starts; during the canary it rolls the canary back |

---

## 🚀 Run It

Needs a RocketRide engine (`ws://127.0.0.1:5565` by default), a Temporal dev server, Python 3.12 and an Anthropic key.

```bash
temporal server start-dev                    # Temporal on :7233, UI on :8233
python3.12 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env                         # ROCKETRIDE_ANTHROPIC_KEY
.venv/bin/python app.py                      # page, API, mock production: http://127.0.0.1:8090
.venv/bin/python worker.py                   # or click "Start new worker" on the page
```

Open the page, open the chat, type `deploy v3`.

> **Note:** the agent starts and steers the workflow through RocketRide's Temporal tool node (`tool_temporal`). It is not in a RocketRide release yet, so the engine you connect to needs that node.

**Approve in Slack (optional).** Create an app from `slack-app-manifest.yaml`, install it, and put `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN` and `SLACK_CHANNEL` (approvers' user IDs, or a `#channel`) in `.env`. For fix tasks from their own app, do the same with `slack-fix-app-manifest.yaml` and `SLACK_FIX_BOT_TOKEN` / `SLACK_FIX_APP_TOKEN`. Both use Socket Mode, so no public URL is needed. Without Slack, everything happens on the page.

On a local engine with Claude Sonnet 4.6: chat to a running workflow in about 9 s, the four checks in about 40 s.

---

## 📐 Two Design Notes

**The agent never holds the deploy.** Each check is an Activity that calls the RocketRide pipeline and returns JSON, and Temporal writes it into history. Kill the worker during check 3 and start a new one: checks 1 and 2 come back from history, and only check 3 runs again.

**A rejection is a round, not an ending.** Rejecting keeps the workflow open, with the same ID and the same history. In testing, "Rerun the migration on staging first" was matched to `#4208 Add orders.gift_message column` and the DevOps team. Mark done starts round 2, and the agent's new brief says what changed since the rejection.

---

## 📄 Files

| File | What it is |
| :-- | :-- |
| `release-commander.pipe` | The RocketRide pipeline: chat → agent (Claude Sonnet 4.6, memory, release files, Python, Temporal) → answers |
| `workflow.py` | `DeployWorkflow`: the checks, approval, fix routing, rounds, canary, timer, rollout, verify |
| `activities.py` | `agent_step` (asks the agent, heartbeats), `deploy` (idempotency key), `check_health`, `notify` (Slack) |
| `worker.py` | The Temporal worker on task queue `release-commander` |
| `app.py` | FastAPI: the page, chat to the agent, Updates from the page and Slack, mock production |
| `static/index.html` | Four screens (Production, Checks, Approval, Rollout) and the chat, all drawn from workflow state |
| `data/` | Made-up release evidence for a demo store: pull requests, CI, staging, production health, deploy policy, teams |
| `slack-*-manifest.yaml` | The two Slack apps |

The store, its metrics and its deploy API are a mock. Nothing real gets deployed.

---

<p align="center"><sub>Built by <a href="https://github.com/MansiMore99">Mansi More</a> with <a href="https://github.com/rocketride-org/rocketride-server">RocketRide</a> and <a href="https://temporal.io">Temporal</a>.</sub></p>
