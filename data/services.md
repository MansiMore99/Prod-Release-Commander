# Brightcart release evidence (demo data)

Brightcart is a demo online store. `checkout-api` takes payments and creates orders.

| File | What it holds |
|---|---|
| `release-commander/production.json` | What production runs now and how healthy it is |
| `release-commander/deploy-policy.md` | The rules every production deploy follows |
| `release-commander/release/changes.json` | Pull requests merged since the production version |
| `release-commander/release/ci.json` | Build, test and security scan results for the release candidate |
| `release-commander/release/staging.json` | How the release candidate behaved on staging |
| `release-commander/teams.md` | Which team fixes what, when an approver rejects a deploy |
