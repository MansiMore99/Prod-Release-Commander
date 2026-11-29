# Production deploy policy: checkout-api

1. Every production deploy needs approval from the release approvers in Slack before anything changes.
2. Recommend **hold** if any test fails, a critical or high security finding is open, production is unhealthy,
   a change freeze is on, or an incident is open. Otherwise recommend **approve**.
3. Database migrations must be backward compatible (expand first, contract in a later release).
4. Rollout: 10% of traffic (canary), watch it, then 100%.
5. Roll the canary back automatically if p95 goes above 500 ms or the error rate above 1%.
