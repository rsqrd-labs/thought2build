# Railway production

[railway.ts](railway.ts) manages the three application services in the
`thought2build` project. The named `application` partial keeps Postgres, Redis
and their volumes outside its scope. Railway manages all variable values.
Keep the partial name and project pin stable. A whole-project apply can
delete omitted resources.

The compact backend runs the API and both ARQ consumers in one replica.
Only `backend` follows `main`, with Wait for CI. The two worker services
retain commands for rollback and normally have no active deployment.
Removing a branch trigger prevents pushes from deploying a service. It
doesn't stop an existing deployment or prevent a config change from starting one.

## Changes

Use Node 22.18+ and Railway CLI with IaC partial support (tested with 5.90.4).
Run from the repository root. The tests need no credentials.

```sh
npm ci --prefix .railway --ignore-scripts
npm test --prefix .railway
railway link --project 44e9925b-ac61-4590-be8c-e4a5e4d49cc4 --environment production
railway config plan --environment production --verbose
```

Review the diff for unintended changes, especially deletes, source triggers,
domains and storage. After CI passes, apply the reviewed configuration
from the same revision. GitHub auto-deploys code but does not apply IaC.

```sh
railway config apply --environment production
railway config plan --environment production --detailed-exit-code
railway service list
curl -fsS https://api.thought2build.com/health
```

Expect exit code 0 on the second plan. Check both `worker.started` events,
a refreshing `worker:heartbeat:generation` key and successful processing
on both queues. Check the two standalone workers remain offline after
any changes to their configuration. Leave all Config File paths empty.

## Rollback

For a configuration regression, restore the last working TypeScript
definition and review the plan before applying. For a code regression,
redeploy a known-good revision with the same startup contract. Avoid
restoring legacy JSON files. To split the workers again, first verify
their variables, deploy both on the same revision and check both queues.
Then change the backend to `sh entrypoint.sh`, remove its pre-deploy
command (the default entrypoint prepares the database itself), and
enable the worker branch triggers with Wait for CI. Drain active jobs
before switching. See the [operations guide](../docs/GO_LIVE_RUNBOOK.md#compact-deployment-on-railway).
