# Deploying RelayX to AWS

Infrastructure is defined in [sst.config.ts](sst.config.ts) and deployed with [SST](https://sst.dev).

| Resource | What it is |
|---|---|
| `Api` | API Gateway HTTP API → Lambda (`src/functions/api`) |
| `Fanout` | Lambda triggered by the Kafka `events` topic |
| `Delivery` | Lambda triggered by the Kafka `deliveries` topic |
| `EventsTrigger`, `DeliveriesTrigger` | Lambda Kafka triggers (event source mappings) |
| `RetryScheduler`, `OutboxSweeper` | Lambdas run every minute by EventBridge Scheduler |
| `KafkaTriggerAuth` | Secrets Manager secret the Kafka triggers log in with |

Postgres and Kafka are hosted outside AWS (Neon and Confluent Cloud or Redpanda Cloud).

**Stages:** `production` uses topics `events`, `deliveries`, `deliveries.dlq`. Any other stage (e.g. `dev`) uses `<stage>.events` and so on, so stages can share one Kafka cluster. Production is protected: `sst remove` won't delete it.

## 1. Accounts

1. **AWS account.** Default region is `ap-south-1` (Mumbai); set `AWS_REGION` to change it.
2. **Neon** (Postgres). Create a project and copy the **pooled** connection string (its host contains `-pooler`). Lambda opens many short-lived connections; the pooler absorbs them.
3. **Kafka**, one of:
   - **Confluent Cloud**: create a Basic cluster and an API key. Uses SASL `PLAIN` (the default).
   - **Redpanda Serverless**: create a cluster and a user. Uses `SCRAM-SHA-256`: run every command below with `KAFKA_SASL_MECHANISM=SCRAM-SHA-256`.

   Check current pricing before creating a cluster, and delete it when you're not demoing.

## 2. AWS access from your machine

```bash
brew install awscli
aws configure sso          # recommended; or `aws configure` with an IAM user's access keys
aws sts get-caller-identity   # should print your account
```

## 3. First deploy (stage `dev`)

```bash
STAGE=dev

# Secrets (stored encrypted in your AWS account, per stage)
npx sst secret set DatabaseUrl   'postgres://USER:PASS@ep-xxx-pooler.REGION.aws.neon.tech/neondb?sslmode=require' --stage $STAGE
npx sst secret set EncryptionKey "$(npm run -s gen:key)" --stage $STAGE
npx sst secret set KafkaBrokers  'pkc-xxxxx.REGION.aws.confluent.cloud:9092' --stage $STAGE
npx sst secret set KafkaUsername '<api key>' --stage $STAGE
npx sst secret set KafkaPassword '<api secret>' --stage $STAGE

# Database tables
DATABASE_URL='<same Neon URL>' npm run migrate

# Kafka topics (the triggers need them to exist)
KAFKA_BROKERS='pkc-xxxxx.REGION.aws.confluent.cloud:9092' KAFKA_TLS=true \
KAFKA_SASL_USERNAME='<api key>' KAFKA_SASL_PASSWORD='<api secret>' \
KAFKA_REPLICAS=3 KAFKA_TOPIC_PREFIX=$STAGE. npm run kafka:topics

# Optional: check the Lambda bundles locally first (needs `npm run db:up`)
npm run bundle && npm run smoke:lambda

npx sst deploy --stage $STAGE
```

The deploy prints the API URL: `api: https://xxxx.execute-api.REGION.amazonaws.com`.

> Never change `EncryptionKey` once endpoints exist: their signing secrets are encrypted with it.

## 4. Check it works

```bash
API=https://xxxx.execute-api.REGION.amazonaws.com
DATABASE_URL='<Neon URL>' npm run seed -- "Demo"      # prints an API key
KEY=rx_...

# A public URL that shows incoming requests, e.g. a unique URL from https://webhook.site
curl -s $API/v1/endpoints -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -d '{"url":"https://webhook.site/<your-id>","event_types":["payment.succeeded"]}'

curl -s $API/v1/events -H "Authorization: Bearer $KEY" -H "Content-Type: application/json" \
  -H "Idempotency-Key: first-deploy-1" \
  -d '{"type":"payment.succeeded","payload":{"order_id":"ORD1","amount":5000}}'

curl -s $API/v1/events/<event_id>/deliveries -H "Authorization: Bearer $KEY"
```

webhook.site should show the request with `webhook-id`, `webhook-timestamp` and `webhook-signature` headers, and the delivery should be `success`.

Logs: `aws logs tail /aws/lambda/<function-name> --follow` (function names are in the AWS Lambda console), or the CloudWatch console.

## 5. CI/CD with GitHub Actions

[.github/workflows/ci.yml](.github/workflows/ci.yml) runs on every push and pull request: typecheck, tests against Postgres + Redpanda, Lambda bundle smoke test. On pushes to `main` it also deploys to `production`, **once you connect AWS**. Until then the deploy job is skipped.

GitHub logs in to AWS with OIDC (short-lived credentials, no AWS keys stored in GitHub):

1. **IAM → Identity providers → Add provider**: OpenID Connect, URL `https://token.actions.githubusercontent.com`, audience `sts.amazonaws.com`.
2. **IAM → Roles → Create role** with this trust policy (fill in your account ID and `OWNER/REPO`), and attach `AdministratorAccess` (SST creates many kinds of resources; narrow it later):

   ```json
   {
     "Version": "2012-10-17",
     "Statement": [{
       "Effect": "Allow",
       "Principal": { "Federated": "arn:aws:iam::ACCOUNT_ID:oidc-provider/token.actions.githubusercontent.com" },
       "Action": "sts:AssumeRoleWithWebIdentity",
       "Condition": {
         "StringEquals": { "token.actions.githubusercontent.com:aud": "sts.amazonaws.com" },
         "StringLike": { "token.actions.githubusercontent.com:sub": "repo:OWNER/REPO:environment:production" }
       }
     }]
   }
   ```

3. **GitHub → Settings → Environments → `production`**:
   - Variables: `AWS_DEPLOY_ROLE_ARN` (the role's ARN), `AWS_REGION`, and `KAFKA_SASL_MECHANISM` if not `PLAIN`. (Repository-level variables work too.)
   - Secrets: `DATABASE_URL`, `KAFKA_BROKERS`, `KAFKA_USERNAME`, `KAFKA_PASSWORD` (used for migrations and topic creation before the deploy).
4. Set the SST secrets for production: the five `npx sst secret set ... --stage production` commands from step 3.

## 6. Tear down

```bash
npx sst remove --stage dev
```

Production is protected and keeps its resources on removal; delete it by hand if you really mean to. Delete the Kafka cluster too, to stop its charges.

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| Kafka trigger state shows `PROBLEM` (Lambda console → trigger) | Wrong broker address or credentials, or the topic doesn't exist |
| API returns 500, logs mention `ENCRYPTION_KEY` | `EncryptionKey` secret not set for that stage |
| `too many connections` in logs | Using Neon's direct URL instead of the pooled one |
| Deliveries stay `pending` | Delivery trigger not running; the retry scheduler re-queues them every minute once it is |
