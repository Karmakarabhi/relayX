/// <reference path="./.sst/platform/config.d.ts" />

/**
 * RelayX on AWS:
 *
 *   API Gateway ──▶ Api (Lambda)              POST /v1/events etc.
 *   Kafka "events"      ──▶ Fanout (Lambda)    via a Lambda Kafka trigger (event source mapping)
 *   Kafka "deliveries"  ──▶ Delivery (Lambda)  via a Lambda Kafka trigger
 *   every minute        ──▶ RetryScheduler, OutboxSweeper (Lambda, EventBridge Scheduler)
 *
 * Postgres (Neon) and Kafka (Confluent Cloud or Redpanda Cloud) are external; their
 * connection details are SST secrets, set per stage with `npx sst secret set`.
 *
 * Stages: "production" uses unprefixed topics; any other stage (e.g. "dev") prefixes its
 * topics with "<stage>." so stages can share one Kafka cluster.
 */

// SASL mechanism of your Kafka provider: Confluent Cloud uses PLAIN, Redpanda Cloud SCRAM-SHA-256.
const KAFKA_SASL_MECHANISM = (process.env.KAFKA_SASL_MECHANISM ?? "PLAIN") as
  | "PLAIN"
  | "SCRAM-SHA-256"
  | "SCRAM-SHA-512";

// How the Lambda Kafka trigger authenticates, for each SASL mechanism.
const TRIGGER_AUTH_TYPE = {
  PLAIN: "BASIC_AUTH",
  "SCRAM-SHA-256": "SASL_SCRAM_256_AUTH",
  "SCRAM-SHA-512": "SASL_SCRAM_512_AUTH",
}[KAFKA_SASL_MECHANISM];

export default $config({
  app(input) {
    const production = input?.stage === "production";
    return {
      name: "relayx",
      home: "aws",
      removal: production ? "retain" : "remove",
      protect: production,
      providers: { aws: { region: process.env.AWS_REGION ?? "ap-south-1" } },
    };
  },

  async run() {
    const production = $app.stage === "production";
    const topicPrefix = production ? "" : `${$app.stage}.`;

    const secret = {
      databaseUrl: new sst.Secret("DatabaseUrl"), // Neon *pooled* connection string
      encryptionKey: new sst.Secret("EncryptionKey"), // npm run gen:key
      kafkaBrokers: new sst.Secret("KafkaBrokers"), // host:9092[,host:9092]
      kafkaUsername: new sst.Secret("KafkaUsername"), // Confluent: API key
      kafkaPassword: new sst.Secret("KafkaPassword"), // Confluent: API secret
    };

    // The Lambda Kafka trigger reads its credentials from Secrets Manager, not from env vars.
    const kafkaAuth = new aws.secretsmanager.Secret("KafkaTriggerAuth", {
      recoveryWindowInDays: production ? 7 : 0,
    });
    new aws.secretsmanager.SecretVersion("KafkaTriggerAuthValue", {
      secretId: kafkaAuth.id,
      secretString: $jsonStringify({
        username: secret.kafkaUsername.value,
        password: secret.kafkaPassword.value,
      }),
    });

    const environment = {
      DATABASE_URL: secret.databaseUrl.value,
      DB_POOL_MAX: "5",
      ENCRYPTION_KEY: secret.encryptionKey.value,
      KAFKA_BROKERS: secret.kafkaBrokers.value,
      KAFKA_TLS: "true",
      KAFKA_SASL_MECHANISM,
      KAFKA_SASL_USERNAME: secret.kafkaUsername.value,
      KAFKA_SASL_PASSWORD: secret.kafkaPassword.value,
      KAFKA_TOPIC_PREFIX: topicPrefix,
      // ALLOW_HTTP_ENDPOINTS and ALLOW_PRIVATE_ENDPOINTS are deliberately never set here:
      // deployed stages always require https and keep SSRF protection on.
    };

    const fn = (handler: string, timeout: `${number} seconds`, extra: Partial<sst.aws.FunctionArgs> = {}) =>
      ({
        handler,
        timeout,
        runtime: "nodejs24.x",
        architecture: "arm64",
        memory: "512 MB",
        environment,
        logging: { format: "json", retention: production ? "1 month" : "1 week" },
        nodejs: {
          sourcemap: true,
          // Shared with scripts/bundle.mjs; see esbuild-plugins.mjs for why. Tested by
          // npm run bundle && npm run smoke:lambda.
          plugins: "./esbuild-plugins.mjs",
        },
        ...extra,
      }) satisfies sst.aws.FunctionArgs;

    // ---- HTTP API ----
    const api = new sst.aws.ApiGatewayV2("Api");
    api.route("$default", fn("src/functions/api/handler.handler", "15 seconds"));

    // ---- Kafka consumers ----
    const readKafkaAuth = [{ actions: ["secretsmanager:GetSecretValue"], resources: [kafkaAuth.arn] }];

    const fanout = new sst.aws.Function(
      "Fanout",
      fn("src/functions/fanout/handler.handler", "30 seconds", { permissions: readKafkaAuth }),
    );
    // Each batch is sent concurrently with a 10 s HTTP timeout per webhook, so 25 s is enough.
    // It stays under the 30 s delivery lease, so a lease never expires mid-request.
    const delivery = new sst.aws.Function(
      "Delivery",
      fn("src/functions/delivery/handler.handler", "25 seconds", { permissions: readKafkaAuth, memory: "1024 MB" }),
    );

    const kafkaTrigger = (name: string, target: sst.aws.Function, topic: string, batchSize: number) =>
      new aws.lambda.EventSourceMapping(name, {
        functionName: target.arn,
        topics: [`${topicPrefix}${topic}`],
        startingPosition: "TRIM_HORIZON",
        batchSize,
        maximumBatchingWindowInSeconds: 1,
        selfManagedEventSource: { endpoints: { KAFKA_BOOTSTRAP_SERVERS: secret.kafkaBrokers.value } },
        selfManagedKafkaEventSourceConfig: { consumerGroupId: `relayx-${$app.stage}-${topic}` },
        sourceAccessConfigurations: [{ type: TRIGGER_AUTH_TYPE, uri: kafkaAuth.arn }],
      });

    kafkaTrigger("EventsTrigger", fanout, "events", 100);
    kafkaTrigger("DeliveriesTrigger", delivery, "deliveries", 50);

    // ---- Scheduled jobs ----
    new sst.aws.CronV2("RetryScheduler", {
      schedule: "rate(1 minute)",
      function: fn("src/functions/retry-scheduler/handler.handler", "60 seconds"),
    });
    new sst.aws.CronV2("OutboxSweeper", {
      schedule: "rate(1 minute)",
      function: fn("src/functions/outbox-sweeper/handler.handler", "60 seconds"),
    });

    return { api: api.url, topicPrefix };
  },
});
