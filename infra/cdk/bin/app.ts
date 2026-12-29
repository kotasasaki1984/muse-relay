import * as cdk from "aws-cdk-lib";
import { MuseRelayStack } from "../lib/muse-relay-stack";

const app = new cdk.App();
const relayEnv = (app.node.tryGetContext("relayEnv") ?? process.env.RELAY_ENV ?? "stg") as "stg" | "prod";
if (relayEnv !== "stg" && relayEnv !== "prod") {
  throw new Error(`Invalid relayEnv: ${relayEnv}`);
}

const account = app.node.tryGetContext("account") ?? process.env.CDK_DEFAULT_ACCOUNT;
const region = app.node.tryGetContext("region") ?? process.env.CDK_DEFAULT_REGION ?? "ap-northeast-1";
const forbidden = String(app.node.tryGetContext("forbiddenAccountIds") ?? process.env.FORBIDDEN_AWS_ACCOUNT_IDS ?? "")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

new MuseRelayStack(app, `MuseRelay-${relayEnv}`, {
  env: account ? { account, region } : undefined,
  relayEnv,
  dsqlClusterEndpoint: app.node.tryGetContext("dsqlEndpoint") ?? process.env.DSQL_ENDPOINT ?? "placeholder.dsql.ap-northeast-1.on.aws",
  dsqlClusterArn: app.node.tryGetContext("dsqlArn") ?? process.env.DSQL_CLUSTER_ARN ?? "arn:aws:dsql:ap-northeast-1:000000000000:cluster/placeholder",
  dsqlAppUser: app.node.tryGetContext("dsqlAppUser") ?? process.env.DSQL_DB_USER ?? "relay_app",
  publicOrigin: app.node.tryGetContext("publicOrigin") ?? process.env.PUBLIC_ORIGIN,
  writeMode: (app.node.tryGetContext("writeMode") ?? process.env.WRITE_MODE ?? "writable") as "writable" | "readonly",
  enableCleanupSchedule: (app.node.tryGetContext("enableCleanupSchedule") ?? "false") === "true",
  forbiddenAccountIds: forbidden,
});
