import * as cdk from "aws-cdk-lib";
import * as apigwv2 from "aws-cdk-lib/aws-apigatewayv2";
import * as integrations from "aws-cdk-lib/aws-apigatewayv2-integrations";
import * as cloudwatch from "aws-cdk-lib/aws-cloudwatch";
import * as iam from "aws-cdk-lib/aws-iam";
import * as lambda from "aws-cdk-lib/aws-lambda";
import * as lambdaEventSources from "aws-cdk-lib/aws-lambda-event-sources";
import * as logs from "aws-cdk-lib/aws-logs";
import * as scheduler from "aws-cdk-lib/aws-scheduler";
import * as sqs from "aws-cdk-lib/aws-sqs";
import type { Construct } from "constructs";

export interface MuseRelayStackProps extends cdk.StackProps {
  relayEnv: "stg" | "prod";
  dsqlClusterEndpoint: string;
  dsqlClusterArn: string;
  dsqlAppUser: string;
  publicOrigin?: string;
  writeMode?: "writable" | "readonly";
  enableCleanupSchedule?: boolean;
  forbiddenAccountIds?: string[];
}

const SSM_SECRET_KEYS = [
  "GROK_RELAY_KEY",
  "GROK_RELAY_KEY_NEXT",
  "MUSE_CONNECTOR_KEY",
  "MUSE_CONNECTOR_KEY_NEXT",
  "MUSE_SIGNAL_TOKEN",
  "MUSE_SIGNAL_TOKEN_NEXT",
  "GROK_WEBHOOK_URL",
  "GROK_WEBHOOK_SECRET",
  "GROK_WEBHOOK_AUTH_HEADER",
  "BLOCKED_KEYWORDS",
] as const;

export class MuseRelayStack extends cdk.Stack {
  public readonly apiUrl: string;

  constructor(scope: Construct, id: string, props: MuseRelayStackProps) {
    super(scope, id, props);

    // R16: Refuse deploying to any forbidden account (e.g. management account)
    const targetAccount = props.env?.account ?? "";
    const forbidden = new Set((props.forbiddenAccountIds ?? []).map((a) => a.trim()).filter(Boolean));
    if (targetAccount && forbidden.has(targetAccount)) {
      throw new Error(`Refusing to synthesize MuseRelayStack for forbidden account: ${targetAccount}`);
    }

    // R14: Runtime DB user must never be admin
    if (props.dsqlAppUser.trim().toLowerCase() === "admin") {
      throw new Error("Runtime DSQL user must not be admin (R14)");
    }

    const prefix = `/relay/muse-relay/${props.relayEnv}`;
    const explicitParamArns = SSM_SECRET_KEYS.map(
      (key) => `arn:${cdk.Aws.PARTITION}:ssm:${cdk.Aws.REGION}:${cdk.Aws.ACCOUNT_ID}:parameter${prefix}/${key}`,
    );

    // R6: Durable delivery queue + DLQ + CloudWatch alarm
    const deliveryDlq = new sqs.Queue(this, "DeliveryDlq", {
      queueName: `muse-relay-${props.relayEnv}-delivery-dlq`,
      retentionPeriod: cdk.Duration.days(14),
      encryption: sqs.QueueEncryption.SQS_MANAGED,
    });

    const deliveryQueue = new sqs.Queue(this, "DeliveryQueue", {
      queueName: `muse-relay-${props.relayEnv}-delivery`,
      visibilityTimeout: cdk.Duration.seconds(60),
      encryption: sqs.QueueEncryption.SQS_MANAGED,
      deadLetterQueue: {
        queue: deliveryDlq,
        maxReceiveCount: 5,
      },
    });

    new cloudwatch.Alarm(this, "DeliveryDlqAlarm", {
      alarmName: `muse-relay-${props.relayEnv}-delivery-dlq-visible`,
      metric: deliveryDlq.metricApproximateNumberOfMessagesVisible({ period: cdk.Duration.minutes(1) }),
      threshold: 1,
      evaluationPeriods: 1,
      treatMissingData: cloudwatch.TreatMissingData.NOT_BREACHING,
    });

    // R14/R15: Separate least-privilege IAM roles (Runtime, Delivery, Cleanup)
    const makeLambdaRole = (roleId: string, includeSqsSend: boolean) => {
      const role = new iam.Role(this, roleId, {
        assumedBy: new iam.ServicePrincipal("lambda.amazonaws.com"),
        managedPolicies: [
          iam.ManagedPolicy.fromAwsManagedPolicyName("service-role/AWSLambdaBasicExecutionRole"),
        ],
      });
      // R15: Explicit parameter ARNs only, NO GetParametersByPath
      role.addToPolicy(new iam.PolicyStatement({
        actions: ["ssm:GetParameters"],
        resources: explicitParamArns,
      }));
      // R14: Non-admin DbConnect only
      role.addToPolicy(new iam.PolicyStatement({
        actions: ["dsql:DbConnect"],
        resources: [props.dsqlClusterArn],
      }));
      if (includeSqsSend) {
        deliveryQueue.grantSendMessages(role);
      }
      return role;
    };

    const runtimeRole = makeLambdaRole("RuntimeRole", true);
    const deliveryRole = makeLambdaRole("DeliveryRole", false);
    const cleanupRole = makeLambdaRole("CleanupRole", false);

    const commonEnv: Record<string, string> = {
      RELAY_ENV: props.relayEnv,
      DSQL_ENDPOINT: props.dsqlClusterEndpoint,
      DSQL_DB_USER: props.dsqlAppUser,
      DSQL_SSL_MODE: "verify-full",
      SSM_PARAM_PREFIX: prefix,
      WRITE_MODE: props.writeMode ?? "writable",
      DELIVERY_QUEUE_URL: deliveryQueue.queueUrl,
    };
    if (props.publicOrigin) commonEnv.PUBLIC_ORIGIN = props.publicOrigin;

    const apiLogs = new logs.LogGroup(this, "ApiLambdaLogs", {
      retention: logs.RetentionDays.ONE_MONTH,
      removalPolicy: cdk.RemovalPolicy.RETAIN,
    });

    // R4/R5: API Lambda (28s timeout < HTTP API 30s), no Function URL NONE
    const apiFn = new lambda.Function(this, "ApiFunction", {
      functionName: `muse-relay-${props.relayEnv}-api`,
      runtime: lambda.Runtime.NODEJS_22_X,
      architecture: lambda.Architecture.ARM_64,
      handler: "lambda.handler",
      code: lambda.Code.fromInline("exports.handler = async () => ({ statusCode: 503 });"),
      memorySize: 256,
      timeout: cdk.Duration.seconds(28),
      role: runtimeRole,
      logGroup: apiLogs,
      environment: commonEnv,
    });

    // R6: SQS Delivery Lambda with partial batch failure reporting
    const deliveryFn = new lambda.Function(this, "DeliveryFunction", {
      functionName: `muse-relay-${props.relayEnv}-delivery`,
      runtime: lambda.Runtime.NODEJS_22_X,
      architecture: lambda.Architecture.ARM_64,
      handler: "delivery-lambda.handler",
      code: lambda.Code.fromInline("exports.handler = async () => ({ batchItemFailures: [] });"),
      memorySize: 256,
      timeout: cdk.Duration.seconds(30),
      role: deliveryRole,
      environment: commonEnv,
    });
    deliveryFn.addEventSource(new lambdaEventSources.SqsEventSource(deliveryQueue, {
      batchSize: 5,
      reportBatchItemFailures: true,
    }));

    // R6/R13/R16: Cleanup + Outbox sweeper Lambda, Scheduler DISABLED by default
    const cleanupFn = new lambda.Function(this, "CleanupFunction", {
      functionName: `muse-relay-${props.relayEnv}-cleanup`,
      runtime: lambda.Runtime.NODEJS_22_X,
      architecture: lambda.Architecture.ARM_64,
      handler: "cleanup-lambda.handler",
      code: lambda.Code.fromInline("exports.handler = async () => ({ ok: true });"),
      memorySize: 256,
      timeout: cdk.Duration.seconds(60),
      role: cleanupRole,
      environment: commonEnv,
    });

    const schedulerRole = new iam.Role(this, "CleanupSchedulerRole", {
      assumedBy: new iam.ServicePrincipal("scheduler.amazonaws.com"),
    });
    cleanupFn.grantInvoke(schedulerRole);

    new scheduler.CfnSchedule(this, "CleanupSchedule", {
      name: `muse-relay-${props.relayEnv}-cleanup`,
      scheduleExpression: "cron(0 3 * * ? *)",
      scheduleExpressionTimezone: "UTC",
      state: props.enableCleanupSchedule ? "ENABLED" : "DISABLED",
      flexibleTimeWindow: { mode: "OFF" },
      target: {
        arn: cleanupFn.functionArn,
        roleArn: schedulerRole.roleArn,
        deadLetterConfig: { arn: deliveryDlq.queueArn },
      },
    });

    // R2/R5/R11: HTTP API ($default stage)
    const httpApi = new apigwv2.HttpApi(this, "HttpApi", {
      apiName: `muse-relay-${props.relayEnv}`,
      defaultIntegration: new integrations.HttpLambdaIntegration("ApiIntegration", apiFn),
    });

    const stage = httpApi.defaultStage?.node.defaultChild as apigwv2.CfnStage | undefined;
    if (stage) {
      stage.defaultRouteSettings = {
        throttlingBurstLimit: 50,
        throttlingRateLimit: 25,
      };
    }

    this.apiUrl = httpApi.apiEndpoint;
    new cdk.CfnOutput(this, "ApiEndpoint", { value: httpApi.apiEndpoint });
    new cdk.CfnOutput(this, "DeliveryQueueUrl", { value: deliveryQueue.queueUrl });
    new cdk.CfnOutput(this, "DeliveryDlqUrl", { value: deliveryDlq.queueUrl });
  }
}
