import { CreateTableCommand, DescribeTableCommand, ListTagsOfResourceCommand,
  type TableDescription } from "@aws-sdk/client-dynamodb";
import { account, region, type guard } from "./staging-guard";

export async function create(g: ReturnType<typeof guard>, TableName: string, run: string) {
  const { db } = g, arn = "arn:aws:dynamodb:" + region + ":" + account + ":table/" + TableName;
  const Tags = [{ Key: "purpose", Value: "muse-contract" }, { Key: "run", Value: run }];
  const created = (await db.send(new CreateTableCommand({ TableName, BillingMode: "PAY_PER_REQUEST", DeletionProtectionEnabled: true, Tags,
    KeySchema: [{ AttributeName: "pk", KeyType: "HASH" }, { AttributeName: "sk", KeyType: "RANGE" }],
    AttributeDefinitions: ["pk", "sk"].map(AttributeName => ({ AttributeName, AttributeType: "S" })),
  }))).TableDescription;
  const id = created?.TableId, ms = created?.CreationDateTime?.getTime();
  if (!id || !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(id) ||
      ms === undefined || !Number.isSafeInteger(ms) || ms < g.start || ms > g.now()) throw Error("creation");
  function match(t?: TableDescription) {
    if (!t || t.TableId !== id || t.TableName !== TableName || t.TableArn !== arn ||
        !t.DeletionProtectionEnabled || t.CreationDateTime?.getTime() !== ms) throw Error("ownership");
    return t.TableStatus;
  }
  if (!["CREATING", "ACTIVE"].includes(match(created) ?? "")) throw Error("create status");
  g.trace.lastConfirmed = "created";
  g.trace.owner = { id, arn, ms };
  const describe = async () => (await db.send(new DescribeTableCommand({ TableName }))).Table;
  async function verify(wait: boolean) {
    for (let count = 1; ; count++) {
      const status = match(await describe());
      if (status === "ACTIVE") break;
      if (!wait || status !== "CREATING" || count >= 3) throw Error("inactive");
      await g.pause();
    }
    const r = await db.send(new ListTagsOfResourceCommand({ ResourceArn: arn }));
    if (r.NextToken || r.Tags?.length !== Tags.length ||
        !Tags.every(t => r.Tags?.some(x => x.Key === t.Key && x.Value === t.Value))) throw Error("tags");
  }
  await verify(true);
  return async (closing: boolean) => {
    await g.identify(closing);
    await verify(false);
  };
}
