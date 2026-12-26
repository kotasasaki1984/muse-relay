import { execFileSync, spawnSync, type StdioOptions } from "node:child_process";
import { closeSync, copyFileSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { URL } from "node:url";
import { describe, expect, it } from "vitest";

const checker = new URL("../scripts/check-public-safety.mjs", import.meta.url);
const checkerPath = "scripts/check-public-safety.mjs";
const workflow = ".github/workflows/fixture.yml";
const account = "123456" + "789012";
const cloudflareAccount = "0123456789abcdef".repeat(2);
const database = ["12345678", "1234", "4234", "8234", account].join("-");
const workerHost = ["fixture-worker", "synthetic-muse-relay-fixture", "workers", "dev"].join(".");
const token = "gh" + "p_" + "syntheticfixturetoken";
const email = "fixture" + "@" + "synthetic.test";
const deploy = "wrangler" + " deploy";
const continuedDeploy = ["wrangler " + "\\", "  deploy"].join("\n");
const oidc = "id-" + "token";
const pullRequestTarget = "pull_request" + "_target";

function checkRepository(files: Record<string, string>) {
  const root = mkdtempSync(join(tmpdir(), "muse-relay-public-safety-"));
  try {
    const stdio: StdioOptions = ["ignore", "pipe", "pipe"];
    const options = { cwd: root, stdio };
    execFileSync("git", ["init", "--quiet", "--template="], options);
    mkdirSync(join(root, "scripts"));
    copyFileSync(checker, join(root, checkerPath));
    for (const [path, contents] of Object.entries(files)) {
      const target = join(root, path);
      mkdirSync(dirname(target), { recursive: true });
      writeFileSync(target, contents);
    }
    execFileSync("git", ["add", "--force", "--", "."], options);
    const diagnostics = join(root, ".git", "checker-stderr");
    const stderr = openSync(diagnostics, "w");
    try {
      const result = spawnSync(process.execPath, [checkerPath], { cwd: root, stdio: ["ignore", "ignore", stderr] });
      if (result.error) throw result.error;
      return { status: result.status, stderr: readFileSync(diagnostics, "utf8") };
    } finally {
      closeSync(stderr);
    }
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

interface Violation {
  name: string;
  path: string;
  secret: string;
  rule: string;
  contents?: string;
  line?: number;
}

describe("public-safety checker", () => {
  it("passes a clean repository with local commands and dummy test tokens", () => {
    const result = checkRepository({
      [workflow]: [
        "permissions: { contents: read, " + oidc + ": none }",
        "on: pull_request",
        "version: 8." + account + ".1",
        "date: 2025-12-31",
        "checksum: a" + account + "b",
        "account-id: <AWS_ACCOUNT_ID>",
      ].join("\n"),
      "scripts/local.sh": "npx wrangler dev --local",
      "config.example": "account_id = \"<CLOUDFLARE_ACCOUNT_ID>\"",
      "test/fixture.txt": token + " # public-safety: allow-dummy",
    });

    expect(result.status).toBe(0);
    expect(result.stderr).toBe("");
  });

  it.each<Violation>([
    { name: "OIDC permission", path: workflow, secret: oidc + ": write", rule: "oidc-id-token-write" },
    { name: "quoted OIDC permission in a flow mapping outside automation", path: "config.txt", secret: '"' + oidc.toUpperCase() + '": "WRITE"', rule: "oidc-id-token-write", contents: 'permissions: { "' + oidc.toUpperCase() + '": "WRITE" }' },
    { name: "multiline OIDC permission", path: workflow, secret: oidc + ":\n    write", rule: "oidc-id-token-write", contents: "permissions:\n  " + oidc + ":\n    write", line: 2 },
    { name: "privileged pull request trigger", path: "config.txt", secret: pullRequestTarget, rule: "pull-request-target" },
    { name: "Wrangler deployment in a workflow", path: workflow, secret: deploy, rule: "deploy-command", contents: "run: npx " + deploy },
    { name: "Wrangler deployment in a script", path: "scripts/fixture", secret: deploy, rule: "deploy-command", contents: "pnpm " + deploy },
    { name: "Wrangler deployment continued onto another line", path: "fixture.sh", secret: continuedDeploy, rule: "deploy-command" },
    { name: "Wrangler Pages deployment in a hook", path: ".githooks/fixture", secret: "wrangler pages" + " deploy", rule: "deploy-command" },
    { name: "Wrangler version upload in a shell file", path: "fixture.sh", secret: "wrangler versions" + " upload", rule: "deploy-command" },
    { name: "Wrangler version deployment in a package script", path: "package.json", secret: "wrangler versions" + " deploy", rule: "deploy-command", contents: '{"scripts":{"fixture":"bunx wrangler versions' + ' deploy"}}' },
    { name: "Wrangler publishing", path: workflow, secret: "wrangler" + " publish", rule: "deploy-command" },
    { name: "Cloudflare Wrangler action", path: workflow, secret: "cloudflare/" + "wrangler-action", rule: "deploy-command" },
    { name: "Cloudflare Pages action in a composite action", path: ".github/actions/fixture/action.yml", secret: "cloudflare/" + "pages-action", rule: "deploy-command" },
    { name: "AWS credentials action", path: workflow, secret: "aws-actions/" + "configure-aws-credentials", rule: "deploy-command" },
    { name: "release action", path: workflow, secret: "softprops/" + "action-gh-release", rule: "deploy-command", contents: "uses: softprops/" + "action-gh-release@v2" },
    ...["aws", "aws-cn", "aws-us-gov"].map((partition) => ({
      name: "IAM role ARN in " + partition,
      path: "config.txt",
      secret: ["arn", partition, "iam", "", account, "role/fixture"].join(":"),
      rule: "aws-iam-role-arn",
    })),
    { name: "AWS account setting", path: "config.txt", secret: account, rule: "aws-account-id", contents: 'AWS_ACCOUNT_ID="' + account + '"' },
    { name: "AWS account action input", path: workflow, secret: account, rule: "aws-account-id", contents: "account-id: " + account },
    { name: "bare AWS account ID in a workflow", path: workflow, secret: account, rule: "aws-account-id" },
    { name: "AWS account ID in an ECR hostname", path: ".github/actions/fixture/action.yml", secret: account, rule: "aws-account-id", contents: "image: " + account + ".dkr.ecr.us-east-1.amazonaws.com/fixture" },
    { name: "Cloudflare account environment setting", path: "config.txt", secret: cloudflareAccount, rule: "cloudflare-account-id", contents: "CLOUDFLARE_ACCOUNT_ID=" + cloudflareAccount },
    { name: "Cloudflare account in Wrangler configuration", path: "wrangler.toml.example", secret: cloudflareAccount, rule: "cloudflare-account-id", contents: 'account_id = "' + cloudflareAccount + '"' },
    { name: "Cloudflare account in JSON", path: "config.json", secret: cloudflareAccount, rule: "cloudflare-account-id", contents: '{"accountId":"' + cloudflareAccount + '"}' },
    { name: "D1 database UUID", path: "config.txt", secret: database, rule: "d1-database-id", contents: 'database_id = "' + database + '"' },
    { name: "Workers subdomain", path: "config.txt", secret: workerHost, rule: "workers-dev-host" },
    { name: "token with a dummy marker outside test fixtures", path: "config.txt", secret: token, rule: "secret-token", contents: token + " # public-safety: allow-dummy" },
    { name: "personal email", path: "config.txt", secret: email, rule: "personal-email" },
    { name: "forbidden secrets path", path: ".secrets" + "/private-fixture", secret: "private-fixture", rule: "forbidden-path", contents: "" },
    { name: "forbidden Wrangler path", path: "wrangler" + ".toml", secret: cloudflareAccount, rule: "forbidden-path", contents: 'account_id = "' + cloudflareAccount + '"' },
    { name: "AWS account ID in a workflow filename", path: ".github/workflows/" + account + ".yaml", secret: account, rule: "aws-account-id", contents: "" },
    { name: "Cloudflare account setting in a filename", path: 'account_id="' + cloudflareAccount + '".txt', secret: cloudflareAccount, rule: "cloudflare-account-id", contents: "" },
    { name: "OIDC permission in a filename", path: oidc + ": write", secret: oidc + ": write", rule: "oidc-id-token-write", contents: "" },
    { name: "privileged trigger in a filename", path: pullRequestTarget + ".txt", secret: pullRequestTarget, rule: "pull-request-target", contents: "" },
    { name: "deploy action spanning path components", path: ".github/actions/cloudflare/" + "wrangler-action", secret: "cloudflare/" + "wrangler-action", rule: "deploy-command", contents: "" },
  ])("blocks $name with redacted diagnostics", ({ path, secret, contents, rule, line = 1 }) => {
    const result = checkRepository({ [path]: contents ?? secret });

    expect(result.status).toBe(1);
    expect(result.stderr).toContain(":" + line + ": " + rule + " [redacted]");
    expect(result.stderr).not.toContain(secret);
  });
});
