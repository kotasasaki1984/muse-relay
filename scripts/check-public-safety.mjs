import { execFileSync } from "node:child_process";
import { lstatSync, readFileSync, readlinkSync } from "node:fs";
import { join } from "node:path";

const checkerPath = "scripts/check-public-safety.mjs";
const uuid = /[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}/gi;
const databaseId = new RegExp(
  String.raw`(?<![\w.-])(?:"database_id"|'database_id'|database_id)\s*[:=]\s*(?:"${uuid.source}"|'${uuid.source}'|${uuid.source}(?![\w-]))`,
  "i",
);
const workerHost = /(?<![a-z0-9-])(?:[a-z0-9-]+|<[a-z0-9-]+>)\.([a-z0-9-]+|<[a-z0-9-]+>)\.workers\.dev(?![a-z0-9-]|\.[a-z0-9-])/gi;
const allowedWorkerSubdomains = new Set(["example", "your-subdomain"]);
const email = /[a-z0-9.!#$%&'*+/=?^_`{|}~-]+@(?:[a-z0-9-]+\.)+[a-z]{2,}(?![a-z0-9-])/gi;
const allowedEmailDomain = /(?:^|\.)(?:example\.(?:com|org|net|jp)|users\.noreply\.github\.com)$/i;
const token = /\b(?:sk-|gh[pous]_|github_pat_|mgst_|xox[abprs]-)[a-zA-Z0-9_-]+|\b(?:AKIA|ASIA)[A-Z0-9]{16}\b|-----BEGIN (?:[A-Z0-9]+ )*PRIVATE KEY-----/g;
const dummyComment = /(?:\/\/|\/\*|#|<!--)[ \t]*public-safety: allow-dummy[ \t]*(?:\*\/|-->)?[ \t]*$/;
const oidcWrite = /(?<![\w.-])(?:"id-token"|'id-token'|id-token)\s*:\s*(?:"write"|'write'|write(?![\w.-]))/gi;
const pullRequestTarget = /pull_request_target/gi;
const shellSpace = String.raw`(?:\s|\\\r?\n)+`;
const deployCommand = new RegExp(
  String.raw`(?<![\w.-])(?:wrangler(?:@[\w.-]+)?${shellSpace}(?:(?:pages${shellSpace}|versions${shellSpace})?deploy|versions${shellSpace}upload|publish)|gh${shellSpace}release${shellSpace}(?:create|edit|upload)|npm${shellSpace}publish)(?![\w.-])`,
  "gi",
);
const deployAction = /(?<![\w.-])(?:cloudflare\/(?:wrangler|pages)-action|aws-actions\/configure-aws-credentials|peaceiris\/actions-gh-pages)(?![\w.-])|(?<![\w.-])uses["']?[ \t]*:[ \t]*["']?(?:[\w.-]+\/)+[\w.-]*\b(?:deploy(?:ment)?|release|publish)\b[\w.-]*(?=@)/gi;
const iamRoleArn = /arn:aws(?:-cn|-us-gov)?:iam::\d{12}:[\w+=,.@/-]*/gi;
const awsAccountSetting = /(?<![\w.-])["']?(?:aws_account_id|aws-account-id|account-id)["']?\s*[:=]\s*(?:"\d{12}"|'\d{12}'|\d{12}(?![\w-]|\.\d))/gi;
const workflowAccount = /(?<![\w.-])\d{12}(?![\w-]|\.\d)/g;
const cloudflareAccountSetting = /(?<![\w.-])["']?(?:cloudflare_account_id|account_id|accountId)["']?\s*[:=]\s*(?:"[a-f0-9]{32}"|'[a-f0-9]{32}'|[a-f0-9]{32}(?![\w-]|\.\d))/gi;
const automationPath = /^\.github\/(?:workflows\/[^/]+\.ya?ml$|actions\/)/i;
const scriptPath = /^(?:scripts\/|\.githooks\/|package\.json$)|\.sh$/i;
const repositoryRules = [
  ["oidc-id-token-write", oidcWrite],
  ["pull-request-target", pullRequestTarget],
  ["aws-iam-role-arn", iamRoleArn],
  ["aws-account-id", awsAccountSetting],
  ["cloudflare-account-id", cloudflareAccountSetting],
];
const deployRules = [
  ["deploy-command", deployCommand],
  ["deploy-command", deployAction],
];
const automationRules = [["aws-account-id", workflowAccount]];
const pathRedactions = [...repositoryRules, ...deployRules, ...automationRules];

function privateWorkerSubdomain(label) {
  const subdomain = label.toLowerCase();
  return !subdomain.startsWith("<") && !allowedWorkerSubdomains.has(subdomain);
}

function personalEmail(address) {
  return !allowedEmailDomain.test(address.slice(address.lastIndexOf("@") + 1));
}

function displayPath(path) {
  if (path.startsWith(".secrets/")) return ".secrets/[redacted]";

  for (const [, pattern] of pathRedactions) path = path.replace(pattern, "[redacted]");
  return JSON.stringify(path.split("/").map((part) => part
    .replace(token, "[redacted]")
    .replace(uuid, "[redacted]")
    .replace(workerHost, (host, subdomain) => privateWorkerSubdomain(subdomain) ? "[redacted]" : host)
    .replace(email, (address) => personalEmail(address) ? "[redacted]" : address)).join("/"));
}

function git(args, cwd) {
  return execFileSync("git", args, {
    cwd,
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
    stdio: ["ignore", "pipe", "pipe"],
  });
}

function readCandidate(root, path) {
  // A tracked path's parent can be replaced by a symlink in the working tree.
  const parts = path.split("/");
  const filename = parts.pop();
  let parent = root;
  for (const part of parts) {
    parent = join(parent, part);
    if (!lstatSync(parent).isDirectory()) throw new Error("Not a directory");
  }

  const target = join(parent, filename);
  const stat = lstatSync(target);
  if (stat.isSymbolicLink()) return { contents: readlinkSync(target, "utf8"), executable: false };
  if (!stat.isFile()) throw new Error("Not a regular file");
  const contents = readFileSync(target, "utf8");
  return { contents, executable: (stat.mode & 0o111) !== 0 || contents.startsWith("#!") };
}

function main() {
  let root;
  let paths;
  try {
    root = git(["rev-parse", "--show-toplevel"]).replace(/\r?\n$/, "");
    paths = new Set(git(["ls-files", "-z", "--cached", "--others", "--exclude-standard"], root).split("\0").filter(Boolean));
  } catch {
    console.error("public-safety: unable to list repository files with Git");
    return 1;
  }

  let failed = false;
  let scanned = 0;
  function report(path, line, rule) {
    console.error(`${displayPath(path)}:${line}: ${rule} [redacted]`);
    failed = true;
  }

  function checkText(path, number, line, allowDummy = false) {
    if (Array.from(line.matchAll(workerHost)).some(([, subdomain]) => privateWorkerSubdomain(subdomain))) {
      report(path, number, "workers-dev-host");
    }
    if (databaseId.test(line)) report(path, number, "d1-database-id");
    if (!allowDummy && line.search(token) !== -1) report(path, number, "secret-token");
    if (Array.from(line.matchAll(email)).some(([address]) => personalEmail(address))) {
      report(path, number, "personal-email");
    }
  }

  function checkRules(path, contents, rules) {
    for (const [rule, pattern] of rules) {
      let line = 1;
      let newline = contents.indexOf("\n");
      for (const { index } of contents.matchAll(pattern)) {
        while (newline !== -1 && newline < index) {
          line += 1;
          newline = contents.indexOf("\n", newline + 1);
        }
        report(path, line, rule);
      }
    }
  }

  for (const path of paths) {
    if (path === "wrangler.toml" || path === ".secrets" || path.startsWith(".secrets/")) {
      report(path, 1, "forbidden-path");
      continue;
    }
    if (path === checkerPath) continue;
    const automation = automationPath.test(path);
    const script = scriptPath.test(path);
    checkText(path, 1, path);
    checkRules(path, path, repositoryRules);
    if (automation) checkRules(path, path, automationRules);
    if (automation || script) checkRules(path, path, deployRules);

    let candidate;
    try {
      candidate = readCandidate(root, path);
    } catch (error) {
      // Git lists tracked files even when they have been removed locally.
      if (error.code !== "ENOENT") report(path, 1, "unreadable-file");
      continue;
    }

    scanned += 1;
    const { contents, executable } = candidate;
    checkRules(path, contents, repositoryRules);
    if (automation) checkRules(path, contents, automationRules);
    if (automation || script || executable) checkRules(path, contents, deployRules);
    for (const [index, line] of contents.split(/\r?\n/).entries()) {
      checkText(path, index + 1, line, path.startsWith("test/") && dummyComment.test(line));
    }
  }

  if (failed) return 1;
  console.log(`public-safety: OK (${scanned} files scanned)`);
  return 0;
}

process.exitCode = main();
