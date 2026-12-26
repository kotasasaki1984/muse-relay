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

function privateWorkerSubdomain(label) {
  const subdomain = label.toLowerCase();
  return !subdomain.startsWith("<") && !allowedWorkerSubdomains.has(subdomain);
}

function personalEmail(address) {
  return !allowedEmailDomain.test(address.slice(address.lastIndexOf("@") + 1));
}

function displayPath(path) {
  if (path.startsWith(".secrets/")) return ".secrets/[redacted]";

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
  if (stat.isSymbolicLink()) return readlinkSync(target, "utf8");
  if (!stat.isFile()) throw new Error("Not a regular file");
  return readFileSync(target, "utf8");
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

  for (const path of paths) {
    if (path === "wrangler.toml" || path === ".secrets" || path.startsWith(".secrets/")) {
      report(path, 1, "forbidden-path");
      continue;
    }
    checkText(path, 1, path);
    if (path === checkerPath) continue;

    let contents;
    try {
      contents = readCandidate(root, path);
    } catch (error) {
      // Git lists tracked files even when they have been removed locally.
      if (error.code !== "ENOENT") report(path, 1, "unreadable-file");
      continue;
    }

    scanned += 1;
    for (const [index, line] of contents.split(/\r?\n/).entries()) {
      checkText(path, index + 1, line, path.startsWith("test/") && dummyComment.test(line));
    }
  }

  if (failed) return 1;
  console.log(`public-safety: OK (${scanned} files scanned)`);
  return 0;
}

process.exitCode = main();
