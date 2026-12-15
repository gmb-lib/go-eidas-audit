// The proof script every CI and release workflow calls. Plain Node ESM, no dependencies.
//
//   node .github/scripts/proven.mjs                 look for an earlier run that already passed the suite
//   node .github/scripts/proven.mjs --key           (in a suite job) write this commit's proof as an annotation
//   node .github/scripts/proven.mjs --check-inputs  fail if the suite reads a Markdown file
//
// PARAMETERS (the same on every call of one workflow; the defaults are the database template's, so it needs none):
//   --jobs a,b       the names of the suite jobs (default verify,sql-quality; or the env var PROVEN_JOBS). A run
//                    proves a key only if every one of them SUCCEEDED in it; each of them must write the record
//                    with --key; the LAST one named carries the annotation that is read back.
//   --no-base        leave the base-image digest clause out (default: on, read from Dockerfile.migrate). Only the
//                    database template builds on a base that moves under a version tag; Go and Node tests do not.
//   --roots a,b      (--check-inputs) the folders whose files are scanned (default testing,migrations,.github/scripts).
//   --ext .go,.mod   (--check-inputs) scan the tracked files with these extensions under the roots, and count only a
//                    `.md` path inside a quoted string or a `go:embed` line (a comment naming README.md is not an
//                    input). Without it every file under the roots is scanned for any `.md` path, as the database
//                    template needs.
//
// THE PROOF KEY. A run proves a commit by the KEY of its tracked files with every path ending in `.md` left
// out: the mode, type, blob id and path of each other entry, sorted, one sha256. A commit that differs from a
// proven one only in Markdown files (a changelog, a readme) has the same key and is not tested again. Anything
// else, a .sql file changed, deleted, or renamed to end in `.md`, changes the key.
//
// THE RECORD. Each suite job writes the key, and the digest of the base image it built on, into one annotation
// of its own check run (`::notice title=proof::key=<hex> base=<digest>`). An earlier run's commit is not
// necessarily in this checkout, so the key cannot be recomputed for it; it is read back from that annotation.
// A run from before this record existed has no annotation and proves nothing.
//
// THE RULES (see `decide`):
//   push or pull request  proven when an earlier successful push run of ci.yml passed both suite jobs under the
//                         same key. The base digest is not compared.
//   version tag           the same, AND the base image's digest read now equals the one recorded with the
//                         proof. A digest that cannot be read, or is missing from the proof, is not proven.
//   manual run            never proven: the suite runs.
//   any error             not proven, announced: the suite runs.
//
// The limit on the lookup is the token's request budget (about 1000 an hour): only the 20 newest successful
// push runs are read, newest first, and the search stops at the first run whose key matches.
import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync, readdirSync, statSync } from "node:fs";
import { createHash } from "node:crypto";
import { pathToFileURL } from "node:url";
import { join } from "node:path";

// The default jobs that make up "the suite" (the database template's). A run proves a key only if all succeeded in it.
export const SUITE = ["verify", "sql-quality"];
export const MAX_RUNS = 20;
const DIGEST = /^sha256:[0-9a-f]{64}$/;

// ---- the key

// `git ls-tree -r -z HEAD` output -> the key.
export function proofKey(lsTreeZ) {
  const lines = lsTreeZ
    .split("\0")
    .filter((entry) => entry !== "")
    .filter((entry) => !entry.slice(entry.indexOf("\t") + 1).endsWith(".md"))
    .sort();
  return createHash("sha256").update(lines.map((l) => `${l}\n`).join("")).digest("hex");
}

export function keyOfHead(exec = execFileSync) {
  return proofKey(exec("git", ["ls-tree", "-r", "-z", "HEAD"], { encoding: "utf8", maxBuffer: 256 * 1024 * 1024 }));
}

// ---- the base image

// The reference the migration image is built FROM, taken from the Dockerfile so there is no second copy.
export function baseImage(dockerfileText) {
  const m = dockerfileText.match(/^\s*FROM\s+(\S+)/im);
  if (!m) throw new Error("no FROM line in Dockerfile.migrate");
  return m[1];
}

// The digest of the base's manifest list, as the registry serves it now.
export function readBaseDigest(exec = execFileSync, dockerfile = "Dockerfile.migrate") {
  const ref = baseImage(readFileSync(dockerfile, "utf8"));
  const out = exec("docker", ["buildx", "imagetools", "inspect", ref, "--format", "{{.Manifest.Digest}}"], { encoding: "utf8" }).trim();
  if (!DIGEST.test(out)) throw new Error(`the registry answered "${out.slice(0, 80)}" for ${ref}, not a digest`);
  return out;
}

// ---- the record

export function formatProof(key, digest) {
  return `::notice title=proof::key=${key} base=${digest && DIGEST.test(digest) ? digest : "unavailable"}`;
}

export function parseProof(message) {
  const m = typeof message === "string" ? message.match(/^key=([0-9a-f]{64}) base=(\S+)$/) : null;
  if (!m) return null;
  return { key: m[1], base: DIGEST.test(m[2]) ? m[2] : null };
}

// ---- the check that no Markdown file is an input of the suite

// files: [{ path, text }] -> the ones whose text names a path ending in `.md`.
export function findMarkdownInputs(files, quotedOnly = false) {
  const re = quotedOnly ? /["'`][^"'`\n]*\.md\b|go:embed[^\n]*\.md\b/ : /[A-Za-z0-9_\-./]+\.md\b/;
  return files.filter((f) => re.test(f.text)).map((f) => ({ path: f.path }));
}

const OWN = new Set(["proven.mjs", "proven.test.mjs"]);
function walk(dir, out) {
  for (const name of readdirSync(dir)) {
    const p = join(dir, name);
    if (statSync(p).isDirectory()) walk(p, out);
    else out.push(p);
  }
  return out;
}
// Without `ext`: every file under the roots, any `.md` path named. With `ext`: the tracked files under the roots
// with one of those extensions (never a vendored or built tree), for the quoted-path check.
export function collectInputs(roots = ["testing", "migrations", ".github/scripts"], ext = null, exec = execFileSync) {
  if (ext) {
    const tracked = exec("git", ["ls-files", "-z", "--", ...roots], { encoding: "utf8", maxBuffer: 256 * 1024 * 1024 }).split("\0").filter(Boolean);
    const out = [];
    for (const p of tracked) {
      if (!ext.some((e) => p.endsWith(e))) continue;
      if (/(^|\/)(node_modules|vendor|dist)\//.test(p)) continue;
      if (p.startsWith(".github/scripts/") && OWN.has(p.split("/").pop())) continue;
      const buf = readFileSync(p);
      if (buf.includes(0)) continue;
      out.push({ path: p, text: buf.toString("utf8") });
    }
    return out;
  }
  const files = [];
  for (const root of roots) {
    for (const p of walk(root, [])) {
      if (root === ".github/scripts" && OWN.has(p.split("/").pop())) continue;
      const buf = readFileSync(p);
      if (buf.includes(0)) continue; // a binary file names nothing
      files.push({ path: p, text: buf.toString("utf8") });
    }
  }
  return files;
}

// ---- the decision

// One GitHub list answer may be an array or an object holding one.
async function annotationsOf(get, repo, jobId) {
  return get(`/repos/${repo}/check-runs/${jobId}/annotations?per_page=100`);
}

// -> { found, level, message }. Never throws: an error is "not proven", announced as a warning.
// suite: the job names; useBase: whether a version tag also needs the base image's digest unchanged.
export async function decide({ event, ref, runId, repo, key, get, readDigest, suite = SUITE, useBase = true }) {
  try {
    if (event === "workflow_dispatch") return { found: false, level: "notice", message: "A manual run: the suite runs." };
    const proofJobName = suite[suite.length - 1];
    const isTag = useBase && (ref || "").startsWith("refs/tags/");
    let digestNow = null;
    if (isTag) {
      // Read first, before any other request: a tag with no readable base cannot reuse a proof.
      try {
        digestNow = await readDigest();
      } catch (err) {
        return { found: false, level: "warning", message: `A version tag, and the base image's digest could not be read (${err.message}): not proven by the base digest, the suite runs.` };
      }
    }
    const short = key.slice(0, 10);
    const list = await get(`/repos/${repo}/actions/workflows/ci.yml/runs?event=push&status=success&per_page=${MAX_RUNS}`);
    // Only a push run of this repository's own ci.yml on main or develop can vouch for a tree: a push to a side
    // branch may carry an edited ci.yml whose suite only prints a key, and such a run must never prove anything.
    const runs = list.workflow_runs
      .filter((r) => String(r.id) !== String(runId))
      .filter((r) => (r.head_branch === "main" || r.head_branch === "develop") && r.path === ".github/workflows/ci.yml")
      .slice(0, MAX_RUNS);
    let seenProof = false;
    for (const run of runs) {
      const { jobs } = await get(`/repos/${repo}/actions/runs/${run.id}/jobs?per_page=100`);
      if (!suite.every((name) => jobs.some((j) => j.name === name && j.conclusion === "success"))) continue;
      const proofJob = jobs.find((j) => j.name === proofJobName);
      const notes = await annotationsOf(get, repo, proofJob.id);
      const proof = (Array.isArray(notes) ? notes : []).filter((n) => n.title === "proof").map((n) => parseProof(n.message)).find(Boolean);
      if (!proof) continue;
      seenProof = true;
      if (proof.key !== key) continue;
      const where = `${run.html_url} (commit ${run.head_sha.slice(0, 10)})`;
      if (!isTag) {
        return { found: true, level: "notice", message: `The suite did not run: the files without *.md (key ${short}) already passed it in ${where}. Decided by the key${useBase ? "; the base digest is not compared on a branch or pull request" : ""}.` };
      }
      if (!proof.base) {
        return { found: false, level: "notice", message: `A version tag: key ${short} passed the suite in ${where}, but that run recorded no base digest: the suite runs.` };
      }
      if (proof.base !== digestNow) {
        return { found: false, level: "notice", message: `A version tag: key ${short} passed the suite in ${where}, but the base image's digest changed (then ${proof.base}, now ${digestNow}): the suite runs.` };
      }
      return { found: true, level: "notice", message: `The suite did not run: the files without *.md (key ${short}) already passed it in ${where}, and the base image's digest is unchanged (${digestNow}). Decided by the key and the base digest.` };
    }
    return {
      found: false,
      level: "notice",
      message: `No earlier successful push run proved key ${short} (${runs.length} run(s) looked at${seenProof ? "" : ", none carrying a proof record"}): the suite runs now.`,
    };
  } catch (err) {
    return { found: false, level: "warning", message: `Could not look for an earlier proof (${err.message}): the suite runs.` };
  }
}

// ---- the entry points

// A workflow command is one line: % and line breaks in a message are escaped, as GitHub asks.
const escapeCommand = (text) => String(text).replace(/%/g, "%25").replace(/\r/g, "%0D").replace(/\n/g, "%0A");

function finish(result) {
  console.log(`::${result.level}::${escapeCommand(result.message)}`);
  if (process.env.GITHUB_STEP_SUMMARY) appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${result.message}\n`);
  if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, `found=${result.found}\n`);
}

// The value after a flag, or null.
const flagValue = (args, name) => {
  const i = args.indexOf(name);
  return i >= 0 && i + 1 < args.length ? args[i + 1] : null;
};
const csv = (text) => (text ? text.split(",").map((x) => x.trim()).filter(Boolean) : null);

async function main(args) {
  const suite = csv(flagValue(args, "--jobs") || process.env.PROVEN_JOBS) || SUITE;
  const useBase = !args.includes("--no-base");
  if (args.includes("--check-inputs")) {
    const roots = csv(flagValue(args, "--roots"));
    const ext = csv(flagValue(args, "--ext"));
    const bad = findMarkdownInputs(roots || ext ? collectInputs(roots || undefined, ext) : collectInputs(), Boolean(ext));
    if (bad.length) {
      for (const b of bad) console.log(`::error file=${b.path}::names a *.md path; the proof key leaves Markdown files out, so a file the suite reads must not be one`);
      process.exit(1);
    }
    console.log(`OK: nothing under ${(roots || ["testing/", "migrations/", ".github/scripts/"]).join(", ")} names a *.md path`);
    return;
  }
  if (args.includes("--key")) {
    let digest = null;
    if (useBase) {
      try {
        digest = readBaseDigest();
      } catch (err) {
        console.log(`::warning::could not read the base image digest (${err.message}); the proof is recorded without it`);
      }
    }
    console.log(formatProof(keyOfHead(), digest));
    return;
  }
  const get = async (path) => {
    const res = await fetch(`${process.env.GITHUB_API_URL || "https://api.github.com"}${path}`, {
      headers: { Authorization: `Bearer ${process.env.GITHUB_TOKEN}`, Accept: "application/vnd.github+json", "X-GitHub-Api-Version": "2022-11-28" },
    });
    if (!res.ok) throw new Error(`${path.split("?")[0]} answered ${res.status}`);
    return res.json();
  };
  let key = "";
  try {
    key = keyOfHead();
  } catch (err) {
    return finish({ found: false, level: "warning", message: `Could not compute the key (${err.message}): the suite runs.` });
  }
  finish(
    await decide({
      event: process.env.GITHUB_EVENT_NAME,
      ref: process.env.GITHUB_REF,
      runId: process.env.GITHUB_RUN_ID,
      repo: process.env.GITHUB_REPOSITORY,
      key,
      get,
      suite,
      useBase,
      readDigest: async () => readBaseDigest(),
    }),
  );
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main(process.argv.slice(2)).catch((err) => {
    // The input check fails closed: a check that could not run is a failed check.
    if (process.argv.includes("--check-inputs")) {
      console.log(`::error::${escapeCommand(err.message)}`);
      process.exit(1);
    }
    // Never fail the lookup over this: an unanswered question means "not proven", so the suite runs.
    console.log(`::warning::${escapeCommand(err.message)}`);
    if (process.env.GITHUB_OUTPUT) appendFileSync(process.env.GITHUB_OUTPUT, "found=false\n");
  });
}
