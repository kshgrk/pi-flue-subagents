/**
 * Git worktree helpers for `mapreduce` track isolation.
 *
 * When a track sets `isolate: true` we create a dedicated git worktree at
 *   <repo>/.pi-flue-worktrees/<sessionShortId>/<safeTrackName>
 * on a fresh branch
 *   pi/flue/<sessionShortId>/<safeTrackName>
 * forked from the parent's current HEAD.
 *
 * The track's child pi process runs with cwd = that worktree path, so all
 * `edit` / `write` / `bash` calls land in an isolated checkout. After the
 * track finishes we summarize the diff vs the base ref so the orchestrator
 * (or the user) can decide whether to merge, cherry-pick, or discard.
 *
 * Cleanup policy (default):
 *   - Worktree had NO commits beyond base → remove worktree + delete branch
 *     (nothing to keep; the track was effectively read-only).
 *   - Worktree HAS commits → leave worktree on disk, keep the branch
 *     (user merges manually; nothing destructive happens automatically).
 *
 * Override per track via `cleanup: 'always' | 'on-success' | 'never'`.
 *
 * No external deps — pure `child_process.execFileSync` against the user's git.
 */

import { execFileSync } from "node:child_process";
import { existsSync, mkdirSync, rmdirSync } from "node:fs";
import { dirname, join, relative } from "node:path";

export type CleanupPolicy = "auto" | "always" | "on-success" | "never";

export interface WorktreeHandle {
  path: string;          // absolute worktree checkout path
  branch: string;        // branch ref the worktree is on
  baseRef: string;       // sha of HEAD at creation time (for diff base)
  repoRoot: string;      // toplevel of the originating git repo
  cleanup: CleanupPolicy;
}

export interface WorktreeSummary {
  filesChanged: number;
  insertions: number;
  deletions: number;
  commits: Array<{ sha: string; subject: string }>;
  headSha: string | null;
  diffstat: string;      // raw `git diff --stat base..HEAD`
}

function git(args: string[], cwd: string): string {
  return execFileSync("git", args, {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "pipe"],
  }).trim();
}

function tryGit(args: string[], cwd: string): string | null {
  try { return git(args, cwd); } catch { return null; }
}

/**
 * Sanitize an arbitrary track name for use as a path segment / branch suffix.
 * Lowercase, replace runs of non-alphanumerics with `-`, trim, cap at 40 chars.
 */
export function safeSegment(input: string): string {
  const s = input
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 40);
  return s || "track";
}

/**
 * Resolve the toplevel git repo for a path. Returns null when the path is not
 * inside a working tree (in which case isolation is impossible and the caller
 * should surface a clear error).
 */
export function resolveRepoRoot(cwd: string): string | null {
  return tryGit(["rev-parse", "--show-toplevel"], cwd);
}

/**
 * Create an isolated git worktree for a track. Idempotent re-creation is NOT
 * supported — every call gets a fresh path so two tracks with the same name
 * still get distinct checkouts (we append a short random suffix when the
 * preferred path is taken).
 */
export function prepareWorktree(opts: {
  parentCwd: string;
  sessionShortId: string;
  trackName: string;
  cleanup?: CleanupPolicy;
  /** Override the auto-generated branch name. */
  branch?: string;
}): WorktreeHandle {
  const repoRoot = resolveRepoRoot(opts.parentCwd);
  if (!repoRoot) {
    throw new Error(
      `isolate: parent cwd ${JSON.stringify(opts.parentCwd)} is not inside a git working tree. ` +
      `Either run mapreduce from inside a repo, or drop isolate from this track.`,
    );
  }

  const baseRef = git(["rev-parse", "HEAD"], repoRoot);
  const safeTrack = safeSegment(opts.trackName);
  const safeSession = safeSegment(opts.sessionShortId);

  const baseDir = join(repoRoot, ".pi-flue-worktrees", safeSession);
  let path = join(baseDir, safeTrack);
  let suffix = 0;
  while (existsSync(path)) {
    suffix += 1;
    path = join(baseDir, `${safeTrack}-${suffix}`);
  }
  mkdirSync(baseDir, { recursive: true });

  const branch = opts.branch ?? `pi/flue/${safeSession}/${safeTrack}${suffix ? `-${suffix}` : ""}`;

  // `git worktree add -b <branch> <path> <baseRef>` creates a new branch off
  // baseRef and checks it out into path. If the branch already exists we
  // surface that as a hard error rather than silently sharing branch state.
  if (tryGit(["rev-parse", "--verify", branch], repoRoot) != null) {
    throw new Error(
      `isolate: branch ${branch} already exists. ` +
      `Either remove it (\`git branch -D ${branch}\`) or pass a different track name.`,
    );
  }

  git(["worktree", "add", "-b", branch, path, baseRef], repoRoot);

  return {
    path,
    branch,
    baseRef,
    repoRoot,
    cleanup: opts.cleanup ?? "auto",
  };
}

/**
 * Summarize the work a track performed inside its worktree relative to the
 * base ref. Returns `null` when the worktree no longer exists.
 */
export function summarizeWorktree(handle: WorktreeHandle): WorktreeSummary | null {
  if (!existsSync(handle.path)) return null;

  const headSha = tryGit(["rev-parse", "HEAD"], handle.path);
  const range = `${handle.baseRef}..HEAD`;

  const logRaw = tryGit(
    ["log", "--pretty=format:%H%x09%s", `${handle.baseRef}..HEAD`],
    handle.path,
  );
  const commits = (logRaw ?? "")
    .split("\n")
    .filter(Boolean)
    .map((line) => {
      const [sha, ...rest] = line.split("\t");
      return { sha: sha.slice(0, 12), subject: rest.join("\t") };
    });

  const diffstat = tryGit(["diff", "--stat", range], handle.path) ?? "";
  const shortstat = tryGit(["diff", "--shortstat", range], handle.path) ?? "";

  // Parse `git diff --shortstat`: " 3 files changed, 42 insertions(+), 11 deletions(-)"
  const m = shortstat.match(/(\d+)\s+files? changed(?:,\s+(\d+)\s+insertions?\(\+\))?(?:,\s+(\d+)\s+deletions?\(-\))?/);
  const filesChanged = m ? Number.parseInt(m[1], 10) : 0;
  const insertions   = m && m[2] ? Number.parseInt(m[2], 10) : 0;
  const deletions    = m && m[3] ? Number.parseInt(m[3], 10) : 0;

  return { filesChanged, insertions, deletions, commits, headSha, diffstat };
}

/**
 * Apply the cleanup policy. Returns a short human-readable description of
 * what happened so the orchestrator can include it in the join report.
 */
export function applyCleanup(
  handle: WorktreeHandle,
  summary: WorktreeSummary | null,
  exitCode: number,
): { removed: boolean; branchKept: boolean; note: string } {
  const hasCommits = (summary?.commits.length ?? 0) > 0;
  const policy = handle.cleanup;

  let shouldRemove: boolean;
  switch (policy) {
    case "always":     shouldRemove = true; break;
    case "never":      shouldRemove = false; break;
    case "on-success": shouldRemove = exitCode === 0; break;
    case "auto":
    default:           shouldRemove = !hasCommits; break;
  }

  if (!shouldRemove) {
    return {
      removed: false,
      branchKept: true,
      note: hasCommits
        ? `kept worktree (${summary!.commits.length} commit${summary!.commits.length === 1 ? "" : "s"} on ${handle.branch})`
        : `kept worktree (policy=${policy})`,
    };
  }

  // Remove worktree. `--force` is required when the working tree has untracked
  // or modified files we don't want to ask the user about.
  tryGit(["worktree", "remove", "--force", handle.path], handle.repoRoot);

  // Best-effort: prune the empty `<repo>/.pi-flue-worktrees/<session>/` and
  // `<repo>/.pi-flue-worktrees/` directories the worktree was nested in.
  // `rmdirSync` (non-recursive) only succeeds when the directory is empty, so
  // sibling tracks that haven't been cleaned up yet keep their parent dir.
  // Bounded to dirs under `<repo>/.pi-flue-worktrees/` so we can never climb
  // out and `rmdir` something we shouldn't.
  pruneEmptyParents(handle.path, join(handle.repoRoot, ".pi-flue-worktrees"));

  // Delete the branch only if it has no commits beyond base. Anything else
  // is preserved so the user can recover the work via `git checkout <branch>`.
  let branchKept = hasCommits;
  if (!hasCommits) {
    tryGit(["branch", "-D", handle.branch], handle.repoRoot);
  }

  return {
    removed: true,
    branchKept,
    note: branchKept
      ? `removed worktree, kept branch ${handle.branch}`
      : `removed worktree + branch (no changes)`,
  };
}

/**
 * Walk up from `start`, calling rmdir on each ancestor as long as it is
 * empty AND a descendant of (or equal to) `boundary`. Stops at the first
 * non-empty dir, the boundary itself once cleaned, or any error.
 *
 * Exported for tests.
 */
export function pruneEmptyParents(start: string, boundary: string): void {
  let current = dirname(start);
  // Allow climbing up to and including the boundary dir, but never above it.
  for (let i = 0; i < 8; i++) {
    const rel = relative(boundary, current);
    if (rel.startsWith("..") || rel === "..") return;
    try {
      rmdirSync(current);
    } catch {
      return; // ENOTEMPTY, ENOENT, etc. — stop climbing.
    }
    if (current === boundary) return;
    const parent = dirname(current);
    if (parent === current) return; // safety net for filesystem root
    current = parent;
  }
}

/**
 * Format a one-line summary for inclusion in track result text.
 */
export function formatWorktreeLine(
  handle: WorktreeHandle,
  summary: WorktreeSummary | null,
  cleanup: { removed: boolean; branchKept: boolean; note: string },
): string {
  if (!summary) return `Worktree: ${handle.path} (vanished)`;
  const stats =
    summary.filesChanged > 0
      ? `${summary.filesChanged} file${summary.filesChanged === 1 ? "" : "s"} changed (+${summary.insertions} -${summary.deletions})`
      : "no changes";
  const branchTag = cleanup.branchKept ? `branch ${handle.branch}` : `branch removed`;
  const wtTag = cleanup.removed ? "worktree removed" : `worktree ${handle.path}`;
  return `Isolated: ${stats} · ${branchTag} · ${wtTag}`;
}
