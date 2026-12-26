import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as Git from "../vcs/GitVcsDriver.ts";
import { linkedAdminDir, REMOVAL_MARK, undoStoppedRemoval } from "../vcs/worktreeRemoval.ts";
import type { WorkspacePlan, WorkspaceReleaseResult } from "./AgentAssignments.ts";

export class AgentAssignmentWorktreeCleanupError extends Schema.TaggedError<AgentAssignmentWorktreeCleanupError>()(
  "AgentAssignmentWorktreeCleanupError",
  { cause: Schema.Defect() },
) {}

export class AgentAssignmentWorktreeCleanup extends Context.Service<
  AgentAssignmentWorktreeCleanup,
  {
    readonly remove: (input: {
      readonly repository: string;
      readonly workspace: WorkspacePlan;
    }) => Effect.Effect<WorkspaceReleaseResult, AgentAssignmentWorktreeCleanupError>;
  }
>()("t3/agentTeams/AgentAssignmentWorktreeCleanup") {}

const keep = (reason: string): WorkspaceReleaseResult => ({ status: "kept", reason });

const make = Effect.gen(function* () {
  const git = yield* Git.GitVcsDriver;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const gitRun = (cwd: string, args: ReadonlyArray<string>, allowNonZeroExit = false) =>
    git.execute({ operation: "AgentAssignmentWorktreeCleanup.git", cwd, args, allowNonZeroExit });

  const findFile = (target: string) =>
    fs
      .lstat(target)
      .pipe(Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(null)));
  const readMarker = Effect.fn("AgentAssignmentWorktreeCleanup.readMarker")(function* (
    file: string,
  ) {
    const stat = yield* findFile(file);
    if (stat === null) return null;
    return stat.type === "File" ? (yield* fs.readFileString(file)).trim() : "";
  });

  const commonDirectory = (cwd: string) =>
    gitRun(cwd, ["rev-parse", "--path-format=absolute", "--git-common-dir"]).pipe(
      Effect.flatMap(({ stdout }) => fs.realPath(stdout.replace(/\r?\n$/, ""))),
    );

  const checkoutAdmin = (checkout: string) =>
    linkedAdminDir(checkout).pipe(
      Effect.provideService(FileSystem.FileSystem, fs),
      Effect.provideService(Path.Path, path),
    );

  const readAdmin = Effect.fn("AgentAssignmentWorktreeCleanup.readAdmin")(function* (
    directory: string,
    workspace: WorkspacePlan,
  ) {
    const { branch, worktreePath, gitDirectory, lockReason } = workspace;
    const info = yield* findFile(directory);
    if (
      info?.type !== "Directory" ||
      path.relative(path.join(gitDirectory, "worktrees"), path.dirname(directory)) !== "" ||
      (yield* fs.realPath(directory)) !== directory
    )
      return null;
    const backlink = yield* readMarker(path.join(directory, "gitdir"));
    if (
      !backlink ||
      path.relative(path.resolve(directory, backlink), path.join(worktreePath, ".git")) !== ""
    )
      return null;
    if ((yield* readMarker(path.join(directory, "HEAD"))) !== `ref: refs/heads/${branch}`)
      return null;
    const lock = yield* readMarker(path.join(directory, "locked"));
    const marker = path.join(directory, "t3-assignment-release");
    const releaseMarker = yield* readMarker(marker);
    if (lock !== null && lock !== lockReason) return null;
    if (releaseMarker !== null && releaseMarker !== lockReason) return null;
    if (lock === null && releaseMarker === null) return null;
    return { directory, marker, lock, releaseMarker };
  });

  const readOwnedAdmin = Effect.fn("AgentAssignmentWorktreeCleanup.readOwnedAdmin")(function* (
    workspace: WorkspacePlan,
  ) {
    const { branch, worktreePath, gitDirectory } = workspace;
    const target = yield* findFile(worktreePath);
    if (target?.type !== "Directory" || (yield* fs.realPath(worktreePath)) !== worktreePath)
      return null;
    const admin = yield* checkoutAdmin(worktreePath);
    if (Option.isNone(admin)) return null;
    const owned = yield* readAdmin(admin.value, workspace);
    if (
      owned === null ||
      (yield* commonDirectory(worktreePath)) !== gitDirectory ||
      (yield* git.readCurrentBranch(worktreePath)) !== branch
    )
      return null;
    return owned;
  });

  const undoRemoval = (worktreePath: string, adminDir: string) =>
    undoStoppedRemoval(worktreePath, adminDir).pipe(
      Effect.provideService(FileSystem.FileSystem, fs),
      Effect.provideService(Path.Path, path),
    );

  const findRemovalAsides = Effect.fn("AgentAssignmentWorktreeCleanup.findRemovalAsides")(
    function* (worktreePath: string) {
      const parent = path.dirname(worktreePath);
      const entries = yield* fs
        .readDirectory(parent)
        .pipe(Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed([])));
      return entries
        .filter((name) => name.startsWith(`${path.basename(worktreePath)}.removing-`))
        .map((name) => path.join(parent, name));
    },
  );

  const recover = Effect.fn("AgentAssignmentWorktreeCleanup.recover")(function* (
    repository: string,
    workspace: WorkspacePlan,
  ) {
    const { worktreePath, gitDirectory, lockReason, baseCommit } = workspace;
    const target = yield* findFile(worktreePath);
    if (
      target !== null &&
      (target.type !== "Directory" || (yield* fs.realPath(worktreePath)) !== worktreePath)
    )
      return keep("The assignment no longer owns this checkout.");

    const entries = yield* gitRun(repository, ["worktree", "list", "--porcelain", "-z"]);
    if (entries.stdoutTruncated) return keep("Git worktree registration could not be verified.");
    const registered = entries.stdout
      .split("\0")
      .filter(
        (field) =>
          field.startsWith("worktree ") &&
          path.relative(field.slice("worktree ".length), worktreePath) === "",
      );
    const asides = yield* findRemovalAsides(worktreePath);
    if (target === null && registered.length === 0 && asides.length === 0)
      return { status: "removed" } satisfies WorkspaceReleaseResult;
    if (registered.length !== 1) return keep("Git worktree registration could not be verified.");

    const { commitSha } = yield* git.resolveCommit({
      cwd: repository,
      revision: `refs/t3/agent-worktrees/${lockReason}`,
    });
    if (commitSha !== baseCommit) return keep("The assignment no longer owns this checkout.");

    const owned = target === null ? null : yield* readOwnedAdmin(workspace);
    if (owned !== null && asides.length === 0) {
      const markPath = path.join(owned.directory, REMOVAL_MARK);
      const mark = yield* readMarker(markPath);
      if (mark !== null) {
        if (
          owned.releaseMarker === null ||
          !path.isAbsolute(mark) ||
          path.dirname(mark) !== path.dirname(worktreePath) ||
          !path.basename(mark).startsWith(`${path.basename(worktreePath)}.removing-`) ||
          (yield* findFile(mark)) !== null
        )
          return keep("The interrupted removal left files that need to be retained.");
        yield* fs.remove(markPath);
      }
      return null;
    }

    const adminRoot = path.join(gitDirectory, "worktrees");
    const children = owned === null ? yield* fs.readDirectory(adminRoot) : [];
    const candidates =
      owned === null
        ? yield* Effect.forEach(children, (name) =>
            readAdmin(path.join(adminRoot, name), workspace),
          )
        : [owned];
    const recoverable = candidates.filter((admin) => admin?.releaseMarker === lockReason);
    const [admin] = recoverable;
    if (recoverable.length !== 1 || admin == null)
      return keep("The interrupted removal could not be verified.");

    if (asides.length === 0 && target === null) {
      if (admin.lock !== null) return keep("Git still locks the missing checkout.");
      // Fail Git's status check if a folder reappeared, so it only forgets metadata here.
      yield* gitRun(repository, [
        "-c",
        "status.showUntrackedFiles=refuse",
        "worktree",
        "remove",
        "--",
        worktreePath,
      ]);
      return { status: "removed" } satisfies WorkspaceReleaseResult;
    }

    const [aside] = asides;
    const removalMark = yield* readMarker(path.join(admin.directory, REMOVAL_MARK));
    if (
      asides.length !== 1 ||
      aside === undefined ||
      aside !== removalMark ||
      (yield* findFile(aside))?.type !== "Directory" ||
      (yield* fs.realPath(aside)) !== aside
    )
      return keep("The interrupted removal left files that need to be retained.");
    if (owned === null) {
      const movedAdmin = yield* checkoutAdmin(aside);
      if (Option.isNone(movedAdmin) || movedAdmin.value !== admin.directory)
        return keep("The interrupted removal left files that need to be retained.");
    }
    if (target === null) yield* fs.rename(aside, worktreePath);
    yield* undoRemoval(worktreePath, admin.directory);
    if (target !== null && (yield* findRemovalAsides(worktreePath)).length > 0)
      return keep("The interrupted removal left files that need to be retained.");
    return null;
  });

  const inspectLocal = Effect.fn("AgentAssignmentWorktreeCleanup.inspectLocal")(function* (
    worktreePath: string,
    admin: string,
  ) {
    const blocked = [
      "index.lock",
      "rebase-merge",
      "rebase-apply",
      "MERGE_HEAD",
      "MERGE_AUTOSTASH",
      "BISECT_LOG",
      "CHERRY_PICK_HEAD",
      "REVERT_HEAD",
      "sequencer",
      "modules",
    ];
    for (const name of blocked) {
      if ((yield* findFile(path.join(admin, name))) !== null)
        return "A Git operation or submodule still uses the checkout.";
    }
    const flags = yield* gitRun(worktreePath, ["ls-files", "-v", "-z"]);
    if (flags.stdoutTruncated || flags.stdout.split("\0").some((entry) => /^[a-zS] /.test(entry))) {
      return "The checkout has tracked files whose changes Git may hide.";
    }
    const status = yield* gitRun(worktreePath, [
      "-c",
      "core.fsmonitor=false",
      "status",
      "--porcelain",
      "--untracked-files=normal",
      "--ignored=matching",
      "--ignore-submodules=none",
    ]);
    return status.stdoutTruncated || status.stdout !== ""
      ? "The checkout contains local changes or files."
      : null;
  });

  const contains = (repository: string, commit: string, checkedRef: string) =>
    gitRun(repository, ["merge-base", "--is-ancestor", commit, checkedRef], true).pipe(
      Effect.map(({ exitCode }) => exitCode === 0),
    );

  const isPublishedOrIntegrated = Effect.fn(
    "AgentAssignmentWorktreeCleanup.isPublishedOrIntegrated",
  )(function* (repository: string, workspace: WorkspacePlan, commit: string) {
    if (commit === workspace.baseCommit) return true;
    const mainBranch = yield* git.readCurrentBranch(repository);
    if (
      mainBranch !== null &&
      mainBranch !== workspace.branch &&
      (yield* contains(repository, commit, `refs/heads/${mainBranch}`))
    )
      return true;
    const remotes = yield* gitRun(repository, ["remote"]);
    if (remotes.stdoutTruncated) return false;
    for (const remoteName of remotes.stdout.trim().split("\n").filter(Boolean)) {
      const remoteBranch = yield* git
        .resolveDefaultBranchName(repository, remoteName)
        .pipe(Effect.orElseSucceed(() => null));
      const names = new Set([workspace.branch, ...(remoteBranch === null ? [] : [remoteBranch])]);
      for (const name of names) {
        const fetched = yield* git
          .fetchRefCommit({
            cwd: repository,
            remoteName,
            ref: `refs/heads/${name}`,
          })
          .pipe(Effect.option);
        if (
          Option.isSome(fetched) &&
          (yield* contains(repository, commit, fetched.value.commitSha))
        )
          return true;
      }
    }
    return false;
  });

  const remove: AgentAssignmentWorktreeCleanup["Service"]["remove"] = Effect.fn(
    "AgentAssignmentWorktreeCleanup.remove",
  )(
    function* ({ repository, workspace }) {
      const { worktreePath, gitDirectory, lockReason } = workspace;
      if ((yield* commonDirectory(repository)) !== gitDirectory)
        return keep("The registered Git repository has changed.");
      const recovery = yield* recover(repository, workspace);
      if (recovery !== null) return recovery;
      const admin = yield* readOwnedAdmin(workspace);
      if (admin === null) return keep("The assignment no longer owns this checkout.");
      const local = yield* inspectLocal(worktreePath, admin.directory);
      if (local !== null) return keep(local);
      const head = yield* git.resolveCommit({ cwd: worktreePath, revision: "HEAD" });
      if (!(yield* isPublishedOrIntegrated(repository, workspace, head.commitSha))) {
        return keep(
          "The checkout has commits whose publication or integration could not be verified.",
        );
      }

      const latest = yield* readOwnedAdmin(workspace);
      const checkedHead = yield* git.resolveCommit({ cwd: worktreePath, revision: "HEAD" });
      if (latest?.directory !== admin.directory || checkedHead.commitSha !== head.commitSha) {
        return keep("The checkout changed during verification.");
      }
      const changed = yield* inspectLocal(worktreePath, admin.directory);
      if (changed !== null) return keep(changed);
      // The marker survives unlock, so a restart can prove ownership without adopting a new checkout.
      if (latest.releaseMarker === null) {
        yield* fs.writeFileString(latest.marker, `${lockReason}\n`, { flag: "wx" });
      }
      const relock = Effect.gen(function* () {
        const restored = yield* readOwnedAdmin(workspace);
        if (restored?.directory === admin.directory && restored.lock === null) {
          yield* gitRun(repository, [
            "worktree",
            "lock",
            "--reason",
            lockReason,
            "--",
            worktreePath,
          ]);
        }
      });
      yield* Effect.gen(function* () {
        if (latest.lock !== null)
          yield* gitRun(repository, ["worktree", "unlock", "--", worktreePath]);
        yield* git.removeWorktree({ cwd: repository, path: worktreePath, force: false });
      }).pipe(
        Effect.onError(() => relock.pipe(Effect.ignore({ log: true }))),
        Effect.provideService(Git.RepositoryHooks, { _tag: "none" }),
      );
      return { status: "removed" } satisfies WorkspaceReleaseResult;
    },
    Effect.mapError((cause) => new AgentAssignmentWorktreeCleanupError({ cause })),
  );

  return AgentAssignmentWorktreeCleanup.of({ remove });
});

export const layer = Layer.effect(AgentAssignmentWorktreeCleanup, make);
