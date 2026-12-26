import {
  AGENT_ASSIGNMENT_BRANCH_PREFIX,
  type AgentAssignmentId,
} from "@t3tools/contracts/agentAssignment";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Hex from "effect/encoding/Hex";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as Git from "../vcs/GitVcsDriver.ts";
import { isFilesystemRoot, resolveWorktreesDirectory } from "../worktreesDirectory.ts";
import { withWorkspaceLease } from "../workspace/workspaceLease.ts";
import * as Assignments from "./AgentAssignments.ts";

export class AgentAssignmentWorkspaceError extends Schema.TaggedError<AgentAssignmentWorkspaceError>()(
  "AgentAssignmentWorkspaceError",
  { message: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {}
const isWorkspaceError = Schema.is(AgentAssignmentWorkspaceError);

type Preparation = Effect.Success<
  ReturnType<Assignments.AgentAssignments["Service"]["getWorkspacePreparation"]>
>;
type Plan = Assignments.WorkspacePlan;
const ownershipRef = (plan: Plan) => `refs/t3/agent-worktrees/${plan.lockReason}`;

export class AgentAssignmentWorktrees extends Context.Service<
  AgentAssignmentWorktrees,
  {
    readonly prepare: (
      preparation: Preparation,
    ) => Effect.Effect<Plan | null, AgentAssignmentWorkspaceError>;
    readonly verify: (workspace: Plan) => Effect.Effect<void, AgentAssignmentWorkspaceError>;
  }
>()("t3/agentTeams/AgentAssignmentWorktrees") {}

const make = Effect.gen(function* () {
  const assignments = yield* Assignments.AgentAssignments;
  const git = yield* Git.GitVcsDriver;
  const settings = yield* ServerSettings.ServerSettingsService;
  const config = yield* ServerConfig.ServerConfig;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const home = yield* HostProcess.HomeDirectory;
  const digest = yield* Digest.Digest;
  const random = yield* SecureRandom.SecureRandom;

  const gitRead = (cwd: string, args: ReadonlyArray<string>) =>
    git.execute({ operation: "AgentAssignmentWorktrees.read", cwd, args });

  const getGitDirectory = Effect.fn("AgentAssignmentWorktrees.getGitDirectory")(function* (
    cwd: string,
  ) {
    const root = yield* gitRead(cwd, ["rev-parse", "--show-toplevel"]);
    if (root.stdoutTruncated || path.relative(root.stdout.replace(/\r?\n$/, ""), cwd) !== "") {
      return yield* new AgentAssignmentWorkspaceError({
        message: "Expected the root of a Git checkout.",
      });
    }
    const common = yield* gitRead(cwd, ["rev-parse", "--path-format=absolute", "--git-common-dir"]);
    return yield* fs.realPath(common.stdout.replace(/\r?\n$/, ""));
  });

  const verify = Effect.fn("AgentAssignmentWorktrees.verify")(
    function* (workspace: Plan) {
      const { worktreePath, gitDirectory, branch, lockReason } = workspace;
      const owned = yield* fs.lstat(worktreePath);
      if (
        owned.type !== "Directory" ||
        (yield* fs.realPath(worktreePath)) !== worktreePath ||
        (yield* getGitDirectory(worktreePath)) !== gitDirectory ||
        (yield* git.readCurrentBranch(worktreePath)) !== branch ||
        (yield* git.listWorktreePaths(
          worktreePath,
          (registered) => path.relative(registered, worktreePath) === "",
        )).length !== 1
      ) {
        return yield* new AgentAssignmentWorkspaceError({
          message: "The assignment checkout points to a different repository.",
        });
      }
      const registrations = yield* gitRead(worktreePath, ["worktree", "list", "--porcelain", "-z"]);
      if (
        registrations.stdoutTruncated ||
        !registrations.stdout.split("\0\0").some((record) => {
          const [header, ...fields] = record.split("\0");
          const location = header?.slice("worktree ".length);
          return (
            header?.startsWith("worktree ") &&
            location !== undefined &&
            path.isAbsolute(location) &&
            path.relative(location, worktreePath) === "" &&
            fields.includes(`branch refs/heads/${branch}`) &&
            fields.includes(`locked ${lockReason}`)
          );
        })
      ) {
        return yield* new AgentAssignmentWorkspaceError({
          message: "Git does not identify this checkout as belonging to the assignment.",
        });
      }
    },
    Effect.mapError(
      (cause) =>
        new AgentAssignmentWorkspaceError({
          message: "Could not verify the assignment checkout.",
          cause,
        }),
    ),
  );

  const planWorkspace = Effect.fn("AgentAssignmentWorktrees.planWorkspace")(function* (
    id: AgentAssignmentId,
    repository: string,
    gitDirectory: string,
    previousPath: Plan["previousPath"],
  ) {
    const location = resolveWorktreesDirectory(
      (yield* settings.getSettings).worktreesDirectory,
      config.worktreesDir,
      path,
      home,
    );
    if (location === null) {
      return yield* new AgentAssignmentWorkspaceError({
        message: "The worktree directory is invalid.",
      });
    }
    yield* fs.makeDirectory(location, { recursive: true });
    const realLocation = yield* fs.realPath(location);
    if (isFilesystemRoot(realLocation, path)) {
      return yield* new AgentAssignmentWorkspaceError({
        message: "The worktree directory resolves to a filesystem root.",
      });
    }
    const folder = path.join(realLocation, "agent-assignments");
    yield* fs.makeDirectory(folder, { recursive: true });
    if ((yield* fs.realPath(folder)) !== folder) {
      return yield* new AgentAssignmentWorkspaceError({
        message: "The agent worktree directory has been redirected.",
      });
    }
    const key = Hex.encode(yield* digest.digest(Digest.sha256, new TextEncoder().encode(id)));
    const { commitSha } = yield* git.resolveCommit({ cwd: repository, revision: "HEAD" });
    const token = yield* random.uuidV4();
    return {
      worktreePath: path.join(folder, `${key.slice(0, 16)}-${token}`),
      previousPath,
      gitDirectory,
      branch: `${AGENT_ASSIGNMENT_BRANCH_PREFIX}${key}`,
      baseCommit: commitSha,
      lockReason: `t3-assignment-${token}`,
    } satisfies Plan;
  });

  const reserveBranch = Effect.fn("AgentAssignmentWorktrees.reserveBranch")(function* (
    repository: string,
    workspace: Plan,
  ) {
    const branch = `refs/heads/${workspace.branch}`;
    const owner = ownershipRef(workspace);
    const checked = yield* git.execute({
      operation: "AgentAssignmentWorktrees.findReservedBranch",
      cwd: repository,
      args: ["show-ref", "--verify", "--quiet", owner],
      allowNonZeroExit: true,
    });
    if (checked.exitCode === 1 && checked.stderr === "") {
      // Git creates both refs atomically. A surviving branch is recoverable only with its owner ref.
      yield* git
        .execute({
          operation: "AgentAssignmentWorktrees.reserveBranch",
          cwd: repository,
          args: ["update-ref", "--stdin"],
          stdin: `create ${branch} ${workspace.baseCommit}\ncreate ${owner} ${workspace.baseCommit}\n`,
        })
        .pipe(Effect.provideService(Git.RepositoryHooks, { _tag: "none" }));
      return;
    }
    if (checked.exitCode !== 0) {
      return yield* new AgentAssignmentWorkspaceError({
        message: "Could not read the reserved branch.",
      });
    }
    const revision = yield* git.resolveCommit({ cwd: repository, revision: branch });
    const ownership = yield* git.resolveCommit({ cwd: repository, revision: owner });
    if (
      revision.commitSha !== workspace.baseCommit ||
      ownership.commitSha !== workspace.baseCommit
    ) {
      return yield* new AgentAssignmentWorkspaceError({
        message: "The reserved branch has changed.",
      });
    }
  });

  const prepare = Effect.fn("AgentAssignmentWorktrees.prepare")(
    function* (preparation: Preparation) {
      if (preparation.writeRepository === null) return null;
      const { assignment, threadWorkspace } = preparation;
      const repository = yield* fs.realPath(preparation.writeRepository);
      const gitDirectory = yield* getGitDirectory(repository);
      const workspace =
        preparation.workspacePlan ??
        (yield* planWorkspace(assignment.id, repository, gitDirectory, threadWorkspace));
      const { worktreePath, previousPath, baseCommit } = workspace;
      if (preparation.resumeFrom !== null) {
        if (
          workspace.gitDirectory !== gitDirectory ||
          threadWorkspace !== worktreePath ||
          preparation.resumeFrom.checkpoint.worktreePath !== worktreePath
        ) {
          return yield* new AgentAssignmentWorkspaceError({
            message: "The assignment no longer owns its checkpoint checkout.",
          });
        }
        yield* withWorkspaceLease(worktreePath, verify(workspace));
        return workspace;
      }
      if (
        workspace.gitDirectory !== gitDirectory ||
        (threadWorkspace !== previousPath && threadWorkspace !== worktreePath)
      ) {
        return yield* new AgentAssignmentWorkspaceError({
          message: "The assignment repository or the thread workspace has changed.",
        });
      }

      return yield* withWorkspaceLease(
        worktreePath,
        Effect.gen(function* () {
          yield* assignments.reserveWorkspace(assignment.id, workspace);
          const present = yield* fs.lstat(worktreePath).pipe(
            Effect.as(true),
            Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(false)),
          );
          if (!present) {
            if ((yield* fs.realPath(path.dirname(worktreePath))) !== path.dirname(worktreePath)) {
              return yield* new AgentAssignmentWorkspaceError({
                message: "The assignment worktree directory has been redirected.",
              });
            }
            yield* reserveBranch(repository, workspace);
            yield* git
              .createWorktree(
                {
                  cwd: repository,
                  refName: workspace.branch,
                  path: worktreePath,
                },
                {
                  refreshIndexBeforeReturning: true,
                  retainedLockReason: workspace.lockReason,
                },
              )
              .pipe(Effect.provideService(Git.RepositoryHooks, { _tag: "none" }));
          }
          yield* verify(workspace);
          const head = yield* git.resolveCommit({ cwd: worktreePath, revision: "HEAD" });
          const status = yield* gitRead(worktreePath, [
            "-c",
            "core.fsmonitor=false",
            "status",
            "--porcelain",
            "--untracked-files=normal",
          ]);
          if (head.commitSha !== baseCommit || status.stdout !== "" || status.stdoutTruncated) {
            return yield* new AgentAssignmentWorkspaceError({
              message: "The assignment checkout is incomplete or already contains changes.",
            });
          }
          return workspace;
        }),
      );
    },
    Effect.mapError((cause) =>
      isWorkspaceError(cause)
        ? cause
        : new AgentAssignmentWorkspaceError({
            message: "Could not prepare the assignment worktree.",
            cause,
          }),
    ),
  );

  return AgentAssignmentWorktrees.of({ prepare, verify });
});

export const layer = Layer.effect(AgentAssignmentWorktrees, make);
