import type {
  AgentAssignmentSuspension,
  AgentSuspensionCheckpoint,
} from "@t3tools/contracts/agentAssignment";
import { CheckpointRef, CommandId } from "@t3tools/contracts/baseSchemas";
import type {
  OrchestrationV2AppThread,
  OrchestrationV2Run,
} from "@t3tools/contracts/orchestrationV2";
import { isNetworkPath, isSameOrInsideProjectPath } from "@t3tools/shared/path";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Base64Url from "effect/encoding/Base64Url";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as PendingSettleScripts from "../orchestration-v2/PendingSettleScripts.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import { withWorkspaceLease } from "../workspace/workspaceLease.ts";
import * as AgentAssignments from "./AgentAssignments.ts";

export class AgentAssignmentSuspensions extends Context.Service<
  AgentAssignmentSuspensions,
  {
    readonly withResumeCheckout: <A, E, R>(
      checkpoint: AgentSuspensionCheckpoint,
      thread: OrchestrationV2AppThread,
      proceed: (valid: boolean) => Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
    readonly advance: (
      request: AgentAssignmentSuspension,
      thread: OrchestrationV2AppThread,
      run: OrchestrationV2Run,
    ) => Effect.Effect<
      void,
      AgentAssignments.AgentAssignmentRejected | AgentAssignments.AgentAssignmentStorageError
    >;
  }
>()("t3/agentTeams/AgentAssignmentSuspensions") {}

const make = Effect.gen(function* () {
  const assignments = yield* AgentAssignments.AgentAssignments;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projects = yield* ProjectStore.ProjectStoreV2;
  const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const terminals = yield* TerminalManager.TerminalManager;
  const settleScripts = yield* PendingSettleScripts.PendingSettleScripts;
  const checkpoints = yield* CheckpointStore.CheckpointStore;
  const fs = yield* FileSystem.FileSystem;
  const git = yield* GitVcsDriver.GitVcsDriver;

  const occupies = (root: string, target: string) => {
    if (isSameOrInsideProjectPath(root, target)) return Effect.succeed(true);
    if (isNetworkPath(target)) return Effect.succeed(false);
    return fs.realPath(target).pipe(
      Effect.map((canonical) => isSameOrInsideProjectPath(root, canonical)),
      Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(false)),
    );
  };

  const workspaceInUse = Effect.fn("AgentAssignmentSuspensions.workspaceInUse")(function* (
    threadId: OrchestrationV2AppThread["id"],
    root: string,
  ) {
    if (settleScripts.has(threadId) || (yield* settleScripts.isPersisted(threadId))) return true;
    if (yield* sessions.workspaceInUse((cwd) => occupies(root, cwd))) return true;
    for (const terminal of yield* terminals.listMetadata) {
      if (terminal.status !== "starting" && terminal.status !== "running") continue;
      if (
        (yield* occupies(root, terminal.cwd)) ||
        (terminal.worktreePath !== null && (yield* occupies(root, terminal.worktreePath)))
      )
        return true;
    }
    return false;
  });

  const withResumeCheckout: AgentAssignmentSuspensions["Service"]["withResumeCheckout"] = Effect.fn(
    "AgentAssignmentSuspensions.withResumeCheckout",
  )(function* (checkpoint, thread, proceed) {
    const project = yield* projects
      .getShell(thread.projectId)
      .pipe(Effect.option, Effect.map(Option.flatten));
    if (
      Option.isNone(project) ||
      (thread.worktreePath ?? project.value.workspaceRoot) !== checkpoint.worktreePath
    )
      return yield* proceed(false);
    const root = yield* fs.realPath(checkpoint.worktreePath).pipe(Effect.option);
    if (Option.isNone(root)) return yield* proceed(false);
    return yield* withWorkspaceLease(
      root.value,
      Effect.gen(function* () {
        const valid = yield* Effect.gen(function* () {
          if (yield* workspaceInUse(thread.id, root.value)) return false;
          if (
            !(yield* checkpoints.hasCheckpointRef({
              cwd: root.value,
              checkpointRef: checkpoint.ref,
            }))
          )
            return false;
          const rootAtGit = yield* git.execute({
            cwd: root.value,
            operation: "AgentAssignmentSuspensions.verifyCheckout",
            args: ["rev-parse", "--show-toplevel"],
          });
          if (
            rootAtGit.stdoutTruncated ||
            (yield* fs.realPath(rootAtGit.stdout.trim())) !== root.value
          )
            return false;
          const base = yield* git.resolveCommit({
            cwd: root.value,
            revision: `${checkpoint.ref}^1`,
          });
          const head = yield* git.resolveCommit({ cwd: root.value, revision: "HEAD" });
          return base.commitSha === head.commitSha;
        }).pipe(Effect.orElseSucceed(() => false));
        return yield* proceed(valid);
      }),
    );
  });

  const advance: AgentAssignmentSuspensions["Service"]["advance"] = Effect.fn(
    "AgentAssignmentSuspensions.advance",
  )(function* (request, thread, run) {
    const block = (reason: string) =>
      assignments
        .advanceSuspension(request.id, {
          action: "block",
          reason,
        })
        .pipe(Effect.asVoid);
    const markStop = assignments.advanceSuspension(request.id, { action: "stop" });
    const target = { threadId: thread.id, runId: run.id };
    const reason = "Suspending an agent assignment to save its checkpoint.";
    if (!ThreadManagement.isTerminalRunStatus(run.status)) {
      const now = DateTime.toEpochMillis(yield* DateTime.now);
      if (now < Date.parse(request.checkpointDeadlineAt)) {
        if (run.status === "running") {
          yield* orchestrator
            .requestAgentAssignmentCheckpoint({
              ...target,
              suspensionId: request.id,
              modelSelection: run.modelSelection,
            })
            .pipe(Effect.ignore);
        }
        return;
      }
      if (!(yield* markStop)) return;
      const stopped = yield* Effect.result(
        threads.interruptThread({
          ...target,
          projectId: thread.projectId,
          commandId: CommandId.make(`server:agent-assignment-stop:${request.id}`),
          reason,
        }),
      );
      if (stopped._tag === "Failure")
        return yield* block("T3 could not interrupt the assigned run.");
      if (request.stopRequestedAt != null && now - Date.parse(request.stopRequestedAt) >= 10_000) {
        const forced = yield* Effect.result(threads.forceStopThread(target));
        if (forced._tag === "Failure")
          return yield* block("T3 could not verify the provider stop.");
      }
      return yield* block("Waiting for the assigned run to stop.");
    }

    if (!(yield* markStop)) return;
    if (run.status === "rolled_back") return yield* block("The assigned run was rolled back.");
    const assignment = Option.getOrUndefined(
      yield* assignments.getAssignment(request.assignmentId),
    );
    const project = Option.getOrUndefined(
      yield* projects.getShell(thread.projectId).pipe(Effect.option, Effect.map(Option.flatten)),
    );
    if (
      !assignment ||
      !project ||
      thread.archivedAt !== null ||
      thread.deletedAt !== null ||
      (assignment.worktreePath !== null && assignment.worktreePath !== thread.worktreePath)
    ) {
      return yield* block("The checkout no longer matches the assigned thread.");
    }
    const cwd = thread.worktreePath ?? project.workspaceRoot;
    const root = yield* fs.realPath(cwd).pipe(Effect.option);
    if (Option.isNone(root)) return yield* block("The assigned checkout is unavailable.");
    const providerInUse = sessions.workspaceInUse((path) => occupies(root.value, path));
    if (yield* providerInUse.pipe(Effect.orElseSucceed(() => true))) {
      const retired = yield* Effect.result(threads.forceStopThread(target));
      if (
        retired._tag === "Failure" ||
        retired.success.outcome === "shared" ||
        retired.success.outcome === "releasing"
      ) {
        return yield* block("A provider session still uses the assigned checkout.");
      }
    }

    yield* withWorkspaceLease(
      root.value,
      Effect.gen(function* () {
        const verified = yield* Effect.result(
          Effect.gen(function* () {
            const { thread: current, runs } = yield* orchestrator.getThreadRecords(
              thread.id,
              ["runs"],
              { runIds: [run.id] },
            );
            if (
              current.worktreePath !== thread.worktreePath ||
              current.projectId !== thread.projectId ||
              current.archivedAt !== null ||
              current.deletedAt !== null ||
              !runs[0] ||
              !ThreadManagement.isTerminalRunStatus(runs[0].status) ||
              runs[0].status === "rolled_back"
            ) {
              return "The assigned thread or run changed before checkpoint capture.";
            }
            if (yield* orchestrator.hasUnsettledCheckpointCapture(thread.id))
              return "Waiting for T3's turn checkpoint.";
            if (yield* workspaceInUse(thread.id, root.value))
              return "A provider, terminal or settle script still uses the checkout.";
            const ref = CheckpointRef.make(
              `refs/t3/agent-suspensions/${Base64Url.encode(request.id)}`,
            );
            yield* checkpoints.captureCheckpoint({ cwd: root.value, checkpointRef: ref });
            if (!(yield* checkpoints.hasCheckpointRef({ cwd: root.value, checkpointRef: ref }))) {
              return "Git could not verify the suspension checkpoint.";
            }
            yield* assignments.advanceSuspension(request.id, {
              action: "checkpoint",
              checkpoint: {
                ref,
                worktreePath: cwd,
                capturedAt: DateTime.formatIso(yield* DateTime.now),
              },
            });
            return null;
          }),
        );
        if (verified._tag === "Failure")
          return yield* block("The checkout checkpoint could not be saved or verified.");
        if (verified.success !== null) yield* block(verified.success);
      }),
    );
  });

  return AgentAssignmentSuspensions.of({ advance, withResumeCheckout });
});

export const layer = Layer.effect(AgentAssignmentSuspensions, make);
