import type { AgentAssignmentId } from "@t3tools/contracts/agentAssignment";
import { isNetworkPath, isSameOrInsideProjectPath } from "@t3tools/shared/path";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as PendingSettleScripts from "../orchestration-v2/PendingSettleScripts.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import { findWorktreeThreadIds } from "../workspace/TaskFolders.ts";
import { withWorkspaceLease } from "../workspace/workspaceLease.ts";
import * as Assignments from "./AgentAssignments.ts";
import * as WorktreeCleanup from "./AgentAssignmentWorktreeCleanup.ts";

export class WorkspaceReleaseError extends Schema.TaggedError<WorkspaceReleaseError>()(
  "WorkspaceReleaseError",
  { cause: Schema.Defect() },
) {}

export class AgentAssignmentWorkspaceRelease extends Context.Service<
  AgentAssignmentWorkspaceRelease,
  {
    readonly release: (
      id: AgentAssignmentId,
    ) => Effect.Effect<Assignments.WorkspaceReleaseResult | null, WorkspaceReleaseError>;
  }
>()("t3/agentTeams/AgentAssignmentWorkspaceRelease") {}

const make = Effect.gen(function* () {
  const assignments = yield* Assignments.AgentAssignments;
  const cleanup = yield* WorktreeCleanup.AgentAssignmentWorktreeCleanup;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const outbox = yield* EffectOutbox.EffectOutboxV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const projects = yield* ProjectStore.ProjectStoreV2;
  const pendingSettleScripts = yield* PendingSettleScripts.PendingSettleScripts;
  const sessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const terminals = yield* TerminalManager.TerminalManager;
  const fs = yield* FileSystem.FileSystem;

  const occupies = (root: string, target: string) => {
    if (isSameOrInsideProjectPath(root, target)) return Effect.succeed(true);
    if (isNetworkPath(target)) return Effect.succeed(false);
    return fs.realPath(target).pipe(
      Effect.map((canonical) => isSameOrInsideProjectPath(root, canonical)),
      Effect.catchReason("PlatformError", "NotFound", () => Effect.succeed(false)),
    );
  };

  const release = Effect.fn("AgentAssignmentWorkspaceRelease.release")(
    function* (id: AgentAssignmentId) {
      const state = yield* assignments.getWorkspaceRelease(id);
      if (state === null || state.result?.status === "removed") return state?.result ?? null;
      const { threadId, workspace, repository } = state;
      const root = workspace.worktreePath;
      const keep = (reason: string) =>
        assignments.recordWorkspaceRelease(id, { status: "kept", reason });
      if (pendingSettleScripts.has(threadId))
        return yield* keep("A settle script still uses the checkout.");
      if (yield* sessions.workspaceInUse((cwd) => occupies(root, cwd)))
        return yield* keep("A provider session still uses the checkout.");
      const detached = yield* Effect.result(orchestrator.detachReleasedAgentWorkspace(id));
      if (detached._tag === "Failure")
        return yield* keep("The agent thread could not leave its checkout.");
      if (detached.success !== null) {
        const effects = yield* outbox.listByCommandId(detached.success);
        const detachmentsSettled = yield* Effect.forEach(
          effects.filter((effect) => effect.request.type === "provider-session.detach"),
          (effect) =>
            outbox
              .awaitSettled(effect.id)
              .pipe(
                Effect.andThen(outbox.get(effect.id)),
                Effect.map(Option.exists((settled) => settled.status === "succeeded")),
              ),
        ).pipe(Effect.timeoutOption("5 seconds"));
        if (!Option.exists(detachmentsSettled, (statuses) => statuses.every(Boolean)))
          return yield* keep("A provider session could not leave the checkout.");
      }

      return yield* withWorkspaceLease(
        root,
        Effect.gen(function* () {
          const current = yield* assignments.getWorkspaceRelease(id);
          if (current?.result?.status === "removed") return current.result;
          if (
            pendingSettleScripts.has(threadId) ||
            (yield* pendingSettleScripts.isPersisted(threadId))
          ) {
            return yield* keep("A settle script still uses the checkout.");
          }
          if (yield* orchestrator.hasUnsettledCheckpointCapture(threadId)) {
            return yield* keep("A checkpoint is being saved.");
          }
          const bindings = yield* projections.getThreadWorktreePaths({ includeArchived: true });
          const users = yield* findWorktreeThreadIds(bindings, root).pipe(
            Effect.provideService(FileSystem.FileSystem, fs),
          );
          if (users.length > 0) {
            return yield* keep("A thread still uses the checkout.");
          }
          for (const project of yield* projects.listShells()) {
            for (const folder of [
              project.workspaceRoot,
              ...(project.trackedFolders ?? []).map(({ path }) => path),
            ]) {
              if (yield* occupies(root, folder))
                return yield* keep("A project still uses the checkout.");
            }
          }
          for (const terminal of yield* terminals.listMetadata) {
            if (terminal.status !== "starting" && terminal.status !== "running") continue;
            if (
              (yield* occupies(root, terminal.cwd)) ||
              (terminal.worktreePath !== null && (yield* occupies(root, terminal.worktreePath)))
            )
              return yield* keep("A terminal still uses the checkout.");
          }

          if (yield* sessions.workspaceInUse((cwd) => occupies(root, cwd))) {
            return yield* keep("A provider session still uses the checkout.");
          }
          const removal = yield* Effect.result(cleanup.remove({ repository, workspace }));
          return removal._tag === "Success"
            ? yield* assignments.recordWorkspaceRelease(id, removal.success)
            : yield* keep("Git could not safely remove the checkout.");
        }),
      );
    },
    Effect.mapError((cause) => new WorkspaceReleaseError({ cause })),
  );

  return AgentAssignmentWorkspaceRelease.of({ release });
});

export const layer = Layer.effect(AgentAssignmentWorkspaceRelease, make);
