import type { AgentAssignmentId } from "@t3tools/contracts/agentAssignment";
import {
  AgentTeamManagerError,
  type AgentTeamBootstrap,
  type AgentTeamManagerRead,
  type AgentTeamManagerReadResult,
  type AgentTeamManagerWrite,
  type AgentTeamManagerWriteResult,
} from "@t3tools/contracts/agentTeamManager";
import {
  AgentTeamId,
  TeamAgentId,
  type AgentProfile,
  type TeamAgent,
} from "@t3tools/contracts/agentProfile";
import { ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import type { ModelSelection } from "@t3tools/contracts/modelSelection";
import { resolveProjectProviderInstanceEnabled } from "@t3tools/contracts/settings";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlSchema from "effect/sql/SqlSchema";

import { OrchestratorV2 } from "../orchestration-v2/Orchestrator.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as AgentAssignments from "./AgentAssignments.ts";
import { evaluateProviderCapacity } from "./AgentProviderCapacity.ts";
import * as AgentRegistry from "./AgentRegistry.ts";

export class AgentTeamManager extends Context.Service<
  AgentTeamManager,
  {
    readonly bootstrap: (
      input: AgentTeamBootstrap,
      actor: string,
    ) => Effect.Effect<{ agent: TeamAgent }, AgentTeamManagerError>;
    readonly read: (
      managerThreadId: ThreadId,
      input: AgentTeamManagerRead,
    ) => Effect.Effect<AgentTeamManagerReadResult, AgentTeamManagerError>;
    readonly write: (
      managerThreadId: ThreadId,
      input: AgentTeamManagerWrite,
    ) => Effect.Effect<AgentTeamManagerWriteResult, AgentTeamManagerError>;
  }
>()("t3/agentTeams/AgentTeamManager") {}

const denied = () =>
  new AgentTeamManagerError({
    code: "denied",
    message: "This operation requires a manager of this agent in its project.",
  });

const unavailable = () =>
  new AgentTeamManagerError({ code: "unavailable", message: "Could not access the agent team." });

const isManagerError = Schema.is(AgentTeamManagerError);
const isRegistryRejection = Schema.is(AgentRegistry.AgentRegistryRejected);
const isAssignmentRejection = Schema.is(AgentAssignments.AgentAssignmentRejected);

const mapError = (error: unknown) => {
  if (isManagerError(error)) return error;
  if (isRegistryRejection(error) || isAssignmentRejection(error)) {
    return new AgentTeamManagerError({ code: "invalid", message: error.message });
  }
  return unavailable();
};

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const registry = yield* AgentRegistry.AgentRegistry;
  const assignments = yield* AgentAssignments.AgentAssignments;
  const orchestrator = yield* OrchestratorV2;
  const providerRegistry = yield* ProviderRegistry.ProviderRegistry;
  const providerInstances = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const settings = yield* ServerSettings.ServerSettingsService;

  const findLocalThread = SqlSchema.findOneOption({
    Request: ThreadId,
    Result: Schema.Struct({
      projectId: ProjectId,
      active: Schema.Literals([0, 1]),
      agentId: Schema.NullOr(TeamAgentId),
      teamId: Schema.NullOr(AgentTeamId),
    }),
    execute: (threadId) => sql`
      SELECT thread.project_id AS "projectId", agent.id AS "agentId", team.id AS "teamId",
        (thread.archived_at IS NULL AND thread.deleted_at IS NULL) AS active
      FROM orchestration_v2_projection_threads AS thread
      JOIN projection_projects AS project ON project.project_id = thread.project_id
      LEFT JOIN team_agents AS agent ON agent.thread_id = thread.thread_id AND agent.retired_at IS NULL
      LEFT JOIN agent_teams AS team ON team.id = agent.team_id AND team.project_id = thread.project_id
      WHERE thread.thread_id = ${threadId}
        AND project.archived_at IS NULL AND project.deleted_at IS NULL
        AND json_extract(thread.payload_json, '$.linkOrigin') IS NULL
    `,
  });

  const requireProjectThread = Effect.fn("AgentTeamManager.requireProjectThread")(function* (
    threadId: ThreadId,
    projectId: ProjectId,
  ) {
    const thread = yield* findLocalThread(threadId);
    if (Option.isNone(thread) || thread.value.projectId !== projectId) return yield* denied();
  });

  const requireManager = Effect.fn("AgentTeamManager.requireManager")(function* (
    managerThreadId: ThreadId,
    tool: "t3_agent_team_read" | "t3_agent_team_write",
  ) {
    const thread = Option.getOrUndefined(yield* findLocalThread(managerThreadId));
    if (thread?.active !== 1 || thread.agentId === null || thread.teamId === null)
      return yield* denied();
    const grants = yield* registry.getThreadToolGrants(managerThreadId);
    if (!grants?.nativeTools.includes(tool)) return yield* denied();
    return { agentId: thread.agentId, teamId: thread.teamId, projectId: thread.projectId };
  });

  const requireAgent = Effect.fn("AgentTeamManager.requireAgent")(function* (
    manager: Effect.Success<ReturnType<typeof requireManager>>,
    agentId: TeamAgentId,
    selfReadable = false,
  ) {
    const agent = Option.getOrUndefined(yield* registry.getAgent(agentId));
    if (
      agent === undefined ||
      agent.retiredAt !== null ||
      agent.teamId !== manager.teamId ||
      (agent.managerId !== manager.agentId && !(selfReadable && agent.id === manager.agentId))
    ) {
      return yield* denied();
    }
    return agent;
  });

  const requireAssignmentAccess = Effect.fn("AgentTeamManager.requireAssignmentAccess")(function* (
    manager: Effect.Success<ReturnType<typeof requireManager>>,
    assignmentId: AgentAssignmentId,
  ) {
    const assignment = Option.getOrUndefined(yield* assignments.getAssignment(assignmentId));
    if (assignment === undefined) return yield* denied();
    yield* requireAgent(manager, assignment.agentId);
    yield* requireProjectThread(assignment.threadId, manager.projectId);
    return assignment;
  });

  const capacityForSelection = Effect.fn("AgentTeamManager.capacityForSelection")(function* (
    projectId: ProjectId,
    selection: ModelSelection,
  ) {
    const enabledForProject = resolveProjectProviderInstanceEnabled(
      yield* settings.getSettings,
      projectId,
      selection.instanceId,
    );
    return evaluateProviderCapacity({
      selection,
      enabledForProject,
      providers: yield* providerRegistry.getProviders,
      instances: yield* providerInstances.listInstances,
      now: yield* Clock.currentTimeMillis,
    });
  });

  const requireInheritedGrants = Effect.fn("AgentTeamManager.requireInheritedGrants")(function* (
    managerThreadId: ThreadId,
    profile: AgentProfile,
  ) {
    const grants = yield* registry.getThreadToolGrants(managerThreadId);
    if (
      grants === undefined ||
      profile.nativeTools.some((name) => !grants.nativeTools.includes(name)) ||
      profile.teamMcpServers.some((name) => !grants.teamMcpServers.includes(name))
    ) {
      return yield* new AgentTeamManagerError({
        code: "denied",
        message: "A manager can grant only the native tools and MCP servers in its own profile.",
      });
    }
  });

  const bootstrap = Effect.fn("AgentTeamManager.bootstrap")(
    function* ({ team, root, threadId }: AgentTeamBootstrap, actor: string) {
      yield* requireProjectThread(threadId, team.projectId);
      yield* registry.createTeam(team);
      const agent = yield* registry.createAgent(
        { ...root, teamId: team.id, managerId: null },
        actor,
      );
      return { agent: yield* registry.adoptThread(agent.id, threadId) };
    },
    sql.withTransaction,
    Effect.mapError(mapError),
  );

  const read = Effect.fn("AgentTeamManager.read")(
    function* (managerThreadId: ThreadId, input: AgentTeamManagerRead) {
      const manager = yield* requireManager(managerThreadId, "t3_agent_team_read");
      if (input.action === "assignment") {
        const admission = Option.getOrUndefined(
          yield* assignments.getAdmission(input.assignmentId),
        );
        if (admission?.waitCapacity != null) {
          const assignment = Option.getOrUndefined(
            yield* assignments.getAssignment(input.assignmentId),
          );
          if (
            assignment === undefined ||
            (assignment.runId === null && assignment.settledAt === null)
          ) {
            yield* requireAgent(manager, admission.agentId);
            return { admission };
          }
        }
        const assignment = yield* requireAssignmentAccess(manager, input.assignmentId);
        const pendingSuspension = Option.getOrUndefined(
          yield* assignments.getPendingSuspension(input.assignmentId),
        );
        return { assignment, ...(pendingSuspension ? { pendingSuspension } : {}) };
      }
      if (input.action === "candidate") {
        const assignment = yield* requireAssignmentAccess(manager, input.assignmentId);
        const candidate = Option.getOrNull(
          yield* assignments.getCandidate(assignment.taskId, input.revision ?? null),
        );
        return { candidate: candidate?.assignmentId === assignment.id ? candidate : null };
      }
      const agent = yield* requireAgent(manager, input.agentId, true);
      const revision = yield* registry.getRevision({
        agentId: agent.id,
        revision:
          (input.action === "profile" ? input.revision : undefined) ?? agent.currentRevision,
      });
      if (Option.isNone(revision)) return yield* denied();
      if (input.action === "provider_capacity") {
        return {
          capacity: yield* capacityForSelection(
            manager.projectId,
            revision.value.profile.modelSelection,
          ),
        };
      }
      return { agent, revision: revision.value };
    },
    NodeSqliteClient.readOnly,
    Effect.mapError(mapError),
  );

  const prepareWrite = Effect.fn("AgentTeamManager.prepareWrite")(
    function* (managerThreadId: ThreadId, input: AgentTeamManagerWrite) {
      const manager = yield* requireManager(managerThreadId, "t3_agent_team_write");
      const actor = `agent:${manager.agentId}`;
      if (input.action === "create_agent") {
        yield* requireInheritedGrants(managerThreadId, input.agent.profile);
        return {
          agent: yield* registry.createAgent(
            { ...input.agent, teamId: manager.teamId, managerId: manager.agentId },
            actor,
          ),
        };
      }
      if (input.action === "request_suspension" || input.action === "withdraw_suspension") {
        yield* requireAssignmentAccess(manager, input.assignmentId);
        const id = input.suspensionId;
        const assignmentId = input.assignmentId;
        const suspension =
          input.action === "request_suspension"
            ? yield* assignments.requestSuspension({
                id,
                assignmentId,
                runId: input.runId,
                reason: "manual",
                requestedBy: actor,
              })
            : yield* assignments.withdrawManualSuspension({ id, assignmentId, actor });
        return { suspension };
      }
      if (input.action === "publish_candidate") {
        yield* requireAssignmentAccess(manager, input.assignmentId);
        return { candidate: yield* assignments.publishCandidate(input, actor) };
      }
      if (input.action === "record_candidate_attestation") {
        yield* requireAssignmentAccess(manager, input.assignmentId);
        yield* requireAssignmentAccess(manager, input.evidenceAssignmentId);
        return { attestation: yield* assignments.recordCandidateAttestation(input) };
      }
      if (input.action === "cancel_admission") {
        const admission = Option.getOrUndefined(
          yield* assignments.getAdmission(input.assignmentId),
        );
        if (admission === undefined) return yield* denied();
        yield* requireAgent(manager, admission.agentId);
        return { admission: yield* assignments.cancelAdmission(input.assignmentId) };
      }
      const agent = yield* requireAgent(manager, input.agentId);
      switch (input.action) {
        case "revise_profile":
          yield* requireInheritedGrants(managerThreadId, input.profile);
          return { revision: yield* registry.reviseProfile(input, actor) };
        case "adopt_thread":
          yield* requireProjectThread(input.threadId, manager.projectId);
          return { agent: yield* registry.adoptThread(agent.id, input.threadId) };
        case "release_thread":
          return { agent: yield* registry.releaseThread(agent.id, input.threadId) };
        case "assign": {
          yield* assignments.createTask({ ...input.task, teamId: manager.teamId });
          const claim = {
            id: input.assignmentId,
            taskId: input.task.id,
            agentId: agent.id,
            assignedBy: actor,
          };
          const existing = Option.isSome(yield* assignments.getAssignment(claim.id))
            ? yield* assignments.claim(claim)
            : undefined;
          const threadId = existing?.threadId ?? agent.threadId;
          if (threadId === null) return yield* denied();
          yield* requireProjectThread(threadId, manager.projectId);
          if (existing && (existing.runId !== null || existing.settledAt !== null))
            return { assignment: existing };
          const revision = yield* registry.getRevision({
            agentId: agent.id,
            revision: existing?.profileRevision ?? agent.currentRevision,
          });
          if (Option.isNone(revision)) return yield* denied();
          yield* requireInheritedGrants(managerThreadId, revision.value.profile);
          const capacity = yield* capacityForSelection(
            manager.projectId,
            revision.value.profile.modelSelection,
          );
          const priority = input.priority ?? "ordinary";
          const usesReserve =
            capacity.band === "reserved" &&
            (priority === "review" ||
              priority === "qa" ||
              (priority === "unblock" && (yield* assignments.unblocksTask(claim.taskId))));
          const waitCapacity = capacity.band === "ordinary" || usesReserve ? null : capacity;
          const admission = yield* assignments.recordAdmission(
            { ...claim, priority },
            waitCapacity,
          );
          if (admission.cancelledAt !== null || admission.waitCapacity !== null) {
            return { admission };
          }
          return { assignment: existing ?? (yield* assignments.claim(claim)) };
        }
      }
    },
    sql.withTransaction,
    Effect.mapError(mapError),
  );

  const write = Effect.fn("AgentTeamManager.write")(function* (
    managerThreadId: ThreadId,
    input: AgentTeamManagerWrite,
  ) {
    const result = yield* prepareWrite(managerThreadId, input);
    if (
      !("assignment" in result) ||
      result.assignment.runId !== null ||
      result.assignment.settledAt !== null
    )
      return result;
    // The durable claim survives a failed launch; Git and dispatch run outside the SQL transaction.
    yield* orchestrator.launchAgentAssignment(result.assignment.id).pipe(
      Effect.tapError((cause) =>
        Effect.logWarning("Could not launch an agent team assignment", cause),
      ),
      Effect.mapError(
        () =>
          new AgentTeamManagerError({
            code: "unavailable",
            message: "The assignment is reserved. Retry the same assignment ID to launch it.",
          }),
      ),
    );
    const launched = yield* assignments
      .getAssignment(result.assignment.id)
      .pipe(Effect.mapError(mapError));
    if (Option.isNone(launched)) return yield* unavailable();
    return { assignment: launched.value };
  });

  return AgentTeamManager.of({ bootstrap, read, write });
});

export const layer = Layer.effect(AgentTeamManager, make);
