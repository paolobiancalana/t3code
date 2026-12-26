import {
  AgentAssignmentSuspensionId,
  type AgentAssignmentId,
  type AgentAssignmentSuspension,
  type AgentTaskDelivery,
} from "@t3tools/contracts/agentAssignment";
import {
  AgentAssignmentWaitReason,
  AgentTeamManagerError,
  type AgentAssignmentAdmission,
  type AgentProviderCapacity,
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
import { providerProfileInstructionProblem } from "@t3tools/provider-core/server/ProviderAdapter";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlSchema from "effect/sql/SqlSchema";

import { OrchestratorV2 } from "../orchestration-v2/Orchestrator.ts";
import { isTerminalRunStatus } from "../orchestration-v2/ThreadManagementService.ts";
import { supportsStrictOutputSchema } from "../orchestration-v2/runOutput.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { PullRequestService } from "../pullRequest/PullRequestService.ts";
import * as ServerSettings from "../serverSettings.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import * as AgentAssignments from "./AgentAssignments.ts";
import * as AgentAssignmentSuspensions from "./AgentAssignmentSuspensions.ts";
import { evaluateProviderCapacity, resolveAgentAlternative } from "./AgentProviderCapacity.ts";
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
    readonly startQueue: Effect.Effect<void, never, Scope.Scope>;
  }
>()("t3/agentTeams/AgentTeamManager") {}

const denied = () =>
  new AgentTeamManagerError({
    code: "denied",
    message: "This operation requires a manager of this agent in its project.",
  });

const unavailable = () =>
  new AgentTeamManagerError({ code: "unavailable", message: "Could not access the agent team." });

const integrationRefused = (message: string) =>
  new AgentTeamManagerError({ code: "invalid", message });
type IntegrateCandidate = Extract<AgentTeamManagerWrite, { action: "integrate_candidate" }>;

const isManagerError = Schema.is(AgentTeamManagerError);
const isRegistryRejection = Schema.is(AgentRegistry.AgentRegistryRejected);
const isAssignmentRejection = Schema.is(AgentAssignments.AgentAssignmentRejected);
const isWaitReason = Schema.is(AgentAssignmentWaitReason);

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
  const suspensions = yield* AgentAssignmentSuspensions.AgentAssignmentSuspensions;
  const orchestrator = yield* OrchestratorV2;
  const providerRegistry = yield* ProviderRegistry.ProviderRegistry;
  const providerInstances = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const settings = yield* ServerSettings.ServerSettingsService;
  const pullRequests = yield* PullRequestService;
  const git = yield* GitVcsDriver;
  // Keep the current revision stable through the hosted merge without holding a SQLite transaction.
  const candidateLock = yield* Semaphore.make(1);
  const queueLock = yield* Semaphore.make(1);
  const queueWakeups = yield* Queue.sliding<void>(1);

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

  const providerObservations = Effect.fn("AgentTeamManager.providerObservations")(function* (
    projectId: ProjectId,
  ) {
    const currentSettings = yield* settings.getSettings;
    const providers = yield* providerRegistry.getProviders;
    const instances = yield* providerInstances.listInstances;
    const now = yield* Clock.currentTimeMillis;
    return {
      providers,
      instances,
      capacityFor: (selection: ModelSelection) =>
        evaluateProviderCapacity({
          selection,
          enabledForProject: resolveProjectProviderInstanceEnabled(
            currentSettings,
            projectId,
            selection.instanceId,
          ),
          providers,
          instances,
          now,
        }),
    };
  });

  const evaluateCandidate = Effect.fn("AgentTeamManager.evaluateCandidate")(function* (
    observations: Effect.Success<ReturnType<typeof providerObservations>>,
    profile: AgentProfile,
    delivery: AgentTaskDelivery | null,
    requested: ModelSelection,
    options: { readonly alternative: boolean; readonly pinned: boolean },
  ) {
    const provider = observations.providers.find(
      ({ instanceId }) => instanceId === requested.instanceId,
    );
    const selection =
      options.alternative && provider ? resolveAgentAlternative(requested, provider) : requested;
    const capacity = observations.capacityFor(selection ?? requested);
    if (capacity.band !== "ordinary" && capacity.band !== "reserved") {
      return { capacity, selection: requested };
    }
    const adapter = observations.instances.find(
      ({ instanceId }) => instanceId === requested.instanceId,
    )?.orchestrationAdapter;
    const incompatibleCapacity: AgentProviderCapacity = {
      instanceId: requested.instanceId,
      model: requested.model,
      band: "unavailable",
      reason: "profile_incompatible",
    };
    const incompatible = { selection: requested, capacity: incompatibleCapacity };
    if (
      selection === undefined ||
      adapter === undefined ||
      (options.pinned && selection.model !== requested.model) ||
      providerProfileInstructionProblem(
        {
          text: AgentRegistry.renderProfileInstructions(profile),
          requirement: profile.instructionRequirement,
        },
        adapter.agentProfileInstructionChannel,
        adapter.agentProfileInstructionByteLimit,
      ) !== undefined
    )
      return incompatible;
    if (delivery !== null && !profile.nativeTools.includes("t3_submit_output")) {
      if (!supportsStrictOutputSchema(delivery.resultSchema)) return incompatible;
      const capabilities = yield* Effect.option(adapter.getCapabilities());
      if (
        Option.isNone(capabilities) ||
        capabilities.value.turns.supportsStrictOutputSchema !== true
      )
        return incompatible;
    }
    return { capacity, selection };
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
        if (admission && (admission.waitCapacity !== null || admission.waitReason != null)) {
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
        return {
          assignment,
          ...(pendingSuspension ? { pendingSuspension } : {}),
          ...(pendingSuspension?.checkpoint != null &&
          admission &&
          (admission.waitCapacity !== null || admission.waitReason != null)
            ? { admission }
            : {}),
        };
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
        const { modelSelection, alternativeModelSelections } = revision.value.profile;
        const observations = yield* providerObservations(manager.projectId);
        return {
          capacity: observations.capacityFor(modelSelection),
          ...(alternativeModelSelections?.length
            ? {
                alternativeCapacity: alternativeModelSelections.map((selection) => {
                  const provider = observations.providers.find(
                    ({ instanceId }) => instanceId === selection.instanceId,
                  );
                  return observations.capacityFor(
                    (provider && resolveAgentAlternative(selection, provider)) ?? selection,
                  );
                }),
              }
            : {}),
        };
      }
      return { agent, revision: revision.value };
    },
    NodeSqliteClient.readOnly,
    Effect.mapError(mapError),
  );

  const prepareWrite = Effect.fn("AgentTeamManager.prepareWrite")(
    function* (
      managerThreadId: ThreadId,
      input: Exclude<AgentTeamManagerWrite, IntegrateCandidate>,
    ) {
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
      if (input.action === "resume_assignment") {
        yield* requireAssignmentAccess(manager, input.assignmentId);
        return {
          suspension: yield* assignments.requestResume(input.assignmentId, input.suspensionId),
        };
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
          return {
            admission: yield* assignments.recordAdmission(
              { ...claim, priority: input.priority ?? "ordinary" },
              null,
              "queued",
            ),
          };
        }
      }
    },
    sql.withTransaction,
    Effect.mapError(mapError),
  );

  const authorizedProfile = Effect.fn("AgentTeamManager.authorizedProfile")(function* (
    threadId: ThreadId,
    admission: AgentAssignmentAdmission,
    claimedRevision: number | undefined,
  ) {
    const manager = yield* requireManager(threadId, "t3_agent_team_write");
    if (`agent:${manager.agentId}` !== admission.assignedBy) return yield* denied();
    const agent = yield* requireAgent(manager, admission.agentId);
    if (agent.threadId === null) return yield* denied();
    yield* requireProjectThread(agent.threadId, manager.projectId);
    const revision = yield* registry.getRevision({
      agentId: agent.id,
      revision: claimedRevision ?? agent.currentRevision,
    });
    if (Option.isNone(revision)) return yield* denied();
    yield* requireInheritedGrants(threadId, revision.value.profile);
    return { projectId: manager.projectId, profile: revision.value.profile };
  });

  const tryClaim = Effect.fn("AgentTeamManager.tryClaim")(function* (
    id: AgentAssignmentId,
    managerThreadId: ThreadId | null,
    check?: {
      readonly suspension: AgentAssignmentSuspension | undefined;
      readonly checkoutValid: boolean;
    },
  ) {
    const resume = check?.suspension;
    const admission = Option.getOrUndefined(yield* assignments.getAdmission(id));
    if (admission === undefined || admission.cancelledAt !== null) return;
    const existing = Option.getOrUndefined(yield* assignments.getAssignment(id));
    if (existing?.settledAt != null || (existing?.runId != null && resume === undefined)) return;
    if (resume !== undefined && existing?.runId !== resume.runId) return;
    if (managerThreadId === null) {
      yield* assignments.recordAdmission(admission, null, "manager_unavailable");
      return;
    }
    const authorized = yield* Effect.result(
      authorizedProfile(managerThreadId, admission, existing?.profileRevision),
    );
    if (authorized._tag === "Failure") {
      if (!isManagerError(authorized.failure)) return yield* authorized.failure;
      yield* assignments.recordAdmission(admission, null, "manager_unavailable");
      return;
    }
    const { projectId, profile } = authorized.success;
    const { priority, taskId } = admission;
    const task = yield* assignments.getTask(taskId);
    if (Option.isNone(task) || task.value.completedAt !== null) {
      yield* assignments.recordAdmission(admission, null, "task_unavailable");
      return;
    }
    const reserveAllowed =
      priority === "review" ||
      priority === "qa" ||
      (priority === "unblock" && (yield* assignments.unblocksTask(taskId)));
    const observations = yield* providerObservations(projectId);
    if (check !== undefined && !check.checkoutValid) {
      yield* assignments.recordAdmission(admission, null, "checkpoint_unavailable");
      return;
    }
    const pinned = existing !== undefined && resume === undefined;
    const requested = pinned
      ? (existing.modelSelection ?? profile.modelSelection)
      : profile.modelSelection;
    const primary = yield* evaluateCandidate(
      observations,
      profile,
      task.value.delivery,
      requested,
      {
        alternative:
          requested.instanceId !== profile.modelSelection.instanceId ||
          requested.model !== profile.modelSelection.model,
        pinned,
      },
    );
    const alternatives = pinned
      ? []
      : yield* Effect.forEach(profile.alternativeModelSelections ?? [], (selection) =>
          evaluateCandidate(observations, profile, task.value.delivery, selection, {
            alternative: true,
            pinned: false,
          }),
        );
    const candidates = [primary, ...alternatives].map((candidate) => {
      const capacity = candidate.capacity;
      if (
        resume?.reason !== "quota" ||
        candidate.selection.instanceId !== existing?.modelSelection?.instanceId ||
        (capacity.band !== "ordinary" && capacity.band !== "reserved") ||
        (capacity.window !== undefined &&
          Date.parse(capacity.window.observedAt) > Date.parse(resume.requestedAt))
      )
        return candidate;
      return {
        selection: candidate.selection,
        capacity: {
          ...capacity,
          band: "unknown",
          reason: "quota_stale",
        } satisfies AgentProviderCapacity,
      };
    });
    const selected = candidates
      .filter(
        ({ capacity }) =>
          capacity.band === "ordinary" || (capacity.band === "reserved" && reserveAllowed),
      )
      .sort(
        (left, right) =>
          (left.capacity.window?.usedPercent ?? Infinity) -
          (right.capacity.window?.usedPercent ?? Infinity),
      )[0];
    if (selected === undefined) {
      const waits = candidates.map(({ capacity }) => capacity);
      const firstReset = waits
        .filter((capacity) => capacity.nextCheckAt !== undefined)
        .sort((left, right) => Date.parse(left.nextCheckAt!) - Date.parse(right.nextCheckAt!))[0];
      const reason =
        firstReset ?? waits.find((capacity) => capacity.band !== "unavailable") ?? primary.capacity;
      yield* assignments.recordAdmission(admission, reason);
      return;
    }
    yield* assignments.recordAdmission(admission, null);
    const claimed = yield* Effect.result(
      resume !== undefined && existing !== undefined
        ? assignments.claimResume(existing, resume, selected.selection)
        : assignments.claim(admission, selected.selection),
    );
    if (claimed._tag === "Success") return admission;
    const { failure } = claimed;
    if (!isAssignmentRejection(failure) || !isWaitReason(failure.reason)) return yield* failure;
    yield* assignments.recordAdmission(admission, null, failure.reason);
  }, sql.withTransaction);

  const drainQueue = Effect.fn("AgentTeamManager.drainQueue")(function* () {
    if (yield* assignments.hasOccupiedSlot) {
      yield* assignments.markSlotWaits;
      return;
    }
    for (const { id, managerThreadId } of yield* assignments.listPendingAdmissions) {
      const pending = Option.getOrUndefined(yield* assignments.getPendingSuspension(id));
      const suspension = pending?.checkpoint == null ? undefined : pending;
      const checkpoint =
        suspension?.checkpoint ??
        Option.getOrUndefined(yield* assignments.getResumeSource(id))?.checkpoint;
      let admission: AgentAssignmentAdmission | undefined;
      if (checkpoint === undefined) {
        admission = yield* tryClaim(id, managerThreadId);
      } else {
        const assignment = Option.getOrUndefined(yield* assignments.getAssignment(id));
        if (assignment === undefined) continue;
        const records = yield* orchestrator
          .getThreadRecords(assignment.threadId, [])
          .pipe(Effect.option);
        const claim = (checkoutValid: boolean) =>
          tryClaim(id, managerThreadId, { suspension, checkoutValid });
        admission = yield* Option.match(records, {
          onNone: () => claim(false),
          onSome: ({ thread }) => suspensions.withResumeCheckout(checkpoint, thread, claim),
        });
      }
      if (admission === undefined) continue;
      const launch = yield* Effect.result(orchestrator.launchAgentAssignment(id));
      if (launch._tag === "Success") {
        yield* assignments.markSlotWaits;
        return;
      }
      yield* Effect.logWarning("Could not launch an agent team assignment", launch.failure);
      yield* assignments.recordAdmission(admission, null, "launch_failed");
      if (yield* assignments.hasOccupiedSlot) return;
    }
  }, queueLock.withPermit);

  const wakeQueue = Queue.offer(queueWakeups, undefined);
  const processSuspensions = Effect.fn("AgentTeamManager.processSuspensions")(function* () {
    let hasPending = false;
    for (const { id, threadId, runId } of yield* assignments.listSuspensionWork) {
      const { thread, runs } = yield* orchestrator.getThreadRecords(threadId, ["runs"], {
        runIds: [runId],
      });
      const run = runs[0];
      if (run === undefined) continue;
      let request = Option.getOrUndefined(yield* assignments.getPendingSuspension(id));
      if (request === undefined && !isTerminalRunStatus(run.status)) {
        const capacity = (yield* providerObservations(thread.projectId)).capacityFor(
          run.modelSelection,
        );
        if (capacity.band !== "paused") continue;
        const requested = yield* Effect.result(
          assignments.requestSuspension({
            id: AgentAssignmentSuspensionId.make(`quota:${runId}`),
            assignmentId: id,
            runId,
            reason: "quota",
            requestedBy: "quota-policy",
          }),
        );
        if (requested._tag === "Failure") {
          if (!isAssignmentRejection(requested.failure)) return yield* requested.failure;
          continue;
        }
        request = requested.success;
      }
      if (request === undefined || request.checkpoint != null) continue;
      hasPending = true;
      yield* suspensions.advance(request, thread, run);
    }
    return hasPending;
  });

  const startQueue = Effect.gen(function* () {
    yield* providerRegistry.streamChanges.pipe(
      Stream.runForEach(() => wakeQueue),
      Effect.forkScoped,
    );
    yield* orchestrator.streamReactorEvents("lifecycle").pipe(
      Stream.filter(
        (event) =>
          event.type === "checkpoint.captured" ||
          event.type === "run.output-submitted" ||
          (event.type === "run.updated" && isTerminalRunStatus(event.payload.status)),
      ),
      Stream.runForEach(() => wakeQueue),
      Effect.catch((cause) =>
        Effect.logWarning("Agent assignment queue event stream closed", cause),
      ),
      Effect.forkScoped,
    );
    yield* Effect.gen(function* () {
      const hasPending = yield* processSuspensions().pipe(
        Effect.catch((cause) =>
          Effect.logWarning("Could not advance agent assignment suspensions", cause).pipe(
            Effect.as(true),
          ),
        ),
      );
      yield* drainQueue().pipe(
        Effect.catch((cause) =>
          Effect.logWarning("Could not check the agent assignment queue", cause),
        ),
      );
      yield* Queue.take(queueWakeups).pipe(
        Effect.timeoutOption(hasPending ? "5 seconds" : "30 seconds"),
      );
    }).pipe(Effect.forever, Effect.forkScoped);
  });

  const integrateCandidate = Effect.fn("AgentTeamManager.integrateCandidate")(function* (
    managerThreadId: ThreadId,
    input: IntegrateCandidate,
  ) {
    const { assignmentId, candidateRevision, commitSha } = input;
    const manager = yield* requireManager(managerThreadId, "t3_agent_team_write");
    const author = yield* requireAssignmentAccess(manager, assignmentId);
    yield* assignments.requireApprovedCandidate({
      taskId: author.taskId,
      assignmentId,
      revision: candidateRevision,
      commitSha,
    });
    const workspace = yield* assignments.getWorkspaceRelease(assignmentId);
    if (workspace === null || workspace.projectId !== manager.projectId) {
      return yield* integrationRefused(
        "The candidate has no recorded source branch in this project.",
      );
    }
    const head = yield* git
      .resolveCommit({
        cwd: workspace.repository,
        revision: `refs/heads/${workspace.workspace.branch}`,
      })
      .pipe(
        Effect.mapError(() =>
          integrationRefused("The candidate's local source branch is unavailable."),
        ),
      );
    if (head.commitSha !== commitSha) {
      return yield* integrationRefused(
        "The local source branch has moved. Publish the new candidate first.",
      );
    }
    const merged = yield* pullRequests
      .mergeAgentCandidate({
        ...input.pullRequest,
        projectId: manager.projectId,
        headBranch: workspace.workspace.branch,
        commitSha,
      })
      .pipe(Effect.mapError((error) => integrationRefused(error.message)));
    return { integration: { candidateRevision, commitSha, url: merged.url } };
  }, Effect.mapError(mapError));

  const write = Effect.fn("AgentTeamManager.write")(function* (
    managerThreadId: ThreadId,
    input: AgentTeamManagerWrite,
  ) {
    if (input.action === "integrate_candidate") {
      return yield* candidateLock.withPermit(integrateCandidate(managerThreadId, input));
    }
    if (input.action === "publish_candidate") {
      return yield* candidateLock.withPermit(prepareWrite(managerThreadId, input));
    }
    const result = yield* prepareWrite(managerThreadId, input);
    if (
      input.action === "request_suspension" ||
      input.action === "withdraw_suspension" ||
      input.action === "resume_assignment"
    ) {
      yield* wakeQueue;
    }
    if (
      input.action !== "assign" ||
      !("admission" in result) ||
      result.admission.cancelledAt !== null
    )
      return result;
    yield* wakeQueue;
    yield* drainQueue().pipe(Effect.mapError(mapError));
    const launched = Option.getOrUndefined(
      yield* assignments.getAssignment(input.assignmentId).pipe(Effect.mapError(mapError)),
    );
    if (launched && (launched.runId !== null || launched.settledAt !== null)) {
      return { assignment: launched };
    }
    const wait = yield* assignments
      .getAdmission(input.assignmentId)
      .pipe(Effect.mapError(mapError));
    if (Option.isNone(wait)) return yield* unavailable();
    return { admission: wait.value };
  });

  return AgentTeamManager.of({ bootstrap, read, write, startQueue });
});

export const layer = Layer.effect(AgentTeamManager, make);
