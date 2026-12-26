import {
  AGENT_ASSIGNMENT_MESSAGE_PREFIX,
  AGENT_ASSIGNMENT_RESUME_PREFIX,
  AgentAssignment,
  AgentAssignmentId,
  type AgentAssignmentOutcome,
  AgentAssignmentSuspension,
  AgentAssignmentSuspensionId,
  AgentCandidate,
  AgentCandidateAttestation,
  AgentCandidateVerdict,
  AgentSuspensionCheckpoint,
  AgentTask,
  AgentTaskDelivery,
  AgentTaskId,
  ClaimAgentAssignment,
  CreateAgentTask,
  PublishAgentCandidate,
  type RequestAgentAssignmentSuspension,
} from "@t3tools/contracts/agentAssignment";
import { AgentTeamId } from "@t3tools/contracts/agentProfile";
import {
  AgentAssignmentAdmission,
  type AgentAssignmentWaitReason,
  AgentProviderCapacity,
} from "@t3tools/contracts/agentTeamManager";
import {
  ProjectId,
  ThreadId,
  TrimmedNonEmptyString,
  type RunId,
} from "@t3tools/contracts/baseSchemas";
import { ModelSelection } from "@t3tools/contracts/modelSelection";
import {
  ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES,
  OrchestrationV2RunOutput,
} from "@t3tools/contracts/orchestrationV2";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlSchema from "effect/sql/SqlSchema";

import {
  checkOutputValue,
  escapeJsonPromptMarkup,
  outputRequestProblem,
} from "../orchestration-v2/runOutput.ts";

const rejections = {
  identity_conflict: "This identifier already belongs to a different request.",
  project_unavailable: "The team's project is unavailable.",
  repository_unavailable: "The write repository is not registered in the team's project.",
  invalid_predecessor: "A predecessor must be an existing task in the same team.",
  task_unavailable: "The task is missing or already completed.",
  task_waiting: "The task is waiting for its predecessors.",
  agent_unavailable: "The agent must have an active primary thread in the team's project.",
  thread_busy: "The agent's thread is busy.",
  assignment_conflict: "The task, agent or write repository is already assigned.",
  admission_pending: "This assignment is waiting for admission.",
  admission_unavailable: "There is no unclaimed admission request to cancel.",
  assignment_unavailable: "The assignment is missing or already settled.",
  assignment_run_changed: "The requested run is no longer active for this assignment.",
  suspension_conflict: "The assignment already has a pending suspension request.",
  suspension_unavailable: "The manual suspension request is unavailable.",
  resume_unavailable: "The assignment has no verified checkpoint for this suspension.",
  checkpoint_unavailable: "The checkout no longer matches the verified checkpoint.",
  candidate_unavailable: "The candidate requires a completed write assignment.",
  candidate_changed: "The candidate revision has changed.",
  candidate_evidence_invalid:
    "The attestation requires an independent completed assignment for this candidate.",
  candidate_not_approved: "The current candidate requires a passed review and QA.",
  candidate_attestation_recorded:
    "This candidate revision already has an attestation for this role.",
  resource_conflict: "The assignment cannot be linked to these resources.",
  workspace_changed: "The thread is no longer in the workspace reserved for this assignment.",
  workspace_in_use: "The assignment workspace is still in use.",
  invalid_delivery: "The assignment input or result schema is invalid or too large.",
  result_unavailable: "A completed assignment must have a completed run and any required result.",
} as const;

export class AgentAssignmentRejected extends Schema.TaggedError<AgentAssignmentRejected>()(
  "AgentAssignmentRejected",
  { reason: Schema.Literals(Object.keys(rejections) as Array<keyof typeof rejections>) },
) {
  override get message(): string {
    return rejections[this.reason];
  }
}

export class AgentAssignmentStorageError extends Schema.TaggedError<AgentAssignmentStorageError>()(
  "AgentAssignmentStorageError",
  { cause: Schema.Defect() },
) {}

type AssignmentError = AgentAssignmentRejected | AgentAssignmentStorageError;
type AdmissionRequest = ClaimAgentAssignment & Pick<AgentAssignmentAdmission, "priority">;

export const ASSIGNMENT_CHECKPOINT_MESSAGE_PREFIX = "server:agent-assignment-checkpoint:";
export const ASSIGNMENT_CHECKPOINT_HANDOFF = "T3_CHECKPOINT";

const DELIVERY_MAX_BYTES = 16_384;
const deliveryJson = Schema.fromJsonString(AgentTaskDelivery);
const modelSelectionJson = Schema.fromJsonString(ModelSelection);
const resultJson = Schema.fromJsonString(OrchestrationV2RunOutput);
const suspensionCheckpointJson = Schema.fromJsonString(AgentSuspensionCheckpoint);
const suspensionRow = Schema.Struct({
  ...AgentAssignmentSuspension.fields,
  checkpoint: Schema.NullOr(suspensionCheckpointJson),
});
const waitCapacityJson = Schema.fromJsonString(AgentProviderCapacity);
const equivalentDeliveries = Schema.toEquivalence(Schema.NullOr(AgentTaskDelivery));
const decodeCandidateVerdict = Schema.decodeUnknownOption(AgentCandidateVerdict);

export const WorkspacePlan = Schema.Struct({
  worktreePath: TrimmedNonEmptyString,
  previousPath: AgentAssignment.fields.worktreePath,
  gitDirectory: TrimmedNonEmptyString,
  branch: TrimmedNonEmptyString,
  baseCommit: TrimmedNonEmptyString,
  lockReason: TrimmedNonEmptyString,
});
export type WorkspacePlan = typeof WorkspacePlan.Type;
const WorkspacePlanJson = Schema.fromJsonString(WorkspacePlan);
const encodeWorkspacePlan = Schema.encodeEffect(WorkspacePlanJson);
const equivalentWorkspacePlans = Schema.toEquivalence(WorkspacePlan);
export const WorkspaceReleaseResult = Schema.Union([
  Schema.Struct({ status: Schema.Literal("removed") }),
  Schema.Struct({ status: Schema.Literal("kept"), reason: TrimmedNonEmptyString }),
]);
export type WorkspaceReleaseResult = typeof WorkspaceReleaseResult.Type;
const WorkspaceReleaseJson = Schema.fromJsonString(WorkspaceReleaseResult);
const encodeWorkspaceRelease = Schema.encodeEffect(WorkspaceReleaseJson);
interface WorkspaceRelease {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly repository: string;
  readonly workspace: WorkspacePlan;
  readonly result: WorkspaceReleaseResult | null;
}
interface AgentAssignmentResumeSource {
  readonly checkpoint: AgentSuspensionCheckpoint;
  readonly runId: RunId;
  readonly handoff: string | null;
}

interface AgentAssignmentLaunch {
  readonly assignment: AgentAssignment;
  readonly projectId: ProjectId;
  readonly resumeFrom: AgentAssignmentResumeSource | null;
  readonly instruction: string;
  readonly delivery: AgentTaskDelivery | null;
  readonly writeRepository: string | null;
  readonly threadWorkspace: string | null;
  readonly workspacePlan: WorkspacePlan | null;
}

export class AgentAssignments extends Context.Service<
  AgentAssignments,
  {
    readonly createTask: (input: CreateAgentTask) => Effect.Effect<AgentTask, AssignmentError>;
    readonly getTask: (id: AgentTaskId) => Effect.Effect<Option.Option<AgentTask>, AssignmentError>;
    readonly claim: (
      input: ClaimAgentAssignment,
      selection?: ModelSelection,
    ) => Effect.Effect<AgentAssignment, AssignmentError>;
    readonly getAdmission: (
      id: AgentAssignmentId,
    ) => Effect.Effect<Option.Option<AgentAssignmentAdmission>, AssignmentError>;
    readonly recordAdmission: (
      input: AdmissionRequest,
      waitCapacity: AgentProviderCapacity | null,
      waitReason?: AgentAssignmentWaitReason | null,
    ) => Effect.Effect<AgentAssignmentAdmission, AssignmentError>;
    readonly listPendingAdmissions: Effect.Effect<
      readonly { readonly id: AgentAssignmentId; readonly managerThreadId: ThreadId | null }[],
      AssignmentError
    >;
    readonly hasOccupiedSlot: Effect.Effect<boolean, AssignmentError>;
    readonly markSlotWaits: Effect.Effect<void, AssignmentError>;
    readonly cancelAdmission: (
      id: AgentAssignmentId,
    ) => Effect.Effect<AgentAssignmentAdmission, AssignmentError>;
    readonly unblocksTask: (id: AgentTaskId) => Effect.Effect<boolean, AssignmentError>;
    readonly getAssignment: (
      id: AgentAssignmentId,
    ) => Effect.Effect<Option.Option<AgentAssignment>, AssignmentError>;
    readonly getPendingSuspension: (
      id: AgentAssignmentId,
    ) => Effect.Effect<Option.Option<AgentAssignmentSuspension>, AssignmentError>;
    readonly getResumeSource: (
      id: AgentAssignmentId,
    ) => Effect.Effect<Option.Option<AgentAssignmentResumeSource>, AssignmentError>;
    readonly requestResume: (
      id: AgentAssignmentId,
      suspensionId: AgentAssignmentSuspensionId,
    ) => Effect.Effect<AgentAssignmentSuspension, AssignmentError>;
    readonly claimResume: (
      assignment: AgentAssignment,
      suspension: AgentAssignmentSuspension,
      selection: ModelSelection,
    ) => Effect.Effect<AgentAssignment, AssignmentError>;
    readonly hasSuspensionBarrier: (threadId: ThreadId) => Effect.Effect<boolean, AssignmentError>;
    readonly listSuspensionWork: Effect.Effect<
      readonly {
        readonly id: AgentAssignmentId;
        readonly threadId: ThreadId;
        readonly runId: RunId;
      }[],
      AssignmentError
    >;
    readonly requestSuspensionForProviderLimit: (
      id: AgentAssignmentId,
      runId: RunId,
      rootNodeId: string,
    ) => Effect.Effect<void, AssignmentError>;
    readonly advanceSuspension: (
      id: AgentAssignmentSuspensionId,
      update:
        | { readonly action: "stop" }
        | { readonly action: "block"; readonly reason: string }
        | { readonly action: "checkpoint"; readonly checkpoint: AgentSuspensionCheckpoint },
    ) => Effect.Effect<boolean, AssignmentError>;
    readonly requestSuspension: (
      input: RequestAgentAssignmentSuspension,
    ) => Effect.Effect<AgentAssignmentSuspension, AssignmentError>;
    readonly withdrawManualSuspension: (input: {
      readonly assignmentId: AgentAssignmentId;
      readonly id: AgentAssignmentSuspensionId;
      readonly actor: string;
    }) => Effect.Effect<AgentAssignmentSuspension, AssignmentError>;
    readonly getCandidate: (
      taskId: AgentTaskId,
      revision: number | null,
    ) => Effect.Effect<Option.Option<AgentCandidate>, AssignmentError>;
    readonly requireApprovedCandidate: (input: {
      readonly taskId: AgentTaskId;
      readonly assignmentId: AgentAssignmentId;
      readonly revision: number;
      readonly commitSha: string;
    }) => Effect.Effect<void, AssignmentError>;
    readonly publishCandidate: (
      input: PublishAgentCandidate,
      actor: string,
    ) => Effect.Effect<AgentCandidate, AssignmentError>;
    readonly recordCandidateAttestation: (input: {
      readonly assignmentId: AgentAssignmentId;
      readonly candidateRevision: number;
      readonly evidenceAssignmentId: AgentAssignmentId;
    }) => Effect.Effect<AgentCandidateAttestation, AssignmentError>;
    readonly getLaunch: (
      id: AgentAssignmentId,
    ) => Effect.Effect<AgentAssignmentLaunch, AssignmentError>;
    readonly getWorkspacePreparation: (
      id: AgentAssignmentId,
    ) => Effect.Effect<AgentAssignmentLaunch, AssignmentError>;
    readonly reserveWorkspace: (
      id: AgentAssignmentId,
      workspace: WorkspacePlan,
    ) => Effect.Effect<WorkspacePlan, AssignmentError>;
    readonly linkRun: (
      id: AgentAssignmentId,
      runId: RunId,
    ) => Effect.Effect<AgentAssignment, AssignmentError>;
    readonly getWorkspaceRelease: (
      id: AgentAssignmentId,
    ) => Effect.Effect<WorkspaceRelease | null, AssignmentError>;
    readonly assertWorkspaceDetachable: (
      id: AgentAssignmentId,
    ) => Effect.Effect<void, AssignmentError>;
    readonly recordWorkspaceRelease: (
      id: AgentAssignmentId,
      result: WorkspaceReleaseResult,
    ) => Effect.Effect<WorkspaceReleaseResult, AssignmentError>;
    readonly settle: (
      id: AgentAssignmentId,
      outcome: AgentAssignmentOutcome,
    ) => Effect.Effect<AgentAssignment, AssignmentError>;
    readonly completeFromRun: (run?: {
      readonly threadId: ThreadId;
      readonly runId: RunId;
    }) => Effect.Effect<void, AgentAssignmentStorageError>;
  }
>()("t3/agentTeams/AgentAssignments") {}

const isRejection = Schema.is(AgentAssignmentRejected);
const assignmentError = (cause: unknown) =>
  isRejection(cause) ? cause : new AgentAssignmentStorageError({ cause });

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const assignmentColumns = sql`
    id, task_id AS "taskId", agent_id AS "agentId", assigned_by AS "assignedBy",
    thread_id AS "threadId", CASE WHEN resumed_from IS NULL
      THEN ${AGENT_ASSIGNMENT_MESSAGE_PREFIX} || id
      ELSE ${AGENT_ASSIGNMENT_RESUME_PREFIX} || attempt || ':' || id END AS "messageId",
    profile_revision AS "profileRevision", model_selection_json AS "modelSelection", attempt,
    worktree_path AS "worktreePath", run_id AS "runId", claimed_at AS "claimedAt",
    outcome, settled_at AS "settledAt", result_json AS result
  `;
  const findAssignment = SqlSchema.findOneOption({
    Request: AgentAssignmentId,
    Result: Schema.Struct({
      ...AgentAssignment.fields,
      modelSelection: Schema.NullOr(modelSelectionJson),
      result: Schema.NullOr(resultJson),
    }),
    execute: (id) => sql`SELECT ${assignmentColumns} FROM agent_assignments WHERE id = ${id}`,
  });
  const findAdmission = SqlSchema.findOneOption({
    Request: AgentAssignmentId,
    Result: Schema.Struct({
      ...AgentAssignmentAdmission.fields,
      waitCapacity: Schema.NullOr(waitCapacityJson),
    }),
    execute: (id) => sql`
      SELECT id, task_id AS "taskId", agent_id AS "agentId", assigned_by AS "assignedBy",
        priority, requested_at AS "requestedAt", wait_capacity_json AS "waitCapacity",
        wait_reason AS "waitReason",
        cancelled_at AS "cancelledAt"
      FROM agent_assignment_admissions WHERE id = ${id}
    `,
  });
  const suspensionColumns = sql`
    suspension.id, suspension.assignment_id AS "assignmentId", suspension.run_id AS "runId",
    suspension.reason, suspension.requested_by AS "requestedBy",
    suspension.requested_at AS "requestedAt", suspension.checkpoint_deadline_at AS "checkpointDeadlineAt",
    suspension.withdrawn_at AS "withdrawnAt", suspension.withdrawn_by AS "withdrawnBy",
    suspension.stop_requested_at AS "stopRequestedAt", suspension.checkpoint_json AS "checkpoint",
    suspension.block_reason AS "blockReason",
    suspension.resume_requested_at AS "resumeRequestedAt", suspension.resumed_at AS "resumedAt"
  `;
  const findSuspension = SqlSchema.findOneOption({
    Request: AgentAssignmentSuspensionId,
    Result: suspensionRow,
    execute: (id) => sql`
      SELECT ${suspensionColumns} FROM agent_assignment_suspensions AS suspension
      WHERE suspension.id = ${id}
    `,
  });
  const findPendingSuspension = SqlSchema.findOneOption({
    Request: AgentAssignmentId,
    Result: suspensionRow,
    execute: (id) => sql`
      SELECT ${suspensionColumns} FROM agent_assignment_suspensions AS suspension
      JOIN agent_assignments AS assignment ON assignment.id = suspension.assignment_id
      WHERE assignment.id = ${id} AND assignment.settled_at IS NULL
        AND assignment.run_id = suspension.run_id AND suspension.withdrawn_at IS NULL AND suspension.resumed_at IS NULL
    `,
  });
  const findResumeSource = SqlSchema.findOneOption({
    Request: AgentAssignmentId,
    Result: Schema.Struct({
      runId: AgentAssignmentSuspension.fields.runId,
      checkpoint: suspensionCheckpointJson,
      handoff: Schema.NullOr(Schema.String),
    }),
    execute: (id) => sql`
      SELECT suspension.run_id AS "runId", suspension.checkpoint_json AS checkpoint, (
        SELECT substr(ltrim(json_extract(message.payload_json, '$.text')), 1, 2000)
        FROM orchestration_v2_projection_messages AS message
        WHERE message.thread_id = assignment.thread_id AND message.run_id = suspension.run_id
          AND message.role = 'assistant' AND message.streaming = 0
          AND substr(ltrim(json_extract(message.payload_json, '$.text')), 1,
            length(${ASSIGNMENT_CHECKPOINT_HANDOFF})) = ${ASSIGNMENT_CHECKPOINT_HANDOFF}
        ORDER BY message.updated_at DESC, message.message_id DESC LIMIT 1
      ) AS handoff
      FROM agent_assignments AS assignment
      JOIN agent_assignment_suspensions AS suspension ON suspension.id = assignment.resumed_from
      WHERE assignment.id = ${id}
    `,
  });
  const findTask = SqlSchema.findOneOption({
    Request: AgentTaskId,
    Result: Schema.Struct({
      ...AgentTask.fields,
      predecessors: Schema.fromJsonString(CreateAgentTask.fields.predecessors),
      delivery: Schema.NullOr(deliveryJson),
    }),
    execute: (id) => sql`
      SELECT id, team_id AS "teamId", title, write_repository AS "writeRepository",
        created_at AS "createdAt", completed_at AS "completedAt", delivery_json AS delivery, (
          SELECT json_group_array(predecessor_id ORDER BY predecessor_id)
          FROM agent_task_predecessors WHERE task_id = ${id}
        ) AS predecessors
      FROM agent_tasks WHERE id = ${id}
    `,
  });
  const findCandidateRevision = SqlSchema.findOneOption({
    Request: Schema.Struct({
      taskId: AgentTaskId,
      revision: PublishAgentCandidate.fields.expectedRevision,
    }),
    Result: AgentCandidate.mapFields(({ attestations: _attestations, ...fields }) => fields),
    execute: ({ taskId, revision }) => sql`
      SELECT task_id AS "taskId", revision, commit_sha AS "commitSha",
        assignment_id AS "assignmentId", published_by AS "publishedBy", published_at AS "publishedAt"
      FROM agent_candidate_revisions
      WHERE task_id = ${taskId} ${revision === null ? sql`` : sql`AND revision = ${revision}`}
      ORDER BY revision DESC LIMIT 1
    `,
  });
  const findCandidateAttestations = SqlSchema.findAll({
    Request: AgentCandidateVerdict.mapFields(({ taskId, revision }) => ({ taskId, revision })),
    Result: AgentCandidateAttestation,
    execute: ({ taskId, revision }) => sql`
      SELECT proof.task_id AS "taskId", proof.revision, candidate.commit_sha AS "commitSha",
        proof.kind, proof.verdict, proof.assignment_id AS "assignmentId", proof.agent_id AS "agentId",
        proof.recorded_at AS "recordedAt"
      FROM agent_candidate_attestations AS proof
      JOIN agent_candidate_revisions AS candidate USING (task_id, revision)
      WHERE proof.task_id = ${taskId} AND proof.revision = ${revision}
      ORDER BY proof.kind
    `,
  });
  const getCandidate = Effect.fn("AgentAssignments.getCandidate")(
    function* (taskId: AgentTaskId, revision: number | null) {
      const candidate = yield* findCandidateRevision({ taskId, revision });
      if (Option.isNone(candidate)) return Option.none();
      const attestations = yield* findCandidateAttestations(candidate.value);
      return Option.some({ ...candidate.value, attestations });
    },
    NodeSqliteClient.readOnly,
    Effect.mapError(assignmentError),
  );
  const findWorkspace = SqlSchema.findOneOption({
    Request: AgentAssignmentId,
    Result: Schema.Struct({ plan: WorkspacePlanJson }),
    execute: (id) => sql`
      SELECT workspace_plan_json AS plan FROM agent_assignments
      WHERE id = ${id} AND workspace_plan_json IS NOT NULL
    `,
  });
  const findWorkspaceRelease = SqlSchema.findOneOption({
    Request: AgentAssignmentId,
    Result: Schema.Struct({
      projectId: ProjectId,
      threadId: ThreadId,
      repository: TrimmedNonEmptyString,
      workspace: WorkspacePlanJson,
      result: Schema.NullOr(WorkspaceReleaseJson),
    }),
    execute: (id) => sql`
      SELECT team.project_id AS "projectId", assignment.thread_id AS "threadId",
        assignment.write_repository AS repository, assignment.workspace_plan_json AS workspace,
        assignment.workspace_release_json AS result
      FROM agent_assignments AS assignment
      JOIN agent_teams AS team ON team.id = assignment.team_id
      WHERE assignment.id = ${id} AND assignment.workspace_plan_json IS NOT NULL
        AND assignment.settled_at IS NOT NULL
    `,
  });
  const findEligibleThread = SqlSchema.findOneOption({
    Request: ClaimAgentAssignment,
    Result: Schema.Struct({
      threadId: ThreadId,
      profileRevision: AgentAssignment.fields.profileRevision,
      projectId: ProjectId,
      teamId: AgentTeamId,
      title: TrimmedNonEmptyString,
      delivery: Schema.NullOr(deliveryJson),
      writeRepository: CreateAgentTask.fields.writeRepository,
      worktreePath: AgentAssignment.fields.worktreePath,
    }),
    execute: ({ agentId, taskId }) => sql`
      SELECT thread.thread_id AS "threadId", agent.current_revision AS "profileRevision",
        project.project_id AS "projectId", task.team_id AS "teamId", task.title,
        task.delivery_json AS delivery,
        task.write_repository AS "writeRepository",
        json_extract(thread.payload_json, '$.worktreePath') AS "worktreePath"
      FROM agent_tasks AS task
      JOIN team_agents AS agent ON agent.id = ${agentId} AND agent.team_id = task.team_id
      JOIN agent_teams AS team ON team.id = task.team_id
      JOIN projection_projects AS project ON project.project_id = team.project_id
      JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = agent.thread_id
      WHERE task.id = ${taskId} AND agent.retired_at IS NULL
        AND project.archived_at IS NULL AND project.deleted_at IS NULL
        AND thread.project_id = team.project_id AND thread.archived_at IS NULL AND thread.deleted_at IS NULL
        AND json_extract(thread.payload_json, '$.lineage.relationshipToParent') IS NULL
        AND json_extract(thread.payload_json, '$.delegatedFrom') IS NULL
    `,
  });
  const findCompletedRun = SqlSchema.findOneOption({
    Request: Schema.Struct({ threadId: ThreadId, runId: AgentAssignment.fields.runId }),
    Result: Schema.Struct({ result: Schema.NullOr(resultJson) }),
    execute: ({ threadId, runId }) => sql`
      SELECT json_extract(run.payload_json, '$.output') AS result
      FROM orchestration_v2_projection_runs AS run
      WHERE run.thread_id = ${threadId} AND run.run_id = ${runId} AND run.status = 'completed'
        AND (
          json_type(run.payload_json, '$.output') = 'object'
          OR NOT EXISTS (
            SELECT 1 FROM agent_assignment_suspensions AS suspension
            JOIN orchestration_v2_projection_messages AS steer
              ON steer.message_id = ${ASSIGNMENT_CHECKPOINT_MESSAGE_PREFIX} || suspension.id
              AND steer.run_id = run.run_id AND steer.thread_id = run.thread_id
            WHERE suspension.run_id = run.run_id AND suspension.withdrawn_at IS NULL AND suspension.resumed_at IS NULL
              AND ${ASSIGNMENT_CHECKPOINT_HANDOFF} = (
                SELECT substr(ltrim(json_extract(answer.payload_json, '$.text')), 1,
                  length(${ASSIGNMENT_CHECKPOINT_HANDOFF}))
                FROM orchestration_v2_projection_messages AS answer
                WHERE answer.run_id = run.run_id AND answer.thread_id = run.thread_id
                  AND answer.role = 'assistant' AND answer.streaming = 0
                ORDER BY answer.updated_at DESC, answer.message_id DESC LIMIT 1
              )
          )
        )
    `,
  });
  const requireAssignment = Effect.fn("AgentAssignments.requireAssignment")(function* (
    id: AgentAssignmentId,
  ) {
    const assignment = yield* findAssignment(id);
    if (Option.isNone(assignment)) {
      return yield* new AgentAssignmentRejected({ reason: "assignment_unavailable" });
    }
    return assignment.value;
  });
  const requireIdleThread = Effect.fn("AgentAssignments.requireIdleThread")(function* (
    threadId: ThreadId,
  ) {
    const busy = yield* sql`
      SELECT 1 WHERE EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs
        WHERE thread_id = ${threadId}
          AND status IN ${sql.in(ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES)}
      ) OR EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runtime_requests
        WHERE thread_id = ${threadId} AND status = 'pending'
      )
    `;
    if (busy.length !== 0) return yield* new AgentAssignmentRejected({ reason: "thread_busy" });
  });
  const requireRegisteredRepository = Effect.fn("AgentAssignments.requireRegisteredRepository")(
    function* (teamId: AgentTeamId, repository: CreateAgentTask["writeRepository"]) {
      if (repository === null) return;
      const registered = yield* sql`
        SELECT 1 FROM agent_teams AS team
        JOIN projection_projects AS project ON project.project_id = team.project_id
        WHERE team.id = ${teamId} AND project.archived_at IS NULL AND project.deleted_at IS NULL AND (
          project.workspace_root = ${repository} OR EXISTS (
            SELECT 1 FROM json_each(project.tracked_folders_json) AS folder
            WHERE json_extract(folder.value, '$.path') = ${repository}
          )
        )
      `;
      if (registered.length === 0) {
        return yield* new AgentAssignmentRejected({ reason: "repository_unavailable" });
      }
    },
  );

  const createTask = Effect.fn("AgentAssignments.createTask")(
    function* (input: CreateAgentTask) {
      const predecessors = new Set(input.predecessors);
      const delivery = input.delivery ?? null;
      const existing = yield* findTask(input.id);
      if (Option.isSome(existing)) {
        const task = existing.value;
        if (
          task.teamId !== input.teamId ||
          task.title !== input.title ||
          task.writeRepository !== input.writeRepository ||
          !equivalentDeliveries(task.delivery, delivery) ||
          task.predecessors.length !== predecessors.size ||
          !task.predecessors.every((id) => predecessors.has(id))
        ) {
          return yield* new AgentAssignmentRejected({ reason: "identity_conflict" });
        }
        return task;
      }

      let encodedDelivery: string | null = null;
      if (delivery !== null) {
        const encoded = yield* Schema.encodeEffect(deliveryJson)(delivery).pipe(Effect.result);
        if (
          encoded._tag === "Failure" ||
          new TextEncoder().encode(input.title + escapeJsonPromptMarkup(encoded.success))
            .byteLength > DELIVERY_MAX_BYTES ||
          outputRequestProblem(delivery.resultSchema, { text: `Task: ${input.title}` }) !== null ||
          Result.isFailure(yield* checkOutputValue(delivery.inputSchema, delivery.input))
        )
          return yield* new AgentAssignmentRejected({ reason: "invalid_delivery" });
        encodedDelivery = encoded.success;
      }

      const createdAt = DateTime.formatIso(yield* DateTime.now);
      const inserted = yield* sql`
        INSERT INTO agent_tasks (id, team_id, title, write_repository, created_at, delivery_json)
        SELECT ${input.id}, team.id, ${input.title}, ${input.writeRepository}, ${createdAt}, ${encodedDelivery}
        FROM agent_teams AS team
        JOIN projection_projects AS project ON project.project_id = team.project_id
        WHERE team.id = ${input.teamId} AND project.archived_at IS NULL AND project.deleted_at IS NULL
        RETURNING id
      `;
      if (inserted.length === 0) {
        return yield* new AgentAssignmentRejected({ reason: "project_unavailable" });
      }
      yield* requireRegisteredRepository(input.teamId, input.writeRepository);
      if (predecessors.size > 0) {
        const linked = yield* sql`
          INSERT INTO agent_task_predecessors (team_id, task_id, predecessor_id)
          SELECT team_id, ${input.id}, id FROM agent_tasks
          WHERE team_id = ${input.teamId} AND id <> ${input.id} AND id IN ${sql.in([...predecessors])}
          RETURNING predecessor_id
        `;
        if (linked.length !== predecessors.size) {
          return yield* new AgentAssignmentRejected({ reason: "invalid_predecessor" });
        }
      }
      return Option.getOrThrow(yield* findTask(input.id));
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const recordAdmission = Effect.fn("AgentAssignments.recordAdmission")(
    function* (
      input: AdmissionRequest,
      waitCapacity: AgentProviderCapacity | null,
      waitReason: AgentAssignmentWaitReason | null = null,
    ) {
      const { id, taskId, agentId, assignedBy, priority } = input;
      const existing = Option.getOrUndefined(yield* findAdmission(id));
      if (existing !== undefined) {
        if (
          existing.taskId !== taskId ||
          existing.agentId !== agentId ||
          existing.assignedBy !== assignedBy ||
          existing.priority !== priority
        ) {
          return yield* new AgentAssignmentRejected({ reason: "identity_conflict" });
        }
        if (existing.cancelledAt !== null) return existing;
      }
      const task = yield* findTask(taskId);
      if (Option.isNone(task) || (existing === undefined && task.value.completedAt !== null)) {
        return yield* new AgentAssignmentRejected({ reason: "task_unavailable" });
      }
      const requestedAt = existing?.requestedAt ?? DateTime.formatIso(yield* DateTime.now);
      const encoded =
        waitCapacity === null ? null : yield* Schema.encodeEffect(waitCapacityJson)(waitCapacity);
      yield* sql`
        INSERT INTO agent_assignment_admissions
          (id, team_id, task_id, agent_id, assigned_by, priority, requested_at, wait_capacity_json, wait_reason)
        VALUES (${id}, ${task.value.teamId}, ${taskId}, ${agentId}, ${assignedBy}, ${priority}, ${requestedAt}, ${encoded}, ${waitReason})
        ON CONFLICT (id) DO UPDATE SET
          wait_capacity_json = excluded.wait_capacity_json,
          wait_reason = excluded.wait_reason
        WHERE wait_capacity_json IS NOT excluded.wait_capacity_json OR wait_reason IS NOT excluded.wait_reason
      `;
      return {
        id,
        taskId,
        agentId,
        assignedBy,
        priority,
        requestedAt,
        waitCapacity,
        waitReason,
        cancelledAt: null,
      };
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const cancelAdmission = Effect.fn("AgentAssignments.cancelAdmission")(
    function* (id: AgentAssignmentId) {
      const admission = Option.getOrUndefined(yield* findAdmission(id));
      if (admission?.cancelledAt) return admission;
      if (
        admission === undefined ||
        (admission.waitCapacity === null && admission.waitReason == null) ||
        Option.isSome(yield* findAssignment(id))
      ) {
        return yield* new AgentAssignmentRejected({ reason: "admission_unavailable" });
      }
      const cancelledAt = DateTime.formatIso(yield* DateTime.now);
      yield* sql`UPDATE agent_assignment_admissions SET cancelled_at = ${cancelledAt} WHERE id = ${id}`;
      return { ...admission, cancelledAt };
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const pendingAdmissions = SqlSchema.findAll({
    Request: Schema.Void,
    Result: Schema.Struct({ id: AgentAssignmentId, managerThreadId: Schema.NullOr(ThreadId) }),
    execute: () => sql`
      WITH pending AS (
        SELECT id FROM agent_assignment_admissions
        WHERE cancelled_at IS NULL AND (wait_capacity_json IS NOT NULL OR wait_reason IS NOT NULL)
        UNION
        SELECT id FROM agent_assignments WHERE run_id IS NULL AND settled_at IS NULL
        UNION
        SELECT assignment.id FROM agent_assignments AS assignment
        JOIN agent_assignment_suspensions AS suspension ON suspension.assignment_id = assignment.id
          AND suspension.run_id = assignment.run_id
        WHERE assignment.suspended_at IS NOT NULL AND assignment.settled_at IS NULL
          AND suspension.withdrawn_at IS NULL AND suspension.resumed_at IS NULL
          AND (suspension.reason = 'quota' OR suspension.resume_requested_at IS NOT NULL)
      )
      SELECT admission.id, manager.thread_id AS "managerThreadId"
      FROM pending
      JOIN agent_assignment_admissions AS admission ON admission.id = pending.id
      LEFT JOIN agent_assignments AS assignment ON assignment.id = admission.id
      LEFT JOIN team_agents AS manager
        ON manager.team_id = admission.team_id AND ('agent:' || manager.id) = admission.assigned_by
      WHERE admission.cancelled_at IS NULL
        AND admission.wait_reason IS NOT 'launch_failed' AND admission.wait_reason IS NOT 'task_unavailable'
        AND (assignment.id IS NULL OR ((assignment.run_id IS NULL OR assignment.suspended_at IS NOT NULL)
          AND assignment.settled_at IS NULL))
      ORDER BY
        (assignment.id IS NULL OR assignment.run_id IS NOT NULL),
        CASE
          WHEN admission.priority IN ('review', 'qa') THEN 0
          WHEN admission.priority = 'unblock' AND EXISTS (
            SELECT 1 FROM agent_task_predecessors AS link
            JOIN agent_tasks AS dependent ON dependent.id = link.task_id
            WHERE link.predecessor_id = admission.task_id AND dependent.completed_at IS NULL
          ) THEN 0
          ELSE 1
        END,
        admission.requested_at, admission.rowid
    `,
  });
  const listPendingAdmissions = pendingAdmissions(undefined).pipe(
    NodeSqliteClient.readOnly,
    Effect.mapError(assignmentError),
  );
  const hasOccupiedSlot = sql`
    SELECT 1 FROM agent_assignments AS assignment
    LEFT JOIN orchestration_v2_projection_runs AS run
      ON run.run_id = assignment.run_id AND run.thread_id = assignment.thread_id
    WHERE assignment.settled_at IS NULL AND assignment.run_id IS NOT NULL
      AND assignment.suspended_at IS NULL
      AND (
        run.status IS NULL OR run.status IN ${sql.in(ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES)}
        OR EXISTS (
          SELECT 1 FROM agent_assignment_suspensions AS suspension
          WHERE suspension.assignment_id = assignment.id AND suspension.run_id = run.run_id
            AND suspension.withdrawn_at IS NULL AND suspension.resumed_at IS NULL
        )
      )
    LIMIT 1
  `.pipe(
    Effect.map((rows) => rows.length !== 0),
    NodeSqliteClient.readOnly,
    Effect.mapError(assignmentError),
  );
  const markSlotWaits = sql`
    UPDATE agent_assignment_admissions SET wait_reason = 'slot_busy'
    WHERE cancelled_at IS NULL AND (wait_reason = 'queued' OR (
      wait_reason IS NULL AND wait_capacity_json IS NULL AND EXISTS (
        SELECT 1 FROM agent_assignments AS assignment
        JOIN agent_assignment_suspensions AS suspension ON suspension.assignment_id = assignment.id
          AND suspension.run_id = assignment.run_id
        WHERE assignment.id = agent_assignment_admissions.id
          AND assignment.suspended_at IS NOT NULL AND assignment.settled_at IS NULL
          AND suspension.withdrawn_at IS NULL AND suspension.resumed_at IS NULL
          AND (suspension.reason = 'quota' OR suspension.resume_requested_at IS NOT NULL)
      )
    ))
  `.pipe(Effect.asVoid, Effect.mapError(assignmentError));

  const unblocksTask = Effect.fn("AgentAssignments.unblocksTask")(
    function* (id: AgentTaskId) {
      const rows = yield* sql`
        SELECT 1 FROM agent_task_predecessors AS link
        JOIN agent_tasks AS dependent ON dependent.id = link.task_id
        WHERE link.predecessor_id = ${id} AND dependent.completed_at IS NULL
        LIMIT 1
      `;
      return rows.length !== 0;
    },
    NodeSqliteClient.readOnly,
    Effect.mapError(assignmentError),
  );

  const requirePredecessors = Effect.fn("AgentAssignments.requirePredecessors")(function* (
    taskId: AgentTaskId,
  ) {
    const waiting = yield* sql`
      SELECT 1 FROM agent_task_predecessors AS link
      JOIN agent_tasks AS predecessor ON predecessor.id = link.predecessor_id
      WHERE link.task_id = ${taskId} AND predecessor.completed_at IS NULL LIMIT 1
    `;
    if (waiting.length !== 0) return yield* new AgentAssignmentRejected({ reason: "task_waiting" });
  });

  const claim = Effect.fn("AgentAssignments.claim")(
    function* (input: ClaimAgentAssignment, selection?: ModelSelection) {
      const existing = yield* findAssignment(input.id);
      if (Option.isSome(existing)) {
        const assignment = existing.value;
        if (
          assignment.taskId !== input.taskId ||
          assignment.agentId !== input.agentId ||
          assignment.assignedBy !== input.assignedBy
        ) {
          return yield* new AgentAssignmentRejected({ reason: "identity_conflict" });
        }
        return assignment;
      }
      const task = yield* findTask(input.taskId);
      if (Option.isNone(task) || task.value.completedAt !== null) {
        return yield* new AgentAssignmentRejected({ reason: "task_unavailable" });
      }
      const admission = Option.getOrUndefined(yield* findAdmission(input.id));
      if (admission !== undefined) {
        if (
          admission.taskId !== input.taskId ||
          admission.agentId !== input.agentId ||
          admission.assignedBy !== input.assignedBy
        ) {
          return yield* new AgentAssignmentRejected({ reason: "identity_conflict" });
        }
        if (admission.waitCapacity !== null || admission.waitReason != null) {
          return yield* new AgentAssignmentRejected({ reason: "admission_pending" });
        }
      }
      yield* requirePredecessors(input.taskId);
      const eligible = yield* findEligibleThread(input);
      if (Option.isNone(eligible)) {
        return yield* new AgentAssignmentRejected({ reason: "agent_unavailable" });
      }
      const { threadId, profileRevision } = eligible.value;
      yield* requireIdleThread(threadId);
      yield* requireRegisteredRepository(task.value.teamId, task.value.writeRepository);
      const claimedAt = DateTime.formatIso(yield* DateTime.now);
      const encodedSelection =
        selection === undefined ? null : yield* Schema.encodeEffect(modelSelectionJson)(selection);
      const rows = yield* sql`
        INSERT INTO agent_assignments (
          id, team_id, task_id, agent_id, assigned_by, thread_id, profile_revision,
          model_selection_json, attempt, write_repository, claimed_at
        )
        VALUES (
          ${input.id}, ${task.value.teamId}, ${input.taskId}, ${input.agentId}, ${input.assignedBy},
          ${threadId}, ${profileRevision}, ${encodedSelection}, (
            SELECT COALESCE(MAX(attempt), 0) + 1 FROM agent_assignments WHERE task_id = ${input.taskId}
          ), ${task.value.writeRepository}, ${claimedAt}
        ) ON CONFLICT DO NOTHING
        RETURNING id
      `;
      if (rows.length === 0) {
        return yield* new AgentAssignmentRejected({ reason: "assignment_conflict" });
      }
      return yield* requireAssignment(input.id);
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const linkRun = Effect.fn("AgentAssignments.linkRun")(
    function* (id: AgentAssignmentId, runId: RunId) {
      const assignment = yield* requireAssignment(id);
      if (assignment.settledAt !== null) {
        return yield* new AgentAssignmentRejected({ reason: "assignment_unavailable" });
      }
      const rows = yield* sql`
            UPDATE OR IGNORE agent_assignments SET run_id = ${runId}
            WHERE id = ${id} AND (run_id IS NULL OR run_id = ${runId})
              AND (worktree_path IS NOT NULL OR write_repository IS NULL)
              AND EXISTS (
                SELECT 1 FROM orchestration_v2_projection_runs
                WHERE run_id = ${runId} AND thread_id = ${assignment.threadId}
                  AND json_extract(payload_json, '$.userMessageId') = ${assignment.messageId}
              )
            RETURNING id
          `;
      if (rows.length === 0) {
        return yield* new AgentAssignmentRejected({ reason: "resource_conflict" });
      }
      return yield* requireAssignment(id);
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const requestSuspension = Effect.fn("AgentAssignments.requestSuspension")(
    function* (input: RequestAgentAssignmentSuspension) {
      const { id, assignmentId, runId, reason, requestedBy } = input;
      const existing = Option.getOrUndefined(yield* findSuspension(id));
      if (existing) {
        if (
          existing.assignmentId !== assignmentId ||
          existing.runId !== runId ||
          existing.reason !== reason ||
          existing.requestedBy !== requestedBy
        ) {
          return yield* new AgentAssignmentRejected({ reason: "identity_conflict" });
        }
        return existing;
      }

      const assignment = yield* requireAssignment(assignmentId);
      if (assignment.settledAt !== null || assignment.runId !== runId) {
        return yield* new AgentAssignmentRejected({ reason: "assignment_run_changed" });
      }
      const run = yield* sql`
        SELECT 1 FROM orchestration_v2_projection_runs
        WHERE run_id = ${runId} AND thread_id = ${assignment.threadId}
          AND status IN ${sql.in(ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES)}
      `;
      if (run.length === 0) {
        return yield* new AgentAssignmentRejected({ reason: "assignment_run_changed" });
      }

      const now = yield* DateTime.now;
      const requestedAt = DateTime.formatIso(now);
      const graceSeconds = yield* Config.Int("T3CODE_AGENT_CHECKPOINT_GRACE_SECONDS").pipe(
        Config.withDefault(90),
      );
      const checkpointDeadlineAt = DateTime.formatIso(
        DateTime.add(now, { seconds: Math.max(0, graceSeconds) }),
      );
      const inserted = yield* sql`
        INSERT INTO agent_assignment_suspensions (
          id, assignment_id, run_id, reason, requested_by, requested_at, checkpoint_deadline_at
        ) VALUES (${id}, ${assignmentId}, ${runId}, ${reason}, ${requestedBy},
          ${requestedAt}, ${checkpointDeadlineAt})
        ON CONFLICT DO NOTHING
        RETURNING id
      `;
      if (inserted.length === 0) {
        return yield* new AgentAssignmentRejected({ reason: "suspension_conflict" });
      }
      return Option.getOrThrow(yield* findSuspension(id));
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const withdrawManualSuspension = Effect.fn("AgentAssignments.withdrawManualSuspension")(
    function* ({
      assignmentId,
      id,
      actor,
    }: {
      assignmentId: AgentAssignmentId;
      id: AgentAssignmentSuspensionId;
      actor: string;
    }) {
      const suspension = Option.getOrUndefined(yield* findSuspension(id));
      if (suspension?.assignmentId !== assignmentId || suspension.reason !== "manual") {
        return yield* new AgentAssignmentRejected({ reason: "suspension_unavailable" });
      }
      if (suspension.withdrawnAt !== null) return suspension;
      const withdrawnAt = DateTime.formatIso(yield* DateTime.now);
      const changed = yield* sql`
        UPDATE agent_assignment_suspensions SET withdrawn_at = ${withdrawnAt}, withdrawn_by = ${actor}
        WHERE id = ${id} AND withdrawn_at IS NULL AND stop_requested_at IS NULL
          AND checkpoint_json IS NULL AND EXISTS (
          SELECT 1 FROM agent_assignments AS assignment
          JOIN orchestration_v2_projection_runs AS run
            ON run.run_id = assignment.run_id AND run.thread_id = assignment.thread_id
          WHERE assignment.id = ${assignmentId} AND assignment.run_id = ${suspension.runId}
            AND assignment.settled_at IS NULL AND run.status IN ${sql.in(ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES)}
        )
        RETURNING id
      `;
      if (changed.length === 0) {
        return yield* new AgentAssignmentRejected({ reason: "suspension_unavailable" });
      }
      return { ...suspension, withdrawnAt, withdrawnBy: actor };
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const requestResume: AgentAssignments["Service"]["requestResume"] = Effect.fn(
    "AgentAssignments.requestResume",
  )(
    function* (id, suspensionId) {
      const suspension = Option.getOrUndefined(yield* findSuspension(suspensionId));
      if (suspension?.assignmentId !== id || suspension.checkpoint == null)
        return yield* new AgentAssignmentRejected({ reason: "resume_unavailable" });
      if (suspension.resumedAt != null) {
        yield* sql`
        UPDATE agent_assignment_admissions SET wait_reason = 'queued'
        WHERE id = ${id} AND wait_reason = 'launch_failed' AND EXISTS (
          SELECT 1 FROM agent_assignments AS assignment
          WHERE assignment.id = ${id} AND assignment.resumed_from = ${suspensionId}
            AND assignment.run_id IS NULL AND assignment.settled_at IS NULL
        )
      `;
        return suspension;
      }
      if (suspension.resumeRequestedAt != null) return suspension;
      const pending = yield* findPendingSuspension(id);
      if (Option.isNone(pending) || pending.value.id !== suspensionId)
        return yield* new AgentAssignmentRejected({ reason: "resume_unavailable" });
      const resumeRequestedAt = DateTime.formatIso(yield* DateTime.now);
      yield* sql`
      UPDATE agent_assignment_suspensions SET resume_requested_at = ${resumeRequestedAt}
      WHERE id = ${suspensionId}
    `;
      return { ...suspension, resumeRequestedAt };
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const claimResume: AgentAssignments["Service"]["claimResume"] = Effect.fn(
    "AgentAssignments.claimResume",
  )(
    function* (expected, suspension, selection) {
      const assignment = yield* requireAssignment(expected.id);
      const pending = Option.getOrUndefined(yield* findPendingSuspension(assignment.id));
      if (
        pending?.id !== suspension.id ||
        pending.checkpoint == null ||
        (pending.reason === "manual" && pending.resumeRequestedAt == null) ||
        assignment.runId !== expected.runId
      )
        return yield* new AgentAssignmentRejected({ reason: "resume_unavailable" });
      const eligible = Option.getOrUndefined(yield* findEligibleThread(assignment));
      if (eligible?.threadId !== assignment.threadId)
        return yield* new AgentAssignmentRejected({ reason: "agent_unavailable" });
      if (eligible.worktreePath !== expected.worktreePath)
        return yield* new AgentAssignmentRejected({ reason: "checkpoint_unavailable" });
      yield* requireIdleThread(assignment.threadId);
      yield* requirePredecessors(assignment.taskId);
      yield* requireRegisteredRepository(eligible.teamId, eligible.writeRepository);
      const model = yield* Schema.encodeEffect(modelSelectionJson)(selection);
      const now = DateTime.formatIso(yield* DateTime.now);
      const rows = yield* sql`
      UPDATE OR IGNORE agent_assignments
      SET suspended_at = NULL, run_id = NULL, resumed_from = ${pending.id},
        model_selection_json = ${model}, attempt = (
          SELECT MAX(previous.attempt) + 1 FROM agent_assignments AS previous
          WHERE previous.task_id = ${assignment.taskId}
        )
      WHERE id = ${assignment.id} AND run_id = ${pending.runId}
        AND settled_at IS NULL AND suspended_at IS NOT NULL
      RETURNING id
    `;
      if (rows.length === 0)
        return yield* new AgentAssignmentRejected({ reason: "assignment_conflict" });
      yield* sql`UPDATE agent_assignment_suspensions SET resumed_at = ${now} WHERE id = ${pending.id}`;
      return yield* requireAssignment(assignment.id);
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const listSuspensionWork = sql<{
    readonly id: AgentAssignmentId;
    readonly threadId: ThreadId;
    readonly runId: RunId;
  }>`
    SELECT assignment.id, assignment.thread_id AS "threadId", assignment.run_id AS "runId"
    FROM agent_assignments AS assignment
    JOIN orchestration_v2_projection_runs AS run
      ON run.run_id = assignment.run_id AND run.thread_id = assignment.thread_id
    LEFT JOIN agent_assignment_suspensions AS suspension ON suspension.assignment_id = assignment.id
      AND suspension.run_id = run.run_id AND suspension.withdrawn_at IS NULL AND suspension.resumed_at IS NULL
    WHERE assignment.settled_at IS NULL AND assignment.suspended_at IS NULL AND (
      suspension.id IS NOT NULL OR (
        run.status IN ${sql.in(ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES)} AND EXISTS (
          SELECT 1 FROM agent_assignment_admissions AS admission WHERE admission.id = assignment.id
        )
      )
    )
  `.pipe(NodeSqliteClient.readOnly, Effect.mapError(assignmentError));

  const hasSuspensionBarrier = Effect.fn("AgentAssignments.hasSuspensionBarrier")(
    function* (threadId: ThreadId) {
      const rows = yield* sql`
        SELECT 1 FROM agent_assignments AS assignment
        WHERE assignment.thread_id = ${threadId} AND assignment.settled_at IS NULL AND (
          (assignment.run_id IS NULL AND assignment.resumed_from IS NOT NULL) OR EXISTS (
            SELECT 1 FROM agent_assignment_suspensions AS suspension
            WHERE suspension.assignment_id = assignment.id AND suspension.run_id = assignment.run_id
              AND suspension.withdrawn_at IS NULL AND suspension.resumed_at IS NULL
              AND suspension.stop_requested_at IS NOT NULL
          )
        )
        LIMIT 1
      `;
      return rows.length !== 0;
    },
    NodeSqliteClient.readOnly,
    Effect.mapError(assignmentError),
  );

  const requestSuspensionForProviderLimit = Effect.fn(
    "AgentAssignments.requestSuspensionForProviderLimit",
  )(function* (id: AgentAssignmentId, runId: RunId, rootNodeId: string) {
    const now = DateTime.formatIso(yield* DateTime.now);
    yield* sql`
      INSERT INTO agent_assignment_suspensions (
        id, assignment_id, run_id, reason, requested_by, requested_at, checkpoint_deadline_at
      )
      SELECT ${`quota:${runId}`}, assignment.id, ${runId}, 'quota', 'quota-policy', ${now}, ${now}
      FROM agent_assignments AS assignment
      JOIN agent_assignment_admissions AS admission ON admission.id = assignment.id
      WHERE assignment.id = ${id} AND assignment.run_id = ${runId} AND assignment.settled_at IS NULL
        AND 'usage_limit' = (
          SELECT json_extract(item.payload_json, '$.failure.class')
          FROM orchestration_v2_projection_turn_items AS item
          WHERE item.run_id = ${runId} AND item.thread_id = assignment.thread_id
            AND item.node_id = ${rootNodeId} AND item.type = 'error'
          ORDER BY item.ordinal DESC LIMIT 1
        )
      ON CONFLICT DO NOTHING
    `;
  }, Effect.mapError(assignmentError));

  const advanceSuspension: AgentAssignments["Service"]["advanceSuspension"] = Effect.fn(
    "AgentAssignments.advanceSuspension",
  )(
    function* (id, update) {
      const suspension = Option.getOrUndefined(yield* findSuspension(id));
      if (!suspension || suspension.withdrawnAt !== null || suspension.checkpoint !== null)
        return false;
      const assignment = yield* requireAssignment(suspension.assignmentId);
      if (assignment.settledAt !== null || assignment.runId !== suspension.runId) return false;
      if (update.action === "checkpoint") {
        yield* requireIdleThread(assignment.threadId);
        const checkpoint = yield* Schema.encodeEffect(suspensionCheckpointJson)(update.checkpoint);
        yield* sql`
        UPDATE agent_assignments SET suspended_at = ${update.checkpoint.capturedAt}
        WHERE id = ${assignment.id}
      `;
        yield* sql`
        UPDATE agent_assignment_suspensions SET checkpoint_json = ${checkpoint}, block_reason = NULL
        WHERE id = ${id}
      `;
      } else if (update.action === "stop") {
        const now = DateTime.formatIso(yield* DateTime.now);
        yield* sql`
        UPDATE agent_assignment_suspensions SET stop_requested_at = ${now}
        WHERE id = ${id} AND stop_requested_at IS NULL
      `;
      } else if (update.reason !== suspension.blockReason) {
        yield* sql`UPDATE agent_assignment_suspensions SET block_reason = ${update.reason} WHERE id = ${id}`;
      }
      return true;
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const getActive = Effect.fn("AgentAssignments.getActive")(function* (id: AgentAssignmentId) {
    const assignment = yield* requireAssignment(id);
    if (assignment.settledAt !== null) {
      return yield* new AgentAssignmentRejected({ reason: "assignment_unavailable" });
    }
    const eligible = yield* findEligibleThread(assignment);
    if (Option.isNone(eligible) || eligible.value.threadId !== assignment.threadId) {
      return yield* new AgentAssignmentRejected({ reason: "agent_unavailable" });
    }
    const { projectId, teamId, title, delivery, writeRepository, worktreePath } = eligible.value;
    yield* requireRegisteredRepository(teamId, writeRepository);
    const plan = yield* findWorkspace(id);
    return {
      assignment,
      projectId,
      instruction: title,
      delivery,
      writeRepository,
      threadWorkspace: worktreePath,
      workspacePlan: Option.getOrUndefined(plan)?.plan ?? null,
      resumeFrom: Option.getOrNull(yield* findResumeSource(id)),
    } satisfies AgentAssignmentLaunch;
  });

  const getWorkspacePreparation = Effect.fn("AgentAssignments.getWorkspacePreparation")(
    function* (id: AgentAssignmentId) {
      const launch = yield* getActive(id);
      yield* requireIdleThread(launch.assignment.threadId);
      return launch;
    },
    NodeSqliteClient.readOnly,
    Effect.mapError(assignmentError),
  );

  const reserveWorkspace = Effect.fn("AgentAssignments.reserveWorkspace")(
    function* (id: AgentAssignmentId, workspace: WorkspacePlan) {
      const launch = yield* getActive(id);
      yield* requireIdleThread(launch.assignment.threadId);
      if (launch.workspacePlan !== null) {
        if (equivalentWorkspacePlans(launch.workspacePlan, workspace)) return launch.workspacePlan;
        return yield* new AgentAssignmentRejected({ reason: "resource_conflict" });
      }
      if (launch.writeRepository === null || launch.threadWorkspace !== workspace.previousPath) {
        return yield* new AgentAssignmentRejected({ reason: "workspace_changed" });
      }
      const plan = yield* encodeWorkspacePlan(workspace);
      const reserved = yield* sql`
        UPDATE OR IGNORE agent_assignments
        SET worktree_path = ${workspace.worktreePath}, workspace_plan_json = ${plan}
        WHERE id = ${id} AND run_id IS NULL AND worktree_path IS NULL
        RETURNING id
      `;
      if (reserved.length === 0) {
        return yield* new AgentAssignmentRejected({ reason: "resource_conflict" });
      }
      return workspace;
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const getLaunch = Effect.fn("AgentAssignments.getLaunch")(
    function* (id: AgentAssignmentId) {
      const launch = yield* getActive(id);
      if (
        launch.threadWorkspace !== launch.assignment.worktreePath ||
        (launch.writeRepository !== null && launch.workspacePlan === null)
      ) {
        return yield* new AgentAssignmentRejected({ reason: "workspace_changed" });
      }
      return launch;
    },
    NodeSqliteClient.readOnly,
    Effect.mapError(assignmentError),
  );

  const getWorkspaceRelease = Effect.fn("AgentAssignments.getWorkspaceRelease")(
    function* (id: AgentAssignmentId) {
      const assignment = yield* requireAssignment(id);
      if (assignment.settledAt === null) {
        return yield* new AgentAssignmentRejected({ reason: "workspace_in_use" });
      }
      return Option.getOrNull(yield* findWorkspaceRelease(id));
    },
    NodeSqliteClient.readOnly,
    Effect.mapError(assignmentError),
  );

  const assertWorkspaceDetachable = Effect.fn("AgentAssignments.assertWorkspaceDetachable")(
    function* (id: AgentAssignmentId) {
      const release = yield* getWorkspaceRelease(id);
      if (release === null || release.result?.status === "removed") {
        return yield* new AgentAssignmentRejected({ reason: "assignment_unavailable" });
      }
      const blocked = yield* sql`
        SELECT 1 WHERE EXISTS (
          SELECT 1 FROM agent_assignments
          WHERE thread_id = ${release.threadId} AND settled_at IS NULL
        ) OR EXISTS (
          SELECT 1 FROM pending_settle_scripts WHERE thread_id = ${release.threadId}
        )
      `;
      if (blocked.length > 0) {
        return yield* new AgentAssignmentRejected({ reason: "workspace_in_use" });
      }
    },
    NodeSqliteClient.readOnly,
    Effect.mapError(assignmentError),
  );

  const recordWorkspaceRelease = Effect.fn("AgentAssignments.recordWorkspaceRelease")(
    function* (id: AgentAssignmentId, result: WorkspaceReleaseResult) {
      const release = yield* getWorkspaceRelease(id);
      if (release === null) {
        return yield* new AgentAssignmentRejected({ reason: "resource_conflict" });
      }
      if (release.result?.status === "removed") return release.result;
      const encoded = yield* encodeWorkspaceRelease(result);
      yield* sql`
        UPDATE agent_assignments SET workspace_release_json = ${encoded} WHERE id = ${id}
      `;
      return result;
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const settle = Effect.fn("AgentAssignments.settle")(
    function* (id: AgentAssignmentId, outcome: AgentAssignmentOutcome) {
      const assignment = yield* requireAssignment(id);
      if (assignment.outcome === outcome) return assignment;
      if (assignment.settledAt !== null) {
        return yield* new AgentAssignmentRejected({ reason: "assignment_unavailable" });
      }
      const settledAt = DateTime.formatIso(yield* DateTime.now);
      let result: AgentAssignment["result"] = null;
      if (outcome === "completed") {
        const task = yield* findTask(assignment.taskId);
        const run = yield* findCompletedRun(assignment);
        if (Option.isNone(task) || Option.isNone(run))
          return yield* new AgentAssignmentRejected({ reason: "result_unavailable" });
        if (task.value.delivery === null) yield* requireIdleThread(assignment.threadId);
        result = run.value.result;
        if (
          task.value.delivery !== null &&
          (result === null ||
            Result.isFailure(
              yield* checkOutputValue(task.value.delivery.resultSchema, result.value),
            ))
        )
          return yield* new AgentAssignmentRejected({ reason: "result_unavailable" });
        const rows = yield* sql`
          UPDATE agent_tasks SET completed_at = ${settledAt}
          WHERE id = ${assignment.taskId} AND completed_at IS NULL
          RETURNING id
        `;
        if (rows.length === 0) {
          return yield* new AgentAssignmentRejected({ reason: "result_unavailable" });
        }
      } else {
        yield* requireIdleThread(assignment.threadId);
      }
      const encodedResult = result === null ? null : yield* Schema.encodeEffect(resultJson)(result);
      yield* sql`
        UPDATE agent_assignments
        SET outcome = ${outcome}, settled_at = ${settledAt}, result_json = ${encodedResult}
        WHERE id = ${id}
      `;
      return { ...assignment, outcome, settledAt, result };
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const completeFromRun = Effect.fn("AgentAssignments.completeFromRun")(function* (run?: {
    readonly threadId: ThreadId;
    readonly runId: RunId;
  }) {
    const candidates = yield* sql<{
      readonly id: AgentAssignmentId;
      readonly outcome: AgentAssignmentOutcome;
    }>`
      SELECT assignment.id, CASE run.status
        WHEN 'completed' THEN 'completed'
        WHEN 'failed' THEN 'failed'
        ELSE 'cancelled'
      END AS outcome
      FROM agent_assignments AS assignment
      JOIN agent_tasks AS task ON task.id = assignment.task_id
      JOIN orchestration_v2_projection_runs AS run
        ON run.run_id = assignment.run_id AND run.thread_id = assignment.thread_id
      LEFT JOIN agent_assignment_admissions AS admission ON admission.id = assignment.id
      WHERE assignment.settled_at IS NULL AND assignment.suspended_at IS NULL AND (
        (run.status = 'completed' AND (
          (task.delivery_json IS NOT NULL AND json_type(run.payload_json, '$.output') = 'object') OR
          (task.delivery_json IS NULL AND admission.id IS NOT NULL)
        )) OR (
          admission.id IS NOT NULL AND run.status IN ('failed', 'cancelled', 'interrupted', 'rolled_back')
          AND NOT EXISTS (
            SELECT 1 FROM agent_assignment_suspensions AS suspension
            WHERE suspension.assignment_id = assignment.id AND suspension.run_id = run.run_id
              AND suspension.withdrawn_at IS NULL AND suspension.resumed_at IS NULL
          )
        )
      )
        ${run === undefined ? sql`` : sql`AND assignment.run_id = ${run.runId} AND assignment.thread_id = ${run.threadId}`}
    `.pipe(Effect.mapError((cause) => new AgentAssignmentStorageError({ cause })));
    for (const { id, outcome } of candidates) {
      yield* settle(id, outcome).pipe(
        Effect.catchTags({ AgentAssignmentRejected: () => Effect.void }),
      );
    }
  });

  const requireApprovedCandidate: AgentAssignments["Service"]["requireApprovedCandidate"] =
    Effect.fn("AgentAssignments.requireApprovedCandidate")(function* ({
      taskId,
      assignmentId,
      revision,
      commitSha,
    }) {
      const candidate = Option.getOrUndefined(yield* getCandidate(taskId, null));
      if (
        candidate?.assignmentId !== assignmentId ||
        candidate.revision !== revision ||
        candidate.commitSha !== commitSha
      ) {
        return yield* new AgentAssignmentRejected({ reason: "candidate_changed" });
      }
      if (
        !["review", "qa"].every((kind) =>
          candidate.attestations.some(
            (attestation) => attestation.kind === kind && attestation.verdict === "passed",
          ),
        )
      ) {
        return yield* new AgentAssignmentRejected({ reason: "candidate_not_approved" });
      }
    });

  const publishCandidate = Effect.fn("AgentAssignments.publishCandidate")(
    function* (input: PublishAgentCandidate, actor: string) {
      const author = yield* requireAssignment(input.assignmentId);
      const task = Option.getOrUndefined(yield* findTask(author.taskId));
      if (task === undefined || task.writeRepository === null || author.outcome !== "completed") {
        return yield* new AgentAssignmentRejected({ reason: "candidate_unavailable" });
      }
      const revision = (input.expectedRevision ?? 0) + 1;
      const existing = Option.getOrUndefined(yield* getCandidate(task.id, revision));
      if (existing?.assignmentId === input.assignmentId && existing.commitSha === input.commitSha) {
        return existing;
      }
      const current = Option.getOrUndefined(
        yield* findCandidateRevision({ taskId: task.id, revision: null }),
      );
      if ((current?.revision ?? null) !== input.expectedRevision) {
        return yield* new AgentAssignmentRejected({ reason: "candidate_changed" });
      }
      const publishedAt = DateTime.formatIso(yield* DateTime.now);
      yield* sql`
        INSERT INTO agent_candidate_revisions
          (task_id, revision, commit_sha, assignment_id, published_by, published_at)
        VALUES (${task.id}, ${revision}, ${input.commitSha}, ${input.assignmentId}, ${actor}, ${publishedAt})
      `;
      return {
        taskId: task.id,
        revision,
        commitSha: input.commitSha,
        assignmentId: input.assignmentId,
        publishedBy: actor,
        publishedAt,
        attestations: [],
      };
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  const recordCandidateAttestation = Effect.fn("AgentAssignments.recordCandidateAttestation")(
    function* (input: {
      readonly assignmentId: AgentAssignmentId;
      readonly candidateRevision: number;
      readonly evidenceAssignmentId: AgentAssignmentId;
    }) {
      const author = yield* requireAssignment(input.assignmentId);
      const candidate = Option.getOrUndefined(yield* getCandidate(author.taskId, null));
      if (candidate?.revision !== input.candidateRevision || candidate.assignmentId !== author.id) {
        return yield* new AgentAssignmentRejected({ reason: "candidate_changed" });
      }
      const evidence = yield* requireAssignment(input.evidenceAssignmentId);
      const task = Option.getOrUndefined(yield* findTask(evidence.taskId));
      const authorTask = Option.getOrUndefined(yield* findTask(author.taskId));
      if (
        evidence.outcome !== "completed" ||
        evidence.result === null ||
        evidence.agentId === author.agentId ||
        task === undefined ||
        task.teamId !== authorTask?.teamId ||
        task.writeRepository !== null ||
        task.delivery === null
      ) {
        return yield* new AgentAssignmentRejected({ reason: "candidate_evidence_invalid" });
      }
      const verdict = Option.getOrUndefined(decodeCandidateVerdict(evidence.result.value));
      if (
        verdict?.taskId !== candidate.taskId ||
        verdict.revision !== candidate.revision ||
        verdict.commitSha !== candidate.commitSha
      ) {
        return yield* new AgentAssignmentRejected({ reason: "candidate_evidence_invalid" });
      }
      const slot = candidate.attestations.find((attestation) => attestation.kind === verdict.kind);
      if (slot?.assignmentId === evidence.id) return slot;
      if (candidate.attestations.some((attestation) => attestation.agentId === evidence.agentId)) {
        return yield* new AgentAssignmentRejected({ reason: "candidate_evidence_invalid" });
      }
      if (slot)
        return yield* new AgentAssignmentRejected({ reason: "candidate_attestation_recorded" });
      const recordedAt = DateTime.formatIso(yield* DateTime.now);
      yield* sql`
        INSERT INTO agent_candidate_attestations
          (task_id, revision, kind, verdict, assignment_id, agent_id, recorded_at)
        VALUES (${candidate.taskId}, ${candidate.revision}, ${verdict.kind}, ${verdict.verdict},
          ${evidence.id}, ${evidence.agentId}, ${recordedAt})
      `;
      return { ...verdict, assignmentId: evidence.id, agentId: evidence.agentId, recordedAt };
    },
    sql.withTransaction,
    Effect.mapError(assignmentError),
  );

  return AgentAssignments.of({
    createTask,
    getTask: Effect.fn("AgentAssignments.getTask")(
      findTask,
      NodeSqliteClient.readOnly,
      Effect.mapError(assignmentError),
    ),
    claim,
    getAdmission: Effect.fn("AgentAssignments.getAdmission")(
      findAdmission,
      NodeSqliteClient.readOnly,
      Effect.mapError(assignmentError),
    ),
    recordAdmission,
    listPendingAdmissions,
    hasOccupiedSlot,
    markSlotWaits,
    cancelAdmission,
    unblocksTask,
    getAssignment: Effect.fn("AgentAssignments.getAssignment")(
      findAssignment,
      NodeSqliteClient.readOnly,
      Effect.mapError(assignmentError),
    ),
    getPendingSuspension: Effect.fn("AgentAssignments.getPendingSuspension")(
      findPendingSuspension,
      NodeSqliteClient.readOnly,
      Effect.mapError(assignmentError),
    ),
    listSuspensionWork,
    getResumeSource: Effect.fn("AgentAssignments.getResumeSource")(
      findResumeSource,
      NodeSqliteClient.readOnly,
      Effect.mapError(assignmentError),
    ),
    requestResume,
    claimResume,
    hasSuspensionBarrier,
    requestSuspensionForProviderLimit,
    advanceSuspension,
    requestSuspension,
    withdrawManualSuspension,
    getCandidate,
    requireApprovedCandidate,
    publishCandidate,
    recordCandidateAttestation,
    getLaunch,
    getWorkspacePreparation,
    reserveWorkspace,
    linkRun,
    getWorkspaceRelease,
    assertWorkspaceDetachable,
    recordWorkspaceRelease,
    settle,
    completeFromRun,
  });
});

export const layer = Layer.effect(AgentAssignments, make);
