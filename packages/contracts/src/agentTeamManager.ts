import * as Schema from "effect/Schema";
import * as Struct from "effect/Struct";

import {
  AgentAssignment,
  AgentAssignmentId,
  AgentAssignmentPriority,
  AgentAssignmentSuspension,
  AgentAssignmentSuspensionId,
  AgentCandidate,
  AgentCandidateAttestation,
  ClaimAgentAssignment,
  CreateAgentTask,
  PublishAgentCandidate,
} from "./agentAssignment.ts";
import {
  AgentProfile,
  AgentProfileRevision,
  AgentTeam,
  TeamAgent,
  TeamAgentId,
} from "./agentProfile.ts";
import { IsoDateTime, PositiveInt, RunId, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";
import { ProviderInstanceId } from "./providerInstance.ts";
import { ServerProviderUsageWindow } from "./providerUsageLimits.ts";
import { PullRequestRef } from "./pullRequest.ts";

export class AgentTeamManagerError extends Schema.TaggedError<AgentTeamManagerError>()(
  "AgentTeamManagerError",
  { code: Schema.Literals(["denied", "invalid", "unavailable"]), message: Schema.String },
) {}

const NewAgent = Schema.Struct({
  id: TeamAgentId,
  name: TrimmedNonEmptyString,
  profile: AgentProfile,
});

export const AgentTeamBootstrap = Schema.Struct({
  team: AgentTeam,
  root: NewAgent,
  threadId: ThreadId,
});
export type AgentTeamBootstrap = typeof AgentTeamBootstrap.Type;

export const AgentTeamManagerRead = Schema.Union([
  Schema.Struct({
    action: Schema.Literal("profile"),
    agentId: TeamAgentId,
    revision: Schema.optionalKey(PositiveInt),
  }),
  Schema.Struct({ action: Schema.Literal("assignment"), assignmentId: AgentAssignmentId }),
  Schema.Struct({
    action: Schema.Literal("candidate"),
    assignmentId: AgentAssignmentId,
    revision: Schema.optionalKey(PositiveInt),
  }),
  Schema.Struct({ action: Schema.Literal("provider_capacity"), agentId: TeamAgentId }),
]);
export type AgentTeamManagerRead = typeof AgentTeamManagerRead.Type;

const ProviderCapacityWindow = Schema.Struct({
  id: ServerProviderUsageWindow.fields.id,
  usedPercent: ServerProviderUsageWindow.fields.usedPercent,
  observedAt: IsoDateTime,
});

export const AgentProviderCapacity = Schema.Struct({
  instanceId: ProviderInstanceId,
  model: TrimmedNonEmptyString,
  band: Schema.Literals(["ordinary", "reserved", "paused", "unknown", "unavailable"]),
  reason: Schema.Literals([
    "within_budget",
    "reserved_budget",
    "quota_ceiling",
    "spend_cap",
    "quota_missing",
    "quota_stale",
    "stale_above_threshold",
    "usage_access_required",
    "provider_unavailable",
    "profile_incompatible",
  ]),
  window: Schema.optionalKey(ProviderCapacityWindow),
  nextCheckAt: Schema.optionalKey(IsoDateTime),
});
export type AgentProviderCapacity = typeof AgentProviderCapacity.Type;

export const AgentAssignmentWaitReason = Schema.Literals([
  "queued",
  "slot_busy",
  "task_waiting",
  "task_unavailable",
  "agent_unavailable",
  "manager_unavailable",
  "thread_busy",
  "assignment_conflict",
  "repository_unavailable",
  "launch_failed",
  "checkpoint_unavailable",
]);
export type AgentAssignmentWaitReason = typeof AgentAssignmentWaitReason.Type;

export const AgentAssignmentAdmission = Schema.Struct({
  ...ClaimAgentAssignment.fields,
  priority: AgentAssignmentPriority,
  requestedAt: IsoDateTime,
  waitCapacity: Schema.NullOr(AgentProviderCapacity),
  waitReason: Schema.optionalKey(Schema.NullOr(AgentAssignmentWaitReason)),
  cancelledAt: Schema.NullOr(IsoDateTime),
});
export type AgentAssignmentAdmission = typeof AgentAssignmentAdmission.Type;

export const AgentTeamManagerWrite = Schema.Union([
  Schema.Struct({ action: Schema.Literal("create_agent"), agent: NewAgent }),
  Schema.Struct({
    action: Schema.Literal("revise_profile"),
    agentId: TeamAgentId,
    expectedRevision: PositiveInt,
    profile: AgentProfile,
  }),
  Schema.Struct({
    action: Schema.Literal("adopt_thread"),
    agentId: TeamAgentId,
    threadId: ThreadId,
  }),
  Schema.Struct({
    action: Schema.Literal("release_thread"),
    agentId: TeamAgentId,
    threadId: ThreadId,
  }),
  Schema.Struct({
    action: Schema.Literal("assign"),
    agentId: TeamAgentId,
    assignmentId: AgentAssignmentId,
    task: CreateAgentTask.mapFields(Struct.omit(["teamId"])),
    priority: Schema.optionalKey(AgentAssignmentPriority),
  }),
  Schema.Struct({
    action: Schema.Literal("cancel_admission"),
    assignmentId: AgentAssignmentId,
  }),
  Schema.Struct({
    action: Schema.Literal("request_suspension"),
    assignmentId: AgentAssignmentId,
    suspensionId: AgentAssignmentSuspensionId,
    runId: RunId,
  }),
  Schema.Struct({
    action: Schema.Literal("withdraw_suspension"),
    assignmentId: AgentAssignmentId,
    suspensionId: AgentAssignmentSuspensionId,
  }),
  Schema.Struct({
    action: Schema.Literal("resume_assignment"),
    assignmentId: AgentAssignmentId,
    suspensionId: AgentAssignmentSuspensionId,
  }),
  Schema.Struct({
    action: Schema.Literal("publish_candidate"),
    ...PublishAgentCandidate.fields,
  }),
  Schema.Struct({
    action: Schema.Literal("record_candidate_attestation"),
    assignmentId: AgentAssignmentId,
    candidateRevision: PositiveInt,
    evidenceAssignmentId: AgentAssignmentId,
  }),
  Schema.Struct({
    action: Schema.Literal("integrate_candidate"),
    assignmentId: AgentAssignmentId,
    candidateRevision: PositiveInt,
    commitSha: PublishAgentCandidate.fields.commitSha,
    pullRequest: PullRequestRef.mapFields(Struct.pick(["host", "repository", "number"])),
  }),
]);
export type AgentTeamManagerWrite = typeof AgentTeamManagerWrite.Type;

export const AgentTeamManagerReadResult = Schema.Union([
  Schema.Struct({ agent: TeamAgent, revision: AgentProfileRevision }),
  Schema.Struct({
    assignment: AgentAssignment,
    pendingSuspension: Schema.optionalKey(AgentAssignmentSuspension),
    admission: Schema.optionalKey(AgentAssignmentAdmission),
  }),
  Schema.Struct({
    capacity: AgentProviderCapacity,
    alternativeCapacity: Schema.optionalKey(Schema.Array(AgentProviderCapacity)),
  }),
  Schema.Struct({ candidate: Schema.NullOr(AgentCandidate) }),
  Schema.Struct({ admission: AgentAssignmentAdmission }),
]);
export type AgentTeamManagerReadResult = typeof AgentTeamManagerReadResult.Type;

export const AgentTeamManagerWriteResult = Schema.Union([
  Schema.Struct({ agent: TeamAgent }),
  Schema.Struct({ revision: AgentProfileRevision }),
  Schema.Struct({ assignment: AgentAssignment }),
  Schema.Struct({ suspension: AgentAssignmentSuspension }),
  Schema.Struct({ candidate: AgentCandidate }),
  Schema.Struct({ attestation: AgentCandidateAttestation }),
  Schema.Struct({ admission: AgentAssignmentAdmission }),
  Schema.Struct({
    integration: Schema.Struct({
      candidateRevision: PositiveInt,
      commitSha: PublishAgentCandidate.fields.commitSha,
      url: TrimmedNonEmptyString,
    }),
  }),
]);
export type AgentTeamManagerWriteResult = typeof AgentTeamManagerWriteResult.Type;

export const AgentTeamManagerReadRpcInput = Schema.Struct({
  managerThreadId: ThreadId,
  request: AgentTeamManagerRead,
});
export const AgentTeamManagerWriteRpcInput = Schema.Struct({
  managerThreadId: ThreadId,
  request: AgentTeamManagerWrite,
});
