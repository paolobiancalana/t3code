import * as Schema from "effect/Schema";

import { AgentTeamId, TeamAgentId } from "./agentProfile.ts";
import {
  CheckpointRef,
  IsoDateTime,
  MessageId,
  PositiveInt,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { OrchestrationV2RunOutput } from "./orchestrationV2.ts";
import { ModelSelection } from "./modelSelection.ts";

export const AgentTaskId = TrimmedNonEmptyString.pipe(Schema.brand("AgentTaskId"));
export type AgentTaskId = typeof AgentTaskId.Type;

export const AgentAssignmentId = TrimmedNonEmptyString.pipe(Schema.brand("AgentAssignmentId"));
export type AgentAssignmentId = typeof AgentAssignmentId.Type;

export const AgentAssignmentSuspensionId = TrimmedNonEmptyString.pipe(
  Schema.brand("AgentAssignmentSuspensionId"),
);
export type AgentAssignmentSuspensionId = typeof AgentAssignmentSuspensionId.Type;

export const RequestAgentAssignmentSuspension = Schema.Struct({
  id: AgentAssignmentSuspensionId,
  assignmentId: AgentAssignmentId,
  runId: RunId,
  reason: Schema.Literals(["manual", "quota"]),
  requestedBy: TrimmedNonEmptyString,
});
export type RequestAgentAssignmentSuspension = typeof RequestAgentAssignmentSuspension.Type;

export const AgentSuspensionCheckpoint = Schema.Struct({
  ref: CheckpointRef,
  worktreePath: TrimmedNonEmptyString,
  capturedAt: IsoDateTime,
});
export type AgentSuspensionCheckpoint = typeof AgentSuspensionCheckpoint.Type;

export const AgentAssignmentSuspension = Schema.Struct({
  ...RequestAgentAssignmentSuspension.fields,
  requestedAt: IsoDateTime,
  checkpointDeadlineAt: IsoDateTime,
  withdrawnAt: Schema.NullOr(IsoDateTime),
  withdrawnBy: Schema.NullOr(TrimmedNonEmptyString),
  stopRequestedAt: Schema.optionalKey(Schema.NullOr(IsoDateTime)),
  checkpoint: Schema.optionalKey(Schema.NullOr(AgentSuspensionCheckpoint)),
  blockReason: Schema.optionalKey(Schema.NullOr(TrimmedNonEmptyString)),
  resumeRequestedAt: Schema.optionalKey(Schema.NullOr(IsoDateTime)),
  resumedAt: Schema.optionalKey(Schema.NullOr(IsoDateTime)),
});
export type AgentAssignmentSuspension = typeof AgentAssignmentSuspension.Type;

export const AGENT_ASSIGNMENT_MESSAGE_PREFIX = "message:agent-assignment:";
export const AGENT_ASSIGNMENT_RESUME_PREFIX = "message:agent-assignment-resume:";
export const AGENT_ASSIGNMENT_BRANCH_PREFIX = "t3-agent/";

export function isAgentAssignmentIdentifier(id: string): boolean {
  return (
    id.startsWith(AGENT_ASSIGNMENT_MESSAGE_PREFIX) || id.startsWith(AGENT_ASSIGNMENT_RESUME_PREFIX)
  );
}

export function assignmentIdForMessage(messageId: MessageId): AgentAssignmentId | undefined {
  const resumed = messageId.startsWith(AGENT_ASSIGNMENT_RESUME_PREFIX);
  if (!resumed && !messageId.startsWith(AGENT_ASSIGNMENT_MESSAGE_PREFIX)) return undefined;
  const prefix = resumed ? AGENT_ASSIGNMENT_RESUME_PREFIX : AGENT_ASSIGNMENT_MESSAGE_PREFIX;
  const suffix = messageId.slice(prefix.length);
  const separator = suffix.indexOf(":");
  if (resumed && (separator === -1 || !/^[1-9][0-9]*$/.test(suffix.slice(0, separator)))) {
    return undefined;
  }
  const remainder = resumed ? suffix.slice(separator + 1) : suffix;
  return remainder.trim() === remainder && remainder !== ""
    ? AgentAssignmentId.make(remainder)
    : undefined;
}

const JsonSchema = Schema.Record(Schema.String, Schema.Json);

export const AgentTaskDelivery = Schema.Struct({
  version: Schema.Literal(1),
  inputSchema: JsonSchema,
  input: Schema.Json,
  resultSchema: JsonSchema,
});
export type AgentTaskDelivery = typeof AgentTaskDelivery.Type;

export const CreateAgentTask = Schema.Struct({
  id: AgentTaskId,
  teamId: AgentTeamId,
  title: TrimmedNonEmptyString,
  writeRepository: Schema.NullOr(TrimmedNonEmptyString),
  predecessors: Schema.Array(AgentTaskId),
  delivery: Schema.optional(AgentTaskDelivery),
});
export type CreateAgentTask = typeof CreateAgentTask.Type;

export const AgentTask = Schema.Struct({
  ...CreateAgentTask.fields,
  delivery: Schema.NullOr(AgentTaskDelivery),
  completedAt: Schema.NullOr(IsoDateTime),
  createdAt: IsoDateTime,
});
export type AgentTask = typeof AgentTask.Type;

export const ClaimAgentAssignment = Schema.Struct({
  id: AgentAssignmentId,
  taskId: AgentTaskId,
  agentId: TeamAgentId,
  assignedBy: TrimmedNonEmptyString,
});
export type ClaimAgentAssignment = typeof ClaimAgentAssignment.Type;

export const AgentAssignmentPriority = Schema.Literals(["ordinary", "review", "qa", "unblock"]);
export type AgentAssignmentPriority = typeof AgentAssignmentPriority.Type;

export const AgentAssignmentOutcome = Schema.Literals(["completed", "failed", "cancelled"]);
export type AgentAssignmentOutcome = typeof AgentAssignmentOutcome.Type;

export const AgentAssignment = Schema.Struct({
  ...ClaimAgentAssignment.fields,
  threadId: ThreadId,
  messageId: MessageId,
  profileRevision: PositiveInt,
  modelSelection: Schema.optionalKey(Schema.NullOr(ModelSelection)),
  attempt: PositiveInt,
  worktreePath: Schema.NullOr(TrimmedNonEmptyString),
  runId: Schema.NullOr(RunId),
  claimedAt: IsoDateTime,
  outcome: Schema.NullOr(AgentAssignmentOutcome),
  settledAt: Schema.NullOr(IsoDateTime),
  result: Schema.NullOr(OrchestrationV2RunOutput),
});
export type AgentAssignment = typeof AgentAssignment.Type;

const CandidateCommitSha = Schema.String.check(Schema.isPattern(/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/));

export const PublishAgentCandidate = Schema.Struct({
  assignmentId: AgentAssignmentId,
  commitSha: CandidateCommitSha,
  expectedRevision: Schema.NullOr(PositiveInt),
});
export type PublishAgentCandidate = typeof PublishAgentCandidate.Type;

const AgentCandidateRevision = Schema.Struct({
  taskId: AgentTaskId,
  revision: PositiveInt,
  commitSha: CandidateCommitSha,
});

export const AgentCandidateVerdict = Schema.Struct({
  ...AgentCandidateRevision.fields,
  kind: Schema.Literals(["review", "qa"]),
  verdict: Schema.Literals(["passed", "failed"]),
});

export const AgentCandidateAttestation = Schema.Struct({
  ...AgentCandidateVerdict.fields,
  assignmentId: AgentAssignmentId,
  agentId: TeamAgentId,
  recordedAt: IsoDateTime,
});
export type AgentCandidateAttestation = typeof AgentCandidateAttestation.Type;

export const AgentCandidate = Schema.Struct({
  ...AgentCandidateRevision.fields,
  assignmentId: AgentAssignmentId,
  publishedBy: TrimmedNonEmptyString,
  publishedAt: IsoDateTime,
  attestations: Schema.Array(AgentCandidateAttestation),
});
export type AgentCandidate = typeof AgentCandidate.Type;
