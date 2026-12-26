import * as Schema from "effect/Schema";

import { AgentTeamId, TeamAgentId } from "./agentProfile.ts";
import {
  IsoDateTime,
  MessageId,
  PositiveInt,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { OrchestrationV2RunOutput } from "./orchestrationV2.ts";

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

export const AgentAssignmentSuspension = Schema.Struct({
  ...RequestAgentAssignmentSuspension.fields,
  requestedAt: IsoDateTime,
  checkpointDeadlineAt: IsoDateTime,
  withdrawnAt: Schema.NullOr(IsoDateTime),
  withdrawnBy: Schema.NullOr(TrimmedNonEmptyString),
});
export type AgentAssignmentSuspension = typeof AgentAssignmentSuspension.Type;

export const AGENT_ASSIGNMENT_MESSAGE_PREFIX = "message:agent-assignment:";

export function assignmentIdForMessage(messageId: MessageId): AgentAssignmentId | undefined {
  if (!messageId.startsWith(AGENT_ASSIGNMENT_MESSAGE_PREFIX)) return undefined;
  const remainder = messageId.slice(AGENT_ASSIGNMENT_MESSAGE_PREFIX.length);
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

export const AgentAssignmentOutcome = Schema.Literals(["completed", "failed", "cancelled"]);
export type AgentAssignmentOutcome = typeof AgentAssignmentOutcome.Type;

export const AgentAssignment = Schema.Struct({
  ...ClaimAgentAssignment.fields,
  threadId: ThreadId,
  messageId: MessageId,
  profileRevision: PositiveInt,
  attempt: PositiveInt,
  worktreePath: Schema.NullOr(TrimmedNonEmptyString),
  runId: Schema.NullOr(RunId),
  claimedAt: IsoDateTime,
  outcome: Schema.NullOr(AgentAssignmentOutcome),
  settledAt: Schema.NullOr(IsoDateTime),
  result: Schema.NullOr(OrchestrationV2RunOutput),
});
export type AgentAssignment = typeof AgentAssignment.Type;
