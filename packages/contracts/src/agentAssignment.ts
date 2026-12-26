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

export const AgentTaskId = TrimmedNonEmptyString.pipe(Schema.brand("AgentTaskId"));
export type AgentTaskId = typeof AgentTaskId.Type;

export const AgentAssignmentId = TrimmedNonEmptyString.pipe(Schema.brand("AgentAssignmentId"));
export type AgentAssignmentId = typeof AgentAssignmentId.Type;

export const AGENT_ASSIGNMENT_MESSAGE_PREFIX = "message:agent-assignment:";

export function assignmentIdForMessage(messageId: MessageId): AgentAssignmentId | undefined {
  if (!messageId.startsWith(AGENT_ASSIGNMENT_MESSAGE_PREFIX)) return undefined;
  const remainder = messageId.slice(AGENT_ASSIGNMENT_MESSAGE_PREFIX.length);
  return remainder.trim() === remainder && remainder !== ""
    ? AgentAssignmentId.make(remainder)
    : undefined;
}

export const CreateAgentTask = Schema.Struct({
  id: AgentTaskId,
  teamId: AgentTeamId,
  title: TrimmedNonEmptyString,
  writeRepository: Schema.NullOr(TrimmedNonEmptyString),
  predecessors: Schema.Array(AgentTaskId),
});
export type CreateAgentTask = typeof CreateAgentTask.Type;

export const AgentTask = Schema.Struct({
  ...CreateAgentTask.fields,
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
});
export type AgentAssignment = typeof AgentAssignment.Type;
