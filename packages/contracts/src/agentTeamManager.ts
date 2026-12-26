import * as Schema from "effect/Schema";
import * as Struct from "effect/Struct";

import { AgentAssignment, AgentAssignmentId, CreateAgentTask } from "./agentAssignment.ts";
import {
  AgentProfile,
  AgentProfileRevision,
  AgentTeam,
  TeamAgent,
  TeamAgentId,
} from "./agentProfile.ts";
import { PositiveInt, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";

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
]);
export type AgentTeamManagerRead = typeof AgentTeamManagerRead.Type;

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
  }),
]);
export type AgentTeamManagerWrite = typeof AgentTeamManagerWrite.Type;

export const AgentTeamManagerReadResult = Schema.Union([
  Schema.Struct({ agent: TeamAgent, revision: AgentProfileRevision }),
  Schema.Struct({ assignment: AgentAssignment }),
]);
export type AgentTeamManagerReadResult = typeof AgentTeamManagerReadResult.Type;

export const AgentTeamManagerWriteResult = Schema.Union([
  Schema.Struct({ agent: TeamAgent }),
  Schema.Struct({ revision: AgentProfileRevision }),
  Schema.Struct({ assignment: AgentAssignment }),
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
