import * as Schema from "effect/Schema";

import {
  IsoDateTime,
  PositiveInt,
  ProjectId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { ModelSelection } from "./modelSelection.ts";

export const AgentTeamId = TrimmedNonEmptyString.pipe(Schema.brand("AgentTeamId"));
export type AgentTeamId = typeof AgentTeamId.Type;

export const TeamAgentId = TrimmedNonEmptyString.pipe(Schema.brand("TeamAgentId"));
export type TeamAgentId = typeof TeamAgentId.Type;

export const AgentTeam = Schema.Struct({
  id: AgentTeamId,
  projectId: ProjectId,
  name: TrimmedNonEmptyString,
});
export type AgentTeam = typeof AgentTeam.Type;

export const TeamAgent = Schema.Struct({
  id: TeamAgentId,
  teamId: AgentTeamId,
  name: TrimmedNonEmptyString,
  managerId: Schema.NullOr(TeamAgentId),
  threadId: Schema.NullOr(ThreadId),
  currentRevision: PositiveInt,
  retiredAt: Schema.NullOr(IsoDateTime),
});
export type TeamAgent = typeof TeamAgent.Type;

const ContextRevision = Schema.Struct({
  reference: TrimmedNonEmptyString,
  revision: TrimmedNonEmptyString,
  text: Schema.optionalKey(TrimmedNonEmptyString),
});

export const AgentProfile = Schema.Struct({
  instructions: TrimmedNonEmptyString,
  instructionRequirement: Schema.Literals(["system", "application"]),
  projectContext: Schema.optionalKey(ContextRevision),
  teamContext: Schema.optionalKey(ContextRevision),
  modelSelection: ModelSelection,
  alternativeModelSelections: Schema.optionalKey(Schema.Array(ModelSelection)),
  humanChannel: Schema.Literals(["direct", "manager", "none"]),
  outputMode: Schema.Literals(["text", "structured"]),
  nativeTools: Schema.Array(TrimmedNonEmptyString),
  teamMcpServers: Schema.Array(TrimmedNonEmptyString),
});
export type AgentProfile = typeof AgentProfile.Type;

export const AgentProfileRevision = Schema.Struct({
  agentId: TeamAgentId,
  revision: PositiveInt,
  profile: AgentProfile,
  createdAt: IsoDateTime,
  createdBy: TrimmedNonEmptyString,
});
export type AgentProfileRevision = typeof AgentProfileRevision.Type;
