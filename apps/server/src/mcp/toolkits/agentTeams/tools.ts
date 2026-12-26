import {
  AgentTeamManagerRead,
  AgentTeamManagerReadResult,
  AgentTeamManagerWrite,
  AgentTeamManagerWriteResult,
} from "@t3tools/contracts/agentTeamManager";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as AgentTeamManager from "../../../agentTeams/AgentTeamManager.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const common = {
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [McpInvocationContext.McpInvocationContext, AgentTeamManager.AgentTeamManager],
};

export const AgentTeamToolkit = Toolkit.make(
  Tool.make("t3_agent_team_read", {
    ...common,
    description:
      "Read an agent's profile or provider quota band, a direct report's assignment, admission wait or pending suspension, or a candidate revision with review and QA attestations.",
    parameters: Schema.Struct({ request: AgentTeamManagerRead }),
    success: AgentTeamManagerReadResult,
  })
    .annotate(Tool.Title, "Read agent team work")
    .annotate(Tool.Readonly, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWithoutAgentProfile),
  Tool.make("t3_agent_team_write", {
    ...common,
    description:
      "Manage direct reports' profiles, threads, typed tasks and suspensions. A profile can authorize alternativeModelSelections for routing by available quota. An assignment can wait for quota, an execution slot, or a prerequisite. T3 rechecks waiting assignments automatically. Priorities review, qa and unblock (for a task with a dependent) can use reserve quota. Use cancel_admission to withdraw a waiting request before it is claimed. Use resume_assignment with the suspension ID after a manual checkpoint. Quota suspensions re-enter the queue automatically. Retry a failed launch with the same arguments. Publish a candidate commit using its expected revision (null for the first). Record a completed read-only evidence assignment whose result has taskId, revision and commitSha for the candidate, kind review or qa, and verdict passed or failed. Use integrate_candidate with the current revision, full commit SHA and GitHub pull request after review, QA and checks pass.",
    parameters: Schema.Struct({ request: AgentTeamManagerWrite }),
    dependencies: [...common.dependencies, ThreadManagementService.ThreadManagementService],
    success: AgentTeamManagerWriteResult,
  })
    .annotate(Tool.Title, "Manage agent team work")
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWithoutAgentProfile),
);
