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
      "Read an agent's profile, provider quota band for its current model, or a direct report's assignment with its validated result and any pending suspension request.",
    parameters: Schema.Struct({ request: AgentTeamManagerRead }),
    success: AgentTeamManagerReadResult,
  })
    .annotate(Tool.Title, "Read agent team work")
    .annotate(Tool.Readonly, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWithoutAgentProfile),
  Tool.make("t3_agent_team_write", {
    ...common,
    description:
      "Manage a direct report's profile, thread, typed tasks, or suspension requests. When retrying an assignment or suspension request, keep its ID and arguments.",
    parameters: Schema.Struct({ request: AgentTeamManagerWrite }),
    dependencies: [...common.dependencies, ThreadManagementService.ThreadManagementService],
    success: AgentTeamManagerWriteResult,
  })
    .annotate(Tool.Title, "Manage agent team work")
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenWithoutAgentProfile),
);
