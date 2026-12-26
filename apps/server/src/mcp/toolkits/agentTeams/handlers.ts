import type { AgentTeamManagerError } from "@t3tools/contracts/agentTeamManager";
import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import * as Effect from "effect/Effect";

import * as AgentTeamManager from "../../../agentTeams/AgentTeamManager.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { AgentTeamToolkit } from "./tools.ts";

const caller = McpInvocationContext.McpInvocationContext.pipe(
  Effect.flatMap((scope) =>
    scope.capabilities.has("orchestration")
      ? McpInvocationContext.requireThreadScope(scope, "Agent team management")
      : Effect.fail(
          new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "This credential cannot manage agent teams.",
          }),
        ),
  ),
  Effect.flatMap(({ thread }) =>
    thread.subagent === true
      ? Effect.fail(
          new OrchestratorMcpFailure({
            code: "capability_denied",
            message: "Only a manager's own thread can run agent team commands.",
          }),
        )
      : Effect.succeed(thread.threadId),
  ),
);

const refusal = (error: AgentTeamManagerError) =>
  new OrchestratorMcpFailure({
    code:
      error.code === "denied"
        ? "capability_denied"
        : error.code === "invalid"
          ? "invalid_request"
          : "orchestration_error",
    message: error.message,
  });

export const layer = McpToolAccess.toLayer(AgentTeamToolkit, {
  t3_agent_team_read: McpToolAccess.readsAsCaller(({ request }) =>
    Effect.gen(function* () {
      const teams = yield* AgentTeamManager.AgentTeamManager;
      return yield* teams.read(yield* caller, request).pipe(Effect.mapError(refusal));
    }),
  ),
  t3_agent_team_write: McpToolAccess.writesOwnerWork(
    "manage agent team assignments",
    ({ request }) =>
      Effect.gen(function* () {
        if (request.action === "integrate_candidate") {
          yield* McpInvocationContext.requireMcpCapability("pull-requests").pipe(
            Effect.mapError(
              (error) =>
                new OrchestratorMcpFailure({ code: "capability_denied", message: error.message }),
            ),
          );
        }
        const teams = yield* AgentTeamManager.AgentTeamManager;
        return yield* teams.write(yield* caller, request).pipe(Effect.mapError(refusal));
      }),
  ),
});
