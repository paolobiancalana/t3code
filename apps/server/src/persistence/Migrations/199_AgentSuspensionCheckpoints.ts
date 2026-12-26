import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE agent_assignment_suspensions ADD COLUMN stop_requested_at TEXT`;
  yield* sql`ALTER TABLE agent_assignment_suspensions ADD COLUMN checkpoint_json TEXT`;
  yield* sql`ALTER TABLE agent_assignment_suspensions ADD COLUMN block_reason TEXT`;
  yield* sql`ALTER TABLE agent_assignments ADD COLUMN suspended_at TEXT`;
  yield* sql`DROP INDEX agent_assignments_active_repository`;
  yield* sql`DROP INDEX agent_assignments_active_git_repository`;
  yield* sql`
    CREATE UNIQUE INDEX agent_assignments_active_repository ON agent_assignments (write_repository)
    WHERE settled_at IS NULL AND suspended_at IS NULL AND write_repository IS NOT NULL
  `;
  yield* sql`
    CREATE UNIQUE INDEX agent_assignments_active_git_repository
    ON agent_assignments (json_extract(workspace_plan_json, '$.gitDirectory'))
    WHERE settled_at IS NULL AND suspended_at IS NULL AND workspace_plan_json IS NOT NULL
  `;
});
