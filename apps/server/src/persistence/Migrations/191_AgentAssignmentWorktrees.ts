import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE agent_assignments ADD COLUMN workspace_plan_json TEXT`;
  yield* sql`
    CREATE UNIQUE INDEX agent_assignments_active_git_repository
    ON agent_assignments (json_extract(workspace_plan_json, '$.gitDirectory'))
    WHERE settled_at IS NULL AND workspace_plan_json IS NOT NULL
  `;
});
