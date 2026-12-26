import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE agent_assignments ADD COLUMN resumed_from TEXT`;
  yield* sql`ALTER TABLE agent_assignment_suspensions ADD COLUMN resume_requested_at TEXT`;
  yield* sql`ALTER TABLE agent_assignment_suspensions ADD COLUMN resumed_at TEXT`;
  yield* sql`DROP INDEX agent_assignment_suspensions_pending`;
  yield* sql`
    CREATE UNIQUE INDEX agent_assignment_suspensions_pending
    ON agent_assignment_suspensions (assignment_id)
    WHERE withdrawn_at IS NULL AND resumed_at IS NULL
  `;
});
