import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE agent_assignment_suspensions (
      id TEXT PRIMARY KEY NOT NULL,
      assignment_id TEXT NOT NULL REFERENCES agent_assignments(id) ON DELETE CASCADE,
      run_id TEXT NOT NULL,
      reason TEXT NOT NULL CHECK (reason IN ('manual', 'quota')),
      requested_by TEXT NOT NULL,
      requested_at TEXT NOT NULL,
      checkpoint_deadline_at TEXT NOT NULL,
      withdrawn_at TEXT,
      withdrawn_by TEXT,
      CHECK ((withdrawn_at IS NULL) = (withdrawn_by IS NULL))
    )
  `;
  yield* sql`
    CREATE UNIQUE INDEX agent_assignment_suspensions_pending
    ON agent_assignment_suspensions (assignment_id) WHERE withdrawn_at IS NULL
  `;
});
