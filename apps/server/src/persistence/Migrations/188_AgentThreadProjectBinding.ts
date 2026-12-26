import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // The registry and thread projections have separate writers. Reject a concurrent move at commit.
  yield* sql`
    CREATE TRIGGER agent_thread_keep_project
    BEFORE UPDATE OF project_id ON orchestration_v2_projection_threads
    WHEN OLD.project_id <> NEW.project_id
      AND EXISTS (SELECT 1 FROM team_agents WHERE thread_id = OLD.thread_id)
    BEGIN
      SELECT RAISE(ABORT, 'Release the agent association before moving this thread.');
    END
  `;
});
