import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE agent_assignment_admissions (
      id TEXT PRIMARY KEY NOT NULL,
      team_id TEXT NOT NULL,
      task_id TEXT NOT NULL,
      agent_id TEXT NOT NULL,
      assigned_by TEXT NOT NULL,
      priority TEXT NOT NULL CHECK (priority IN ('ordinary', 'review', 'qa', 'unblock')),
      requested_at TEXT NOT NULL,
      wait_capacity_json TEXT,
      cancelled_at TEXT,
      FOREIGN KEY (team_id, task_id) REFERENCES agent_tasks (team_id, id),
      FOREIGN KEY (team_id, agent_id) REFERENCES team_agents (team_id, id),
      CHECK (cancelled_at IS NULL OR wait_capacity_json IS NOT NULL)
    )
  `;
});
