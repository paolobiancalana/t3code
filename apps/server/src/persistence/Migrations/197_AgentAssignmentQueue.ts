import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE agent_assignment_admissions RENAME TO previous_agent_assignment_admissions`;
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
      wait_reason TEXT,
      cancelled_at TEXT,
      FOREIGN KEY (team_id, task_id) REFERENCES agent_tasks (team_id, id),
      FOREIGN KEY (team_id, agent_id) REFERENCES team_agents (team_id, id),
      CHECK (cancelled_at IS NULL OR wait_capacity_json IS NOT NULL OR wait_reason IS NOT NULL)
    )
  `;
  yield* sql`
    INSERT INTO agent_assignment_admissions (
      id, team_id, task_id, agent_id, assigned_by, priority, requested_at,
      wait_capacity_json, cancelled_at
    )
    SELECT id, team_id, task_id, agent_id, assigned_by, priority, requested_at,
      wait_capacity_json, cancelled_at
    FROM previous_agent_assignment_admissions ORDER BY rowid
  `;
  yield* sql`DROP TABLE previous_agent_assignment_admissions`;
  yield* sql`
    CREATE INDEX agent_assignment_admissions_pending
    ON agent_assignment_admissions (requested_at)
    WHERE cancelled_at IS NULL AND (wait_capacity_json IS NOT NULL OR wait_reason IS NOT NULL)
  `;
});
