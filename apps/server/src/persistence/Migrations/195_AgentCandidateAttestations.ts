import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE agent_candidate_revisions (
      task_id TEXT NOT NULL REFERENCES agent_tasks(id) ON DELETE CASCADE,
      revision INTEGER NOT NULL,
      commit_sha TEXT NOT NULL,
      assignment_id TEXT NOT NULL REFERENCES agent_assignments(id) ON DELETE CASCADE,
      published_by TEXT NOT NULL,
      published_at TEXT NOT NULL,
      PRIMARY KEY (task_id, revision)
    )
  `;
  yield* sql`
    CREATE TABLE agent_candidate_attestations (
      task_id TEXT NOT NULL,
      revision INTEGER NOT NULL,
      kind TEXT NOT NULL CHECK (kind IN ('review', 'qa')),
      verdict TEXT NOT NULL CHECK (verdict IN ('passed', 'failed')),
      assignment_id TEXT NOT NULL UNIQUE REFERENCES agent_assignments(id) ON DELETE CASCADE,
      agent_id TEXT NOT NULL,
      recorded_at TEXT NOT NULL,
      PRIMARY KEY (task_id, revision, kind),
      UNIQUE (task_id, revision, agent_id),
      FOREIGN KEY (task_id, revision) REFERENCES agent_candidate_revisions(task_id, revision)
        ON DELETE CASCADE
    )
  `;
});
