import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  yield* sql`
    CREATE TABLE agent_tasks (
      id TEXT NOT NULL PRIMARY KEY,
      team_id TEXT NOT NULL REFERENCES agent_teams (id),
      title TEXT NOT NULL,
      write_repository TEXT,
      created_at TEXT NOT NULL,
      completed_at TEXT,
      UNIQUE (team_id, id)
    )
  `;
  yield* sql`
    CREATE TABLE agent_task_predecessors (
      team_id TEXT NOT NULL,
      task_id TEXT NOT NULL,
      predecessor_id TEXT NOT NULL,
      PRIMARY KEY (task_id, predecessor_id),
      CHECK (task_id <> predecessor_id),
      FOREIGN KEY (team_id, task_id) REFERENCES agent_tasks (team_id, id),
      FOREIGN KEY (team_id, predecessor_id) REFERENCES agent_tasks (team_id, id)
    )
  `;
  yield* sql`
    CREATE TABLE agent_assignments (
      id TEXT NOT NULL PRIMARY KEY,
      team_id TEXT NOT NULL,
      task_id TEXT NOT NULL,
      agent_id TEXT NOT NULL,
      assigned_by TEXT NOT NULL,
      thread_id TEXT NOT NULL,
      profile_revision INTEGER NOT NULL,
      attempt INTEGER NOT NULL CHECK (attempt > 0),
      write_repository TEXT,
      worktree_path TEXT,
      run_id TEXT UNIQUE,
      claimed_at TEXT NOT NULL,
      outcome TEXT CHECK (outcome IN ('completed', 'failed', 'cancelled')),
      settled_at TEXT,
      CHECK ((outcome IS NULL) = (settled_at IS NULL)),
      UNIQUE (task_id, attempt),
      FOREIGN KEY (team_id, task_id) REFERENCES agent_tasks (team_id, id),
      FOREIGN KEY (team_id, agent_id) REFERENCES team_agents (team_id, id),
      FOREIGN KEY (agent_id, profile_revision) REFERENCES agent_profile_revisions (agent_id, revision)
    )
  `;
  yield* sql`
    CREATE UNIQUE INDEX agent_assignments_active_task
    ON agent_assignments (task_id) WHERE settled_at IS NULL
  `;
  yield* sql`
    CREATE UNIQUE INDEX agent_assignments_active_agent
    ON agent_assignments (agent_id) WHERE settled_at IS NULL
  `;
  yield* sql`
    CREATE UNIQUE INDEX agent_assignments_active_thread
    ON agent_assignments (thread_id) WHERE settled_at IS NULL
  `;
  yield* sql`
    CREATE UNIQUE INDEX agent_assignments_active_repository
    ON agent_assignments (write_repository) WHERE settled_at IS NULL AND write_repository IS NOT NULL
  `;
  yield* sql`
    CREATE UNIQUE INDEX agent_assignments_active_worktree
    ON agent_assignments (worktree_path) WHERE settled_at IS NULL AND worktree_path IS NOT NULL
  `;
});
