import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  yield* sql`
    CREATE TABLE agent_teams (
      id TEXT NOT NULL PRIMARY KEY,
      project_id TEXT NOT NULL,
      name TEXT NOT NULL
    )
  `;
  yield* sql`CREATE INDEX agent_teams_project ON agent_teams (project_id)`;

  yield* sql`
    CREATE TABLE team_agents (
      id TEXT NOT NULL PRIMARY KEY,
      team_id TEXT NOT NULL,
      name TEXT NOT NULL,
      manager_id TEXT,
      thread_id TEXT UNIQUE,
      current_revision INTEGER NOT NULL CHECK (current_revision > 0),
      retired_at TEXT,
      UNIQUE (team_id, id),
      CHECK (manager_id IS NULL OR manager_id <> id),
      FOREIGN KEY (team_id) REFERENCES agent_teams (id),
      FOREIGN KEY (team_id, manager_id) REFERENCES team_agents (team_id, id)
    )
  `;
  yield* sql`CREATE UNIQUE INDEX team_agents_root ON team_agents (team_id) WHERE manager_id IS NULL`;

  yield* sql`
    CREATE TABLE agent_profile_revisions (
      agent_id TEXT NOT NULL,
      revision INTEGER NOT NULL CHECK (revision > 0),
      profile_json TEXT NOT NULL,
      created_at TEXT NOT NULL,
      created_by TEXT NOT NULL,
      PRIMARY KEY (agent_id, revision),
      FOREIGN KEY (agent_id) REFERENCES team_agents (id)
    )
  `;
});
