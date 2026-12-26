import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE agent_provider_thread_profiles (
      provider_thread_id TEXT NOT NULL PRIMARY KEY,
      agent_id TEXT NOT NULL,
      revision INTEGER NOT NULL,
      FOREIGN KEY (agent_id, revision) REFERENCES agent_profile_revisions (agent_id, revision)
    )
  `;
});
