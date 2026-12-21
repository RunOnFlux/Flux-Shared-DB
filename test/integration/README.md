# MySQL and MariaDB Follower Regression

This opt-in test uses three disposable MariaDB 11.4 or MySQL 8.3.0 containers, real mysql2
and MariaDB clients, and Socket.IO over TCP. Each node loads the production Operator,
Backlog, DBClient, SQL analyzer, and MySQL emulator. The master transport mirrors
the echo-before-acknowledgement ordering in `ClusterOperator/server.js`.
Discovery and initial snapshot sync are bypassed. Socket.IO connections use the production session-bound operator authentication middleware and client proofs.

The test verifies that wrong/missing passwords and wrong usernames are rejected
by the production password and username checks before pool allocation, using
both mysql2 and MariaDB clients. It also verifies successful authentication using
the historical root/secret credentials and operator API key derivation from the
default DB password.

The test also accepts a legacy writer during the authentication grace period,
advances the cutoff clock, disconnects/rejects that legacy peer, and verifies
that authenticated follower connections remain open and continue replicating.

The test delays follower database requests and checks database setup, a
nine-statement import, connection reuse, prepared writes, duplicate-key errors,
and replicated data on all three nodes. Unit tests separately cover buffered
echoes, local apply failures, and disconnects during application.

Run from the repository root:

```sh
docker compose -p flux-mariadb-echo-test -f test/integration/mariadb-compose.yml up -d --wait
DB_INTEGRATION=mariadb node test/integration/follower.test.js
docker compose -p flux-mariadb-echo-test -f test/integration/mariadb-compose.yml down -v
```

For the MySQL backend, run the same test with the MySQL Compose override:

```sh
docker compose -p flux-mysql-echo-test -f test/integration/mariadb-compose.yml -f test/integration/mysql-compose.yml up -d --wait
DB_INTEGRATION=mysql MYSQL_CLI_IMAGE=mysql:8.3.0 node test/integration/follower.test.js
docker compose -p flux-mysql-echo-test -f test/integration/mariadb-compose.yml -f test/integration/mysql-compose.yml down -v
```

Set `DB_INTEGRATION_TLS=1` alongside `DB_INTEGRATION` to run the same client
authentication, queries, prepared statements and replication checks over required
MySQL TLS. The test generates a temporary server certificate and configures the
clients to trust it.

Run the two backends sequentially because they share ports. CI runs each backend
in a separate matrix job, including the full unit, HTTP, and browser suites.
`MARIADB_INTEGRATION=1` remains supported for existing callers.
Protocol regressions cover Unicode, binary values, NULL, exact BIGINT values,
JSON, prepared reads, mixed batches, CTEs, EXPLAIN, and multi-result CALL.
The backend greeting filter disables MariaDB extended metadata without changing
query/result bytes or depending on mysql2 private internals.

The test also round-trips a real trigger dump, injects an error after a replicated
restore prefix, verifies that existing and new clients are rejected on every
node, then retries a valid dump and verifies trigger behavior and cleared markers.
Replicated restores require all connected replicas to acknowledge the restore
protocol before any database is reset. Older replicas must be upgraded before
using this operation; an acknowledgement failure aborts before destructive SQL.

Ports 17306-17308 must be free. The test creates and resets its databases inside
these disposable containers. Normal `npm test` skips this integration test.

To also verify a real MySQL 8 CLI starts with SHA2 and successfully switches to
native authentication (including rejection of an incorrect password), set
`MYSQL_CLI_IMAGE` to a locally available image containing the `mysql` binary:

```sh
MARIADB_INTEGRATION=1 MYSQL_CLI_IMAGE=mysql:8.3.0 node test/integration/follower.test.js
```

Pull the client image before running this optional check. The CLI containers use
host networking to reach the disposable emulator listeners.
