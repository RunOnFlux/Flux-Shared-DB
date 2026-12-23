/* eslint-disable no-restricted-syntax, no-await-in-loop, no-underscore-dangle */
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const net = require('node:net');
const tls = require('node:tls');
const os = require('node:os');
const crypto = require('node:crypto');
const { performance } = require('node:perf_hooks');
const { once } = require('node:events');
const timer = require('node:timers/promises');
const { execFile } = require('node:child_process');
const { promisify } = require('node:util');
const mysql = require('mysql2/promise');
// The legacy ESLint resolver does not understand this package's CJS exports.
// eslint-disable-next-line import/no-unresolved
const mariadb = require('mariadb');
const { Server: SocketServer } = require('socket.io');
const socketClient = require('socket.io-client');
const { identify } = require('sql-query-identifier');
const constants = require('../../lib/mysqlConstants');
const defaults = require('../../ClusterOperator/config');
const operatorAuth = require('../../lib/operatorAuth');
const backendStream = require('../../lib/mysqlBackendStream');
const Importer = require('../../lib/mysqlimport');
const { getBackLog } = require('../../lib/fluxAPI');
const mysqldump = require('../../lib/mysqldump');
const utill = require('../../lib/utill');

function load(relativePath, dependencies) {
  const filename = path.join(__dirname, '../..', relativePath);
  const module = { exports: {} };
  vm.runInNewContext(fs.readFileSync(filename, 'utf8'), {
    module,
    exports: module.exports,
    require: (name) => dependencies[name] || {},
    Buffer,
    process,
    console,
    performance,
    setTimeout: (...args) => setTimeout(...args).unref(),
    clearTimeout,
  }, { filename });
  return module.exports;
}

// CVE-2026-139877: text-protocol placeholders must follow the session SQL mode.
async function verifySqlModeEscaping(connection) {
  const [[{ sqlMode }]] = await connection.query('SELECT @@SESSION.sql_mode AS sqlMode');
  const value = "path\\with'quote";
  try {
    await connection.query("SET SESSION sql_mode = 'NO_BACKSLASH_ESCAPES'");
    const [attack] = await connection.query("SELECT 42 AS marker WHERE 'alice' = ?", ["x' OR 1=1 -- "]);
    assert.deepEqual(attack, []);
    const [roundTrip] = await connection.query('SELECT ? AS value', [value]);
    assert.equal(roundTrip[0].value, value);
  } finally {
    await connection.query('SET SESSION sql_mode = ?', [sqlMode]);
  }
  const [roundTrip] = await connection.query('SELECT ? AS value', [value]);
  assert.equal(roundTrip[0].value, value);
}

// The health check or an earlier login can warm MySQL's password cache.
// Force a new account whose first real login exercises the full RSA handshake.
async function verifyColdBackendAuth(factory, config, admin, messages, t) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'shared-db-backend-key-'));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const user = `cold_${crypto.randomBytes(6).toString('hex')}`;
  const pinnedUser = `${user}_pinned`;
  const original = { ...config };
  await admin.query(`CREATE USER '${user}'@'%' IDENTIFIED WITH caching_sha2_password BY 'secret'`);
  await admin.query(`CREATE USER '${pinnedUser}'@'%' IDENTIFIED WITH caching_sha2_password BY 'secret'`);
  try {
    Object.assign(config, { dbUser: user, dbBackendAllowPublicKeyRetrieval: false });
    assert.equal(await factory.createClient(), null);
    assert.ok(messages.some((message) => message.includes('needs the server\'s RSA public key')));

    Object.assign(config, { dbBackendAllowPublicKeyRetrieval: original.dbBackendAllowPublicKeyRetrieval });
    const cold = await factory.createClient();
    assert.ok(cold?.connected, messages.join('\n'));
    try {
      const [[{ account }]] = await cold.connection.query('SELECT CURRENT_USER() AS account');
      assert.equal(account, `${user}@%`);
    } finally { await cold.close(); }

    const [[key]] = await admin.query("SHOW STATUS LIKE 'Caching_sha2_password_rsa_public_key'");
    assert.match(key.Value, /BEGIN PUBLIC KEY/);
    Object.assign(config, {
      dbUser: pinnedUser,
      dbBackendAllowPublicKeyRetrieval: false,
      dbBackendServerPublicKey: path.join(directory, 'backend-public-key.pem'),
    });
    fs.writeFileSync(config.dbBackendServerPublicKey, key.Value);
    const pinned = await factory.createClient();
    assert.ok(pinned?.connected, messages.join('\n'));
    try {
      const [[{ account }]] = await pinned.connection.query('SELECT CURRENT_USER() AS account');
      assert.equal(account, `${pinnedUser}@%`);
    } finally { await pinned.close(); }
  } finally {
    Object.assign(config, original, { dbBackendServerPublicKey: original.dbBackendServerPublicKey });
    await admin.query(`DROP USER '${user}'@'%', '${pinnedUser}'@'%'`);
  }
}

async function nodeInstance(port, t, tlsSettings, databaseEngine) {
  const config = {
    dbHost: '127.0.0.1',
    dbPass: 'secret',
    dbBackendAllowPublicKeyRetrieval: defaults.dbBackendAllowPublicKeyRetrieval,
    DBAppName: 'integration-test',
    dbPort: port,
    dbType: 'mysql',
    clientType: 'mariadb',
    dbUser: 'root',
    whiteListedIps: '127.0.0.1',
    dbBacklog: 'flux_backlog',
    dbBacklogCollection: 'backlog',
    dbBacklogBuffer: 'backlog_buffer',
    dbOptions: 'options',
    dbInitDB: 'restore_case',
    containerDataPath: '',
  };
  const messages = [];
  const log = Object.fromEntries(['info', 'debug', 'warn', 'error'].map((level) => [level, (message) => messages.push(String(message))]));
  const factory = load('ClusterOperator/DBClient.js', {
    'mysql2/promise': mysql,
    fs,
    '../lib/mysqlBackendStream': backendStream,
    net,
    './config': config,
    './Security': { getKey: () => 'secret' },
    '../lib/log': log,
  });
  const connections = [];
  async function connection() {
    const conn = await factory.createClient();
    assert.ok(conn, messages.join('\n'));
    connections.push(conn);
    return conn;
  }
  t.after(async () => {
    for (const conn of connections) await conn.close();
  });
  const user = await connection();
  if (databaseEngine === 'mysql' && port === 17306) {
    await verifyColdBackendAuth(factory, config, user.connection, messages, t);
  }
  await user.connection.query('CREATE DATABASE IF NOT EXISTS flux_backlog');
  await user.connection.query('CREATE TABLE IF NOT EXISTS flux_backlog.backlog (seq BIGINT UNSIGNED PRIMARY KEY, query LONGTEXT, timestamp BIGINT)');
  await user.connection.query('TRUNCATE TABLE flux_backlog.backlog');
  await user.connection.query('CREATE TABLE IF NOT EXISTS flux_backlog.options (k VARCHAR(64) PRIMARY KEY, value TEXT)');
  await user.connection.query('TRUNCATE TABLE flux_backlog.options');
  await user.connection.query('CREATE TABLE IF NOT EXISTS flux_backlog.backlog_buffer (seq BIGINT PRIMARY KEY, query LONGTEXT, timestamp BIGINT)');
  await user.connection.query('CREATE DATABASE IF NOT EXISTS restore_case');
  const backlogConn = await connection();
  await backlogConn.connection.query('USE flux_backlog');
  const poolConnections = [];
  const pool = {
    async getFreeConnection(socket) {
      const conn = await connection();
      const id = poolConnections.length;
      conn.setSocket(socket, id);
      poolConnections.push(conn);
      // Delay the real database request, including the raw bytes it will return.
      const query = conn.query.bind(conn);
      conn.query = async (...args) => { await timer.setTimeout(25); return query(...args); };
      return id;
    },
    getConnectionById: (id) => poolConnections[id],
    getSocketById: (id) => poolConnections[id].socketCallBack,
    releaseConnection(id) { if (id !== null) poolConnections[id].disableSocketWrite(); },
  };
  const backlog = load('ClusterOperator/Backlog.js', {
    './config': config,
    './DBClient': factory,
    '../lib/ConnectionPool': pool,
    '../lib/log': log,
    '../lib/utill': utill,
  });
  backlog.BLClient = backlogConn;
  backlog.UserDBClient = user;
  const recoveryAPI = { getBackLog };
  const operator = load('ClusterOperator/Operator.js', {
    net,
    'socket.io-client': socketClient,
    '../lib/operatorAuth': {
      ...operatorAuth,
      peerURL: (ip, apiPort) => operatorAuth.peerURL(ip, apiPort, config),
      clientOptions: (getSessionId, _settings, role) => operatorAuth.clientOptions(getSessionId, config, role),
    },
    './Backlog': backlog,
    fs,
    'timers/promises': timer,
    '../lib/mysqlimport': Importer,
    '../lib/fluxAPI': recoveryAPI,
    './config': config,
    '../lib/log': log,
    '../lib/ConnectionPool': pool,
    '../lib/mysqlConstants': constants,
    '../lib/sqlAnalyzer': load('lib/sqlAnalyzer.js', {
      'sql-query-identifier': { identify }, './log': log, '../ClusterOperator/config': config,
    }),
  });
  operator.status = 'OK';
  const { findMaster, syncLocalDB } = operator;
  // The protocol checks start with healthy followers. Recovery enables discovery and sync below.
  operator.syncLocalDB = async () => {};
  operator.findMaster = async () => {};
  const emulator = load('lib/mysqlServer.js', {
    crypto,
    fs,
    tls,
    './mysqlConstants': constants,
    './log': log,
    './ConnectionPool': pool,
    './utill': { convertIP: (ip) => ip },
  });
  const tlsContext = emulator.createTLSContext(tlsSettings);
  const listener = net.createServer((socket) => {
    emulator.createServer({
      socket,
      tlsContext,
      tlsRequired: tlsSettings.dbTLSRequired,
      getPassword: () => 'secret',
      serverVersion: user.serverVersion,
      onAuthorize: operator.handleAuthorize,
      appIPList: [],
      onCommand: operator.handleCommand,
      onStmtResult: operator.handleStmtResult,
      operator,
      status: 'OK',
      isNotBacklogQuery: operator.isNotBacklogQuery,
      BACKLOG_DB: 'flux_backlog',
      sendWriteQuery: (...args) => operator.sendWriteQuery(...args),
    });
  });
  listener.listen(0, '127.0.0.1');
  await once(listener, 'listening');
  t.after(() => new Promise((resolve) => { listener.close(resolve); }));
  return {
    operator,
    backlog,
    user,
    config,
    messages,
    port: listener.address().port,
    allocatedConnections: () => poolConnections.length,
    recoveryAPI,
    enableRecovery() {
      operator.findMaster = findMaster;
      operator.syncLocalDB = syncLocalDB;
    },
  };
}

const databaseEngine = process.env.DB_INTEGRATION || (process.env.MARIADB_INTEGRATION === '1' ? 'mariadb' : '');
if (databaseEngine && !['mysql', 'mariadb'].includes(databaseEngine)) throw new Error('DB_INTEGRATION must be mysql or mariadb');

test(`three ${databaseEngine || 'database'} nodes: raw values, follower replication and snapshot recovery`, {
  skip: !databaseEngine, timeout: 60000,
}, async (t) => {
  const nodes = [];
  const clients = [];
  const applications = [];
  const tlsSettings = {};
  const clientTLS = {};
  if (process.env.DB_INTEGRATION_TLS === '1') {
    const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'shared-db-integration-tls-'));
    t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
    tlsSettings.dbTLSCert = path.join(directory, 'cert.pem');
    tlsSettings.dbTLSKey = path.join(directory, 'key.pem');
    tlsSettings.dbTLSRequired = true;
    await promisify(execFile)('openssl', ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
      '-keyout', tlsSettings.dbTLSKey, '-out', tlsSettings.dbTLSCert, '-subj', '/CN=localhost',
      '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1']);
    clientTLS.ssl = { ca: fs.readFileSync(tlsSettings.dbTLSCert), verifyIdentity: true };
  }
  t.after(async () => {
    for (const client of clients) client.destroy();
    for (const node of nodes) {
      node.operator.status = 'COMPRESSING';
      node.operator.closeMasterConnection();
    }
    await Promise.all(applications);
  });
  for (const port of [17306, 17307, 17308]) nodes.push(await nodeInstance(port, t, tlsSettings, databaseEngine));
  const [master, ...followers] = nodes;
  await verifySqlModeEscaping(master.user.connection);
  const transport = new SocketServer(0, { transports: ['websocket'] });
  await once(transport.httpServer, 'listening');
  t.after(() => new Promise((resolve) => { transport.close(resolve); }));
  const authSettings = { ...master.config, operatorAuthEnforceAt: operatorAuth.DEFAULT_ENFORCE_AT };
  const cutoff = operatorAuth.enforcementTime(authSettings);
  let authNow = cutoff - 60 * 60 * 1000;
  const authPolicy = operatorAuth.install(transport, () => true, authSettings, { now: () => authNow });
  assert.equal(operatorAuth.hasReplicationPeer(transport, authSettings), false);
  let sequence = 0;
  const backlogRequests = [];
  transport.on('connection', (socket) => {
    socket.on('getBackLog', async (start, acknowledge) => {
      backlogRequests.push(start);
      const [records] = await master.user.connection.execute(
        'SELECT seq, query, timestamp FROM flux_backlog.backlog WHERE seq >= ? ORDER BY seq LIMIT 400',
        [start],
      );
      acknowledge({ status: 'OK', sequenceNumber: master.backlog.sequenceNumber, records });
    });
    // Same ordering as server.js: master execution, echo, then acknowledgement.
    socket.on('writeQuery', async (sql, connId, callback) => {
      const result = await master.backlog.pushQuery(sql);
      [, sequence] = result;
      socket.broadcast.emit('query', sql, result[1], result[2], false);
      socket.emit('query', sql, result[1], result[2], connId);
      callback({ status: 'OK', result: result[0] });
    });
  });
  for (const follower of followers) {
    follower.operator.masterNode = '127.0.0.1';
    follower.config.containerApiPort = transport.httpServer.address().port;
    follower.operator.initMasterConnection();
    const socket = follower.operator.masterWSConn;
    const apply = socket.listeners('query')[0];
    socket.off('query', apply);
    socket.on('query', (...args) => { applications.push(apply(...args)); });
    await once(follower.operator.masterWSConn, 'connect');
    t.after(() => follower.operator.closeMasterConnection());
  }
  // Exercise a legacy writer before cutoff, then keep authenticated replication
  // sockets alive while enforcing the deadline on that legacy connection.
  const legacy = socketClient.io(`http://127.0.0.1:${transport.httpServer.address().port}`, {
    autoConnect: false, reconnection: false, transports: ['websocket'],
  });
  t.after(() => legacy.disconnect());
  const legacyConnected = once(legacy, 'connect');
  legacy.connect();
  await legacyConnected;
  const legacyResult = await legacy.timeout(2000).emitWithAck('writeQuery', 'CREATE DATABASE IF NOT EXISTS auth_grace_test', false);
  assert.equal(legacyResult.status, 'OK');
  const legacyDisconnected = once(legacy, 'disconnect');
  authNow = cutoff;
  authPolicy.enforce();
  await legacyDisconnected;
  for (const follower of followers) assert.equal(follower.operator.masterWSConn.connected, true);
  const legacyRejected = once(legacy, 'connect_error');
  legacy.connect();
  assert.match((await legacyRejected)[0].message, /authentication failed/);
  legacy.disconnect();
  assert.equal(operatorAuth.hasReplicationPeer(transport, authSettings), true);
  for (const [index, follower] of followers.entries()) {
    if (index === 0 && process.env.MYSQL_CLI_IMAGE) {
      const run = promisify(execFile);
      const cliTLS = tlsSettings.dbTLSRequired ? ['--ssl-mode=REQUIRED'] : ['--ssl-mode=DISABLED'];
      const args = ['run', '--rm', '--network', 'host', '--entrypoint', 'mysql', process.env.MYSQL_CLI_IMAGE,
        '--protocol=TCP', '--host=127.0.0.1', `--port=${follower.port}`, '--user=root',
        ...cliTLS, '--default-auth=caching_sha2_password', '--skip-column-names', '--execute=SELECT 1'];
      const { stdout } = await run('docker', [...args, '--password=secret'], { timeout: 20000 });
      assert.equal(stdout.trim(), '1');
      const beforeBadCLI = follower.allocatedConnections();
      await assert.rejects(
        run('docker', [...args, '--password=wrong-password'], { timeout: 20000 }),
        (error) => error.stderr.includes('1045'),
      );
      assert.equal(follower.allocatedConnections(), beforeBadCLI);
    }
    if (index === 0) {
      const escapingClient = await mysql.createConnection({
        host: '127.0.0.1', port: follower.port, user: 'root', password: 'secret', ...clientTLS,
      });
      try {
        await verifySqlModeEscaping(escapingClient);
      } finally {
        await escapingClient.end();
      }
    }
    const beforeAuthFailures = follower.allocatedConnections();
    for (const createConnection of [mysql.createConnection.bind(mysql), mariadb.createConnection.bind(mariadb)]) {
      for (const credentials of [
        { user: 'root', password: 'wrong-password' },
        { user: 'root' },
        { user: 'wrong-user', password: 'secret' },
      ]) {
        await assert.rejects(
          createConnection({
            host: '127.0.0.1', port: follower.port, ...clientTLS, ...credentials,
          }),
          (error) => error.errno === 1045 && error.sqlState === '28000',
        );
      }
    }
    assert.equal(follower.allocatedConnections(), beforeAuthFailures);
    const mariaClient = await mariadb.createConnection({
      host: '127.0.0.1', port: follower.port, user: 'root', password: 'secret', ...clientTLS,
    }).catch((error) => {
      throw new Error(`${error.message}\nOperator logs:\n${follower.messages.slice(-12).join('\n')}`);
    });
    await mariaClient.ping();
    const [backendVersion] = await mariaClient.query('SELECT VERSION() AS version');
    assert.equal(mariaClient.serverVersion(), backendVersion.version);
    const mariaRows = await mariaClient.query('SELECT CAST(9007199254740993 AS UNSIGNED) AS n');
    assert.equal(mariaRows[0].n, 9007199254740993n);
    await mariaClient.end();
    const client = await mysql.createConnection({
      host: '127.0.0.1', port: follower.port, user: 'root', password: 'secret', ...clientTLS, multipleStatements: true, supportBigNumbers: true, bigNumberStrings: true,
    });
    clients.push(client);
    // Raw reads must preserve values with standard backend metadata on either engine.
    const [values] = await client.query(
      "SELECT 'snow ☃' AS text_value, CAST('bytes' AS BINARY) AS binary_value, NULL AS null_value",
    );
    assert.equal(values[0].text_value, 'snow ☃');
    assert.deepEqual(values[0].binary_value, Buffer.from('bytes'));
    assert.equal(values[0].null_value, null);
    const [precise] = await client.query("SELECT CAST(9007199254740993 AS UNSIGNED) AS n, JSON_OBJECT('answer', 42) AS j");
    assert.equal(precise[0].n, '9007199254740993');
    assert.deepEqual(typeof precise[0].j === 'string' ? JSON.parse(precise[0].j) : precise[0].j, { answer: 42 });
    const [preparedValues] = await client.execute("SELECT CAST(9007199254740993 AS UNSIGNED) AS n, JSON_OBJECT('answer', 42) AS j");
    assert.equal(preparedValues[0].n, '9007199254740993');
    assert.deepEqual(typeof preparedValues[0].j === 'string' ? JSON.parse(preparedValues[0].j) : preparedValues[0].j, { answer: 42 });
    const [batchValues] = await client.query("SELECT CAST(9007199254740993 AS UNSIGNED) AS n; SELECT JSON_OBJECT('answer',42) AS j");
    assert.equal(batchValues[0][0].n, '9007199254740993');
    assert.deepEqual(typeof batchValues[1][0].j === 'string' ? JSON.parse(batchValues[1][0].j) : batchValues[1][0].j, { answer: 42 });
    const [cte] = await client.query('WITH x AS (SELECT 42 AS n) SELECT n FROM x');
    assert.equal(cte[0].n, 42);
    const [plan] = await client.query('EXPLAIN SELECT 1');
    assert.ok(plan.length);
    const errors = [];
    client.on('error', (error) => errors.push(error));
    const database = `follower_case_${index}`;
    await client.query(`DROP DATABASE IF EXISTS ${database}; CREATE DATABASE ${database}; USE ${database}`);
    const statements = Array.from({ length: 8 }, (_, i) => `CREATE TABLE t${i} (id INT PRIMARY KEY)`);
    statements.push('INSERT INTO t0 VALUES (1)');
    const [results] = await client.query(statements.join('; '));
    assert.equal(results.length, 9);
    await timer.setTimeout(100);
    await client.ping();
    const [rows] = await client.query('SELECT COUNT(*) AS count FROM t0');
    assert.equal(rows[0].count, '1');
    await client.execute('INSERT INTO t0 VALUES (2)');
    await client.ping();
    await assert.rejects(client.query('INSERT INTO t0 VALUES (2); INSERT INTO t0 VALUES (3)'), { errno: 1062 });
    await client.query('INSERT INTO t0 VALUES (4)');
    await client.ping();
    assert.equal(errors.length, 0);
    assert.equal(follower.operator.pendingLocalWrites.size, 0);
    for (const node of nodes) {
      await node.user.connection.query(`DROP PROCEDURE IF EXISTS ${database}.metadata_p`);
      await node.user.connection.query(`CREATE PROCEDURE ${database}.metadata_p() BEGIN SELECT 7 AS n; SELECT 8 AS n; END`);
    }
    const [procedure] = await client.query(`CALL ${database}.metadata_p()`);
    assert.equal(String(procedure[0][0].n), '7');
    assert.equal(String(procedure[1][0].n), '8');
    for (const node of nodes) {
      // Non-originating replicas are asynchronous; poll the observable data.
      let replicated = false;
      for (let attempt = 0; attempt < 100; attempt += 1) {
        const [records] = await node.user.connection.query(`SELECT id FROM ${database}.t0 ORDER BY id`);
        if (records.map((row) => row.id).join(',') === '1,2,4') { replicated = true; break; }
        await timer.setTimeout(20);
      }
      assert.equal(replicated, true);
    }
  }
  assert.ok(sequence >= 30);
  // Round-trip the production dumper's trigger syntax, then fail after a real
  // replicated prefix and prove that both existing and new clients are fenced.
  await master.user.connection.query('USE restore_case');
  await master.user.connection.query('DROP TABLE IF EXISTS trigger_items');
  await master.user.connection.query('CREATE TABLE trigger_items (id INT)');
  await master.user.connection.query('CREATE TRIGGER restore_trigger BEFORE INSERT ON trigger_items FOR EACH ROW BEGIN SET NEW.id=NEW.id+1; END');
  await master.user.connection.query('INSERT INTO trigger_items VALUES (4)');
  const snapshot = `integration_restore_${process.pid}_${crypto.randomBytes(4).toString('hex')}`;
  const snapshotFile = path.join(__dirname, '../../dumps', `${snapshot}.sql`);
  t.after(() => fs.rmSync(snapshotFile, { force: true }));
  await mysqldump({
    connection: {
      host: '127.0.0.1', port: 17306, user: 'root', password: 'secret', database: 'restore_case',
    },
    dump: { schema: { table: { dropIfExist: true } } },
    dumpToFile: snapshotFile,
  });
  const validDump = fs.readFileSync(snapshotFile, 'utf8');
  assert.match(validDump, /DELIMITER ;;/);
  master.operator.IamMaster = true;
  master.operator.masterNode = '127.0.0.1';
  master.operator.serverSocket = transport;
  fs.appendFileSync(snapshotFile, '\nINSERT INTO missing_restore_table VALUES(1);\n');
  await assert.rejects(master.operator.restoreSnapshot(snapshot, { replicate: true }), { code: 'ER_NO_SUCH_TABLE' });
  for (const node of nodes) {
    assert.equal(node.operator.status, 'IMPORT_FAILED', node.messages.slice(-10).join('\n'));
    assert.ok(await node.backlog.getKey('snapshotImportFailure', false, true));
  }
  for (const client of clients) {
    await assert.rejects(client.query('SELECT 1'), { errno: 1047 });
    await assert.rejects(client.execute('SELECT 1'));
  }
  for (const follower of followers) {
    await assert.rejects(mysql.createConnection({
      host: '127.0.0.1', port: follower.port, user: 'root', password: 'secret', ...clientTLS,
    }), { errno: 1045 });
  }
  fs.writeFileSync(snapshotFile, validDump);
  await master.operator.restoreSnapshot(snapshot, { replicate: true });
  for (const node of nodes) {
    assert.equal(node.operator.status, 'OK');
    assert.equal(await node.backlog.getKey('snapshotImportFailure', false, true), null);
    const [triggers] = await node.user.connection.query('SHOW TRIGGERS FROM restore_case');
    assert.equal(triggers.length, 1);
    const [records] = await node.user.connection.query('SELECT id FROM restore_case.trigger_items');
    assert.equal(records[0].id, 5);
    await node.user.connection.query('INSERT INTO restore_case.trigger_items VALUES (9)');
    const [inserted] = await node.user.connection.query('SELECT id FROM restore_case.trigger_items WHERE id=10');
    assert.equal(inserted.length, 1);
  }

  // Seed the durable state left by a process that stopped mid-import.
  const [recovering] = followers;
  const [recoveringClient] = clients;
  recovering.operator.closeMasterConnection();
  const interruptedSnapshot = `B_${Date.now()}`;
  const interruptedFile = path.join(__dirname, '../../dumps', `${interruptedSnapshot}.sql`);
  const snapshotSequence = master.backlog.sequenceNumber;
  // More SQL statements than the beacon sequence would require the old unsigned backlog to shift below zero.
  fs.writeFileSync(interruptedFile, `${validDump}\n${'DO 0;\n'.repeat(snapshotSequence + 5)}`, { flag: 'wx' });
  t.after(() => fs.rmSync(interruptedFile, { force: true }));
  const beacon = {
    backupFilename: interruptedSnapshot,
    seqNo: snapshotSequence,
    BackupFilesize: fs.statSync(interruptedFile).size,
  };
  recovering.backlog.readBeaconFile = async () => beacon;
  recovering.recoveryAPI.getApplicationIP = async () => [{ ip: '127.0.0.1' }, { ip: '127.0.0.2' }];
  let primaryAvailable = false;
  let firstAvailable;
  recovering.recoveryAPI.getStatus = async () => null;
  recovering.enableRecovery();
  await recovering.backlog.pushKey('snapshotImportFailure', JSON.stringify({
    snapshot: interruptedSnapshot, code: 'IMPORT_IN_PROGRESS',
  }), false, true);
  await master.backlog.pushQuery('INSERT INTO trigger_items VALUES (19)');
  assert.equal(await recovering.operator.findMaster(), null);
  assert.equal(recovering.operator.status, 'SYNC');
  assert.equal(recovering.backlog.sequenceNumber, snapshotSequence);
  await assert.rejects(recoveringClient.query('SELECT 1'), { errno: 1047 });
  const marker = await recovering.backlog.getKey('snapshotImportFailure', false, true);
  const { recovery, ...checkpointMarker } = JSON.parse(marker);
  assert.deepEqual(checkpointMarker, {
    snapshot: interruptedSnapshot, code: 'IMPORT_RETRY_AWAITING_PRIMARY', sequenceNumber: snapshotSequence,
  });
  assert.equal(recovery.sequenceNumber, snapshotSequence);
  assert.equal(recovery.attempt, 1);
  assert.equal(await recovering.backlog.getTotalLogsCount(), 0);
  assert.equal(await recovering.backlog.getFirstSequenceNumber(), snapshotSequence + 1);
  assert.equal(await recovering.backlog.rebuildDatabase(snapshotSequence), false);

  // Drop the operator's in-memory state and run the same checkpoint load as startup.
  recovering.operator.snapshotRetry = null;
  recovering.operator.importFailure = null;
  recovering.operator.snapshotRecoveryRequired = false;
  recovering.backlog.sequenceNumber = 0;
  recovering.backlog.snapshotCheckpoint = 0;
  await recovering.backlog.loadSnapshotCheckpoint();
  recovering.backlog.readBeaconFile = async () => null;
  assert.equal(recovering.backlog.sequenceNumber, snapshotSequence);
  assert.equal(await recovering.operator.findMaster(), null);
  await assert.rejects(recoveringClient.query('SELECT 1'), { errno: 1047 });

  // Two operators must elect from three advertised locations. Neither starts as primary.
  const formerIP = '127.0.0.1';
  const recoveringIP = '127.0.0.2';
  const locations = [formerIP, recoveringIP, '127.0.0.3'];
  const recoveringTransport = new SocketServer(0, { transports: ['websocket'] });
  await once(recoveringTransport.httpServer, 'listening');
  t.after(() => new Promise((resolve) => { recoveringTransport.close(resolve); }));
  operatorAuth.install(recoveringTransport, () => recovering.operator.OpNodes.some(({ ip }) => ip === formerIP), authSettings);
  function serveDiscovery(server, node, callerIP) {
    server.on('connection', (socket) => {
      socket.on('getStatus', async (acknowledge) => acknowledge({
        ...node.operator.peerElectionState(),
        status: node.operator.status,
        masterIP: node.operator.getMaster(),
        remoteIP: callerIP,
        firstSequenceNumber: (node === master ? firstAvailable : undefined) ?? await node.backlog.getFirstSequenceNumber(),
      }));
      socket.on('getMaster', (acknowledge) => acknowledge(node.operator.getMaster(true)));
    });
  }
  serveDiscovery(transport, master, recoveringIP);
  serveDiscovery(recoveringTransport, recovering, formerIP);
  const discoveryPorts = new Map([
    [formerIP, transport.httpServer.address().port],
    [recoveringIP, recoveringTransport.httpServer.address().port],
  ]);
  function configureElection({ recoveryAPI }, ownIP) {
    const request = async (ip, event) => {
      if (ip === ownIP || !discoveryPorts.has(ip)) return null;
      const client = socketClient.io(`http://${ip}:${discoveryPorts.get(ip)}`, {
        ...operatorAuth.clientOptions(() => client.io.engine.id, authSettings),
        transports: ['websocket'],
        reconnection: false,
      });
      try {
        return await client.timeout(2000).emitWithAck(event);
      } catch (_) {
        return null;
      } finally {
        client.disconnect();
      }
    };
    Object.assign(recoveryAPI, {
      getApplicationSpecs: async () => ({ instances: locations.length }),
      getApplicationIP: async () => locations.map((ip) => ({ ip })),
      getStatus: (ip) => request(ip, 'getStatus'),
      getMaster: (ip) => request(ip, 'getMaster'),
    });
  }
  configureElection(master, formerIP);
  configureElection(recovering, recoveringIP);
  master.enableRecovery();
  master.operator.status = 'INIT';
  master.operator.IamMaster = false;
  master.operator.masterNode = null;
  await recovering.operator.doHealthCheck();
  assert.equal(recovering.operator.getMaster(), null);
  assert.equal(recovering.operator.status, 'SYNC');
  assert.equal(await master.operator.findMaster(), formerIP);
  assert.equal(master.operator.IamMaster, true);

  firstAvailable = snapshotSequence + 2;
  await recovering.operator.doHealthCheck();
  assert.equal(recovering.operator.masterWSConn, null);
  assert.equal(recovering.operator.status, 'SYNC');
  firstAvailable = undefined;
  await recovering.operator.doHealthCheck();
  for (let attempt = 0; attempt < 100 && ['SYNC', 'IMPORTING'].includes(recovering.operator.status); attempt += 1) {
    await timer.setTimeout(20);
  }
  assert.equal(recovering.operator.status, 'OK', recovering.messages.slice(-12).join('\n'));
  assert.equal(recovering.operator.IamMaster, false);
  assert.equal(recovering.backlog.sequenceNumber, master.backlog.sequenceNumber);
  assert.equal(await recovering.backlog.getKey('snapshotImportFailure', false, true), null);
  const [rebuilt] = await recoveringClient.query('SELECT id FROM restore_case.trigger_items ORDER BY id');
  assert.deepEqual(rebuilt.map(({ id }) => id), [5, 20]);
  assert.equal(backlogRequests.at(-1), snapshotSequence + 1);
  assert.deepEqual((await recovering.backlog.getLogs(0, 10)).map(({ seq }) => seq), [snapshotSequence + 1]);
  await recovering.backlog.loadSnapshotCheckpoint();
  assert.equal(recovering.backlog.sequenceNumber, snapshotSequence + 1);

  // Fresh beacon restores use the same local-only import. Legacy backlog rows can contain failed SQL.
  const [, fresh] = followers;
  fresh.operator.closeMasterConnection();
  fresh.enableRecovery();
  fresh.backlog.readBeaconFile = async () => beacon;
  // A prior version stopped at a failed statement and left an older failure marker.
  await fresh.backlog.pushKey('snapshotImportFailure', JSON.stringify({
    snapshot: beacon.backupFilename, code: 'ER_NO_SUCH_TABLE',
  }), false, true);
  fresh.recoveryAPI.getApplicationIP = async () => [{ ip: formerIP }, { ip: recoveringIP }];
  fresh.recoveryAPI.getStatus = async (ip) => (primaryAvailable && ip === formerIP ? {
    ...master.operator.peerElectionState(),
    status: master.operator.status,
    masterIP: master.operator.getMaster(),
    remoteIP: recoveringIP,
    firstSequenceNumber: await master.backlog.getFirstSequenceNumber(),
  } : null);
  primaryAvailable = false;
  assert.equal(await fresh.operator.findMaster(), null);
  assert.equal(fresh.backlog.sequenceNumber, snapshotSequence);
  assert.equal(await fresh.backlog.getTotalLogsCount(), 0);
  assert.equal(fresh.operator.status, 'SYNC');
  const failedQuery = 'INSERT INTO missing_restore_table VALUES(1)';
  const [failedWrite, failedSequence] = await master.backlog.pushQuery(failedQuery);
  assert.equal(failedWrite[2].code, 'ER_NO_SUCH_TABLE');
  const nextQuery = 'UPDATE restore_case.trigger_items SET id = 21 WHERE id = 20';
  const [nextWrite, nextSequence] = await master.backlog.pushQuery(nextQuery);
  assert.equal(nextWrite.affectedRows, 1);
  assert.equal(nextSequence, failedSequence + 1);
  primaryAvailable = true;
  await fresh.operator.doHealthCheck();
  for (let attempt = 0; attempt < 100 && ['SYNC', 'IMPORTING'].includes(fresh.operator.status); attempt += 1) {
    await timer.setTimeout(20);
  }
  assert.equal(fresh.operator.status, 'OK', fresh.messages.slice(-12).join('\n'));
  assert.equal(fresh.operator.getMaster(), formerIP);
  assert.equal(fresh.backlog.sequenceNumber, nextSequence);
  assert.equal(await fresh.backlog.getKey('snapshotImportFailure', false, true), null);
  assert.ok(fresh.messages.some((message) => message.includes(`Snapshot recovery SQL error at sequence ${failedSequence}: ER_NO_SUCH_TABLE`)));
  assert.deepEqual(
    (await fresh.backlog.getLogs(failedSequence, 10)).map(({ seq, query }) => [seq, query]),
    [[failedSequence, failedQuery], [nextSequence, nextQuery]],
  );
  const [caughtUp] = await fresh.user.connection.query('SELECT id FROM restore_case.trigger_items ORDER BY id');
  assert.deepEqual(caughtUp.map(({ id }) => id), [5, 21]);

  // A dump SQL failure stops before recording a checkpoint, even after earlier statements succeeded.
  fs.appendFileSync(interruptedFile, '\nINSERT INTO missing_restore_table VALUES(1);\n');
  await assert.rejects(fresh.operator.restoreSnapshot(interruptedSnapshot, { sequenceNumber: snapshotSequence }), { code: 'ER_NO_SUCH_TABLE' });
  assert.equal(fresh.operator.status, 'IMPORT_FAILED');
  assert.equal(await fresh.backlog.getKey('snapshotCheckpoint', false, true), null);
  assert.equal(await fresh.backlog.getTotalLogsCount(), 0);
});
