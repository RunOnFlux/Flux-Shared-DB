/* eslint-disable no-underscore-dangle */
/* eslint-disable no-restricted-syntax, no-bitwise */
const assert = require('node:assert/strict');
const test = require('node:test');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const crypto = require('node:crypto');
const net = require('node:net');
const tls = require('node:tls');
const os = require('node:os');
const { execFileSync } = require('node:child_process');
const { EventEmitter, once } = require('node:events');
const { Duplex } = require('node:stream');
const mysql = require('mysql2/promise');
// The legacy ESLint resolver does not understand this package's CJS exports.
// eslint-disable-next-line import/no-unresolved
const maria = require('mariadb');
const { identify } = require('sql-query-identifier');
const { token } = require('mysql/lib/protocol/Auth');
const constants = require('../lib/mysqlConstants');
const operatorAuth = require('../lib/operatorAuth');

const TEST_PASSWORD = 'test-password-ä-🔐';
const TEST_SALT = Buffer.from('01234567890123456789');

// Isolate protocol handling from the real database, operator services and log files.
function loadModule(relativePath, dependencies) {
  const filename = path.join(__dirname, '..', relativePath);
  const module = { exports: {} };
  vm.runInNewContext(fs.readFileSync(filename, 'utf8'), {
    module,
    exports: module.exports,
    require: (name) => dependencies[name] || {},
    Buffer,
    process,
    console,
    setTimeout,
    clearTimeout,
  }, { filename });
  return module.exports;
}

function fixture(options = {}, operatorDependencies = {}) {
  const logs = [];
  const log = Object.fromEntries(['error', 'warn', 'info', 'debug'].map((level) => [
    level, (message) => logs.push({ level, message }),
  ]));
  const socket = new EventEmitter();
  socket.remoteAddress = '192.0.2.10';
  socket.remotePort = 12345;
  socket.writes = [];
  socket.write = (data) => { socket.writes.push(Buffer.from(data)); return true; };
  socket.destroy = () => { socket.destroyed = true; };
  socket.end = () => { socket.ended = true; };
  const pool = { getFreeConnection: async () => 7, releaseConnection: () => {} };
  const emulator = loadModule('lib/mysqlServer.js', {
    './mysqlConstants': constants,
    './utill': { convertIP: (ip) => ip },
    './ConnectionPool': pool,
    './log': log,
    crypto,
    fs,
    tls,
  });
  const operator = loadModule('ClusterOperator/Operator.js', {
    net,
    '../lib/mysqlConstants': constants,
    '../lib/operatorAuth': { ...operatorAuth, peerURL: (ip, port) => `http://${ip}:${port}`, clientOptions: () => ({}) },
    '../lib/ConnectionPool': pool,
    '../lib/log': log,
    '../lib/sqlAnalyzer': loadModule('lib/sqlAnalyzer.js', {
      'sql-query-identifier': { identify },
      './log': log,
      '../ClusterOperator/config': { clientType: 'mariadb', containerDataPath: '' },
    }),
    ...operatorDependencies,
  });
  const server = emulator.createServer({
    socket,
    onAuthorize: async () => true,
    getPassword: () => TEST_PASSWORD,
    salt: TEST_SALT,
    onCommand: operator.handleCommand,
    onStmtResult: operator.handleStmtResult,
    operator: { status: 'OK', sessionQueries: {} },
    status: 'OK',
    isNotBacklogQuery: () => true,
    ...options,
  });
  server.connId = 7;
  server.onPacket = server.normalPacketHandler;
  socket.writes.length = 0;
  return {
    server, socket, logs, pool, operator, emulator,
  };
}

async function receive(server, payload, sequence = 0) {
  const header = Buffer.alloc(4);
  header.writeUIntLE(payload.length, 0, 3);
  header[3] = sequence;
  server.handleData(Buffer.concat([header, payload]));
  await server._packetQueue;
}

function hello(username = 'client', password = TEST_PASSWORD) {
  const header = Buffer.alloc(32);
  header.writeUInt32LE(constants.CLIENT_PROTOCOL_41 | constants.CLIENT_SECURE_CONNECTION);
  const response = token(password, TEST_SALT);
  return Buffer.concat([header, Buffer.from(`${username}\0`), Buffer.from([response.length]), response]);
}

test('unknown commands produce a contextual error log and ERR response', async () => {
  const { server, logs, socket } = fixture();
  await receive(server, Buffer.from([0x7f]));
  const failure = logs.find(({ level }) => level === 'error').message;
  assert.match(failure, /conn=7 peer=192\.0\.2\.10:12345 command=UNKNOWN\(0x7f\)/);
  assert.match(failure, /packet=1 seq=1 inFlight=true/);
  assert.match(failure, /errno=1047 sqlState=08S01.*Unknown Command: 127/);
  assert.equal(socket.writes[0][4], 0xff);
  assert.equal(socket.writes[0].readUInt16LE(5), 1047);
});

test('socket error, timeout and abnormal close retain the last command', async () => {
  const { server, logs, socket } = fixture();
  await receive(server, Buffer.from([constants.COM_PING]));
  socket.emit('error', Object.assign(new Error('connection reset'), { code: 'ECONNRESET' }));
  socket.emit('timeout');
  socket.emit('end');
  socket.emit('close', true);
  assert.ok(logs.some(({ level, message }) => level === 'error'
    && /COM_PING.*socket error: code=ECONNRESET.*Error: connection reset/.test(message)));
  assert.ok(logs.some(({ message }) => /socket timeout/.test(message)));
  assert.ok(logs.every(({ message }) => !/client ended connection/.test(message)));
  assert.ok(logs.some(({ level, message }) => level === 'warn' && /socket closed hadError=true/.test(message)));
});

test('partial packets are recorded on close without being logged as parsing errors', () => {
  const { server, logs, socket } = fixture();
  server.handleData(Buffer.from([20, 0, 0]));
  socket.emit('close', false);
  assert.equal(logs.length, 1);
  assert.match(logs[0].message, /bufferedBytes=3/);
  assert.equal(logs[0].level, 'warn');
});

test('malformed prepared packets and rejected handlers are logged; the queue continues', async () => {
  const { server, logs, socket } = fixture();
  await receive(server, Buffer.from([constants.COM_STMT_EXECUTE, 1]));
  assert.ok(logs.some(({ message }) => /COM_STMT_EXECUTE.*packet handler failed.*RangeError/.test(message)));
  server.onCommand = async () => { throw new Error('async handler failed'); };
  await receive(server, Buffer.from([constants.COM_PING]));
  assert.ok(logs.some(({ message }) => /COM_PING.*async handler failed/.test(message)));
  server.onCommand = () => server.sendOK({ message: 'OK' });
  await receive(server, Buffer.from([constants.COM_PING]));
  assert.equal(socket.writes.at(-1)[4], 0);
  assert.equal(server.packetInFlight, false);
});

test('missing packet handlers and framing failures are no longer silent', async () => {
  const { server, logs } = fixture();
  server.onPacket = null;
  await receive(server, Buffer.from([constants.COM_QUERY]));
  assert.ok(logs.some(({ message }) => /packet dropped.*No packet handler/.test(message)));
  server.readPackets = () => { throw new Error('bad framing'); };
  server.handleData(Buffer.alloc(4));
  assert.ok(logs.some(({ message }) => /packet framing failed.*bad framing/.test(message)));
  server.gatherIncoming = () => { throw new Error('bad data'); };
  server.handleData(Buffer.alloc(4));
  assert.ok(logs.some(({ message }) => /receiving data failed.*bad data/.test(message)));
});

test('authorization rejection and allocation failure are logged before closing', async () => {
  for (const allocationFailure of [false, true]) {
    const {
      server, logs, pool, socket,
    } = fixture({ onAuthorize: async () => allocationFailure });
    server.connId = null;
    server.onPacket = server.helloPacketHandler;
    pool.getFreeConnection = async () => { throw new Error('pool exhausted'); };
    // eslint-disable-next-line no-await-in-loop
    await receive(server, hello(), 1);
    assert.equal(socket.ended, true);
    assert.ok(logs.some(({ message }) => /command=HANDSHAKE.*authorization or connection allocation failed/.test(message)));
    assert.ok(logs.some(({ message }) => message.includes(allocationFailure ? 'pool exhausted' : 'Not Authorized')));
  }
});

test('bad, missing, replayed and malformed authentication cannot allocate a connection or run queued commands', async () => {
  const valid = hello();
  const wrong = Buffer.from(valid);
  wrong[wrong.length - 1] ^= 1;
  const unsupported = Buffer.from(valid);
  unsupported.writeUInt32LE(constants.CLIENT_PROTOCOL_41);
  const forgedTLS = Buffer.from(valid);
  forgedTLS.writeUInt32LE(forgedTLS.readUInt32LE(0) | constants.CLIENT_SSL);
  const unterminated = Buffer.concat([valid.subarray(0, 32), Buffer.from('client')]);
  const truncated = valid.subarray(0, valid.length - 1);
  const missing = Buffer.concat([valid.subarray(0, 32), Buffer.from('client\0\0')]);
  const missingDB = Buffer.from(valid);
  missingDB.writeUInt32LE(missingDB.readUInt32LE(0) | constants.CLIENT_CONNECT_WITH_DB);
  const wrongPlugin = Buffer.concat([valid, Buffer.from('caching_sha2_password')]);
  wrongPlugin.writeUInt32LE(wrongPlugin.readUInt32LE(0) | (1 << 19));
  const oversized = Buffer.from(valid);
  oversized[39] = 21;
  for (const [packet, options] of [
    [wrong, {}], [missing, {}], [unterminated, {}], [truncated, {}], [missingDB, {}],
    [Buffer.alloc(0), {}], [Buffer.alloc(31), {}], [unsupported, {}], [forgedTLS, {}],
    [valid, { salt: Buffer.from('different-salt-123456') }],
    [valid, { getPassword: undefined }], [valid, { getPassword: () => '' }],
    [wrongPlugin, {}], [oversized, {}],
  ]) {
    let allocations = 0;
    let authorizations = 0;
    let commands = 0;
    const {
      server, socket, pool, logs,
    } = fixture({
      onAuthorize: () => { authorizations += 1; return true; },
      onCommand: () => { commands += 1; },
      ...options,
    });
    pool.getFreeConnection = async () => { allocations += 1; return 7; };
    server.connId = null;
    server.onPacket = server.helloPacketHandler;
    // Queue a command immediately after the auth packet, before verification.
    const header = Buffer.alloc(4);
    header.writeUIntLE(packet.length, 0, 3);
    header[3] = 1;
    server.handleData(Buffer.concat([header, packet, Buffer.from([1, 0, 0, 0, constants.COM_PING])]));
    // eslint-disable-next-line no-await-in-loop
    await server._packetQueue;
    assert.equal(socket.ended, true);
    assert.equal(allocations, 0);
    assert.equal(authorizations, 0);
    assert.equal(commands, 0);
    assert.equal(socket.writes.length, 1);
    assert.equal(socket.writes[0][3], 2);
    assert.equal(socket.writes[0][4], 0xff);
    assert.equal(socket.writes[0].readUInt16LE(5), 1045);
    assert.equal(socket.writes[0].toString('ascii', 8, 13), '28000');
    assert.ok(logs.every(({ message }) => !message.includes(TEST_PASSWORD)));
  }
});

test('native-password plugin handshakes preserve the username and optional database', async () => {
  let received;
  const { server, socket } = fixture({ onAuthorize: (params) => { received = params; return true; } });
  const packet = Buffer.concat([hello(), Buffer.from('example_db\0mysql_native_password\0')]);
  packet.writeUInt32LE(packet.readUInt32LE(0) | constants.CLIENT_CONNECT_WITH_DB | (1 << 19) | (1 << 21));
  server.onPacket = server.helloPacketHandler;
  await receive(server, packet, 1);
  assert.equal(received.username, 'client');
  assert.equal(received.database, 'example_db');
  assert.equal(socket.writes[0][4], 0);
});

test('SHA2-first clients switch to native authentication before authorization or pool allocation', async () => {
  for (const [password, succeeds] of [[TEST_PASSWORD, true], ['wrong-password', false], ['', false]]) {
    let allocations = 0;
    let authorized;
    const { server, socket, pool } = fixture({ onAuthorize: (params) => { authorized = params; return true; } });
    server.connId = null;
    server.onPacket = server.helloPacketHandler;
    pool.getFreeConnection = async () => { allocations += 1; return 7; };
    const header = Buffer.alloc(32);
    header.writeUInt32LE(constants.CLIENT_PROTOCOL_41 | constants.CLIENT_SECURE_CONNECTION | constants.CLIENT_CONNECT_WITH_DB | (1 << 19) | (1 << 21));
    const packet = Buffer.concat([header, Buffer.from('client\0'), Buffer.from([32]), Buffer.alloc(32, 1), Buffer.from('example_db\0caching_sha2_password\0')]);
    // eslint-disable-next-line no-await-in-loop
    await receive(server, packet, 1);
    assert.equal(allocations, 0);
    assert.equal(authorized, undefined);
    const request = socket.writes[0];
    assert.equal(request[3], 2);
    assert.equal(request[4], 0xfe);
    const pluginEnd = request.indexOf(0, 5);
    assert.equal(request.toString('ascii', 5, pluginEnd), 'mysql_native_password');
    const challenge = request.subarray(pluginEnd + 1, request.length - 1);
    assert.equal(challenge.length, 20);
    assert.notDeepEqual(challenge, TEST_SALT);
    // eslint-disable-next-line no-await-in-loop
    await receive(server, token(password, challenge), 3);
    assert.equal(socket.writes[1][3], 4);
    assert.equal(socket.writes[1][4], succeeds ? 0 : 0xff);
    assert.equal(allocations, succeeds ? 1 : 0);
    if (succeeds) {
      assert.equal(authorized.username, 'client');
      assert.equal(authorized.database, 'example_db');
    } else {
      assert.equal(socket.writes[1].readUInt16LE(5), 1045);
      assert.equal(authorized, undefined);
      assert.equal(socket.ended, true);
    }
  }
});

test('auth-switch responses cannot replay the old challenge or execute a command instead of authenticating', async () => {
  for (const response of [token(TEST_PASSWORD, TEST_SALT), Buffer.from([constants.COM_PING]), Buffer.alloc(0), Buffer.alloc(21)]) {
    const { server, socket, pool } = fixture();
    server.connId = null;
    server.onPacket = server.helloPacketHandler;
    let allocations = 0;
    pool.getFreeConnection = async () => { allocations += 1; return 7; };
    const packet = Buffer.concat([hello(), Buffer.from('caching_sha2_password\0')]);
    packet.writeUInt32LE(packet.readUInt32LE(0) | (1 << 19));
    // eslint-disable-next-line no-await-in-loop
    await receive(server, packet, 1);
    // eslint-disable-next-line no-await-in-loop
    await receive(server, response, 3);
    assert.equal(allocations, 0);
    assert.equal(socket.writes[1][4], 0xff);
    assert.equal(socket.ended, true);
  }
});

test('disconnects during login never allocate after closure or leak a late pooled connection', async () => {
  for (const stage of ['authorization', 'allocation']) {
    for (const event of ['end', 'error', 'close', 'destroyed']) {
      let resume;
      let reached;
      const pending = new Promise((resolve) => { resume = resolve; });
      const waiting = new Promise((resolve) => { reached = resolve; });
      let allocations = 0;
      const released = [];
      const { server, socket, pool } = fixture({
        onAuthorize: async () => { if (stage === 'authorization') { reached(); await pending; } return true; },
      });
      server.connId = null;
      server.onPacket = server.helloPacketHandler;
      pool.getFreeConnection = async () => {
        allocations += 1;
        if (stage === 'allocation') { reached(); await pending; }
        return 7;
      };
      pool.releaseConnection = (id) => released.push(id);
      const login = receive(server, hello(), 1);
      // eslint-disable-next-line no-await-in-loop
      await waiting;
      if (event === 'destroyed') socket.destroy();
      else socket.emit(event, event === 'error' ? new Error('client dropped') : false);
      resume();
      // eslint-disable-next-line no-await-in-loop
      await login;
      assert.equal(allocations, stage === 'authorization' ? 0 : 1);
      assert.deepEqual(released, stage === 'authorization' ? [] : [7]);
      assert.equal(server.connId, null);
      assert.equal(socket.writes.length, 0);
      socket.emit('end');
      socket.emit('close', false);
      assert.deepEqual(released, stage === 'authorization' ? [] : [7]);
    }
  }
});

test('a close-only event releases an authenticated connection exactly once', () => {
  const { socket, pool, server } = fixture();
  const released = [];
  pool.releaseConnection = (id) => released.push(id);
  socket.emit('close', false);
  socket.emit('end');
  assert.deepEqual(released, [7]);
  assert.equal(server.connId, null);
});

test('master proofs stay bound to their original connection after replacement or cleanup', () => {
  let options;
  const conn = new EventEmitter();
  conn.io = { engine: { id: 'original-session' } };
  conn.disconnect = () => {};
  const { operator } = fixture({}, {
    'socket.io-client': { io: { connect: (_url, opts) => { options = opts; return conn; } } },
    '../lib/operatorAuth': {
      peerURL: () => 'http://127.0.0.1', clientOptions: (getId) => ({ auth: (callback) => callback(getId()) }),
    },
  });
  operator.masterNode = '127.0.0.1';
  operator.initMasterConnection();
  operator.masterWSConn = { io: { engine: { id: 'replacement-session' } } };
  options.auth((id) => assert.equal(id, 'original-session'));
  operator.masterWSConn = null;
  options.auth((id) => assert.equal(id, 'original-session'));
});

test('master connection setup failures are caught without dereferencing a missing socket', () => {
  const { operator, logs } = fixture({}, {
    'socket.io-client': { io: { connect: () => { throw new Error('connection setup failed'); } } },
  });
  operator.masterNode = '127.0.0.1';
  assert.doesNotThrow(() => operator.initMasterConnection());
  assert.ok(logs.some(({ message }) => String(message).includes('connection setup failed')));
});

test('operator requires the configured username even for whitelisted and application IPs', () => {
  const config = { dbUser: 'root', whiteListedIps: '192.0.2.10', authMasterOnly: false };
  const { operator } = fixture({}, { './config': config });
  const context = {
    status: 'OK', operator: { status: 'OK', ghosted: false, IamMaster: false }, appIPList: ['192.0.2.10'],
  };
  assert.equal(operator.handleAuthorize.call(context, { username: 'root', remoteIP: '192.0.2.10' }), true);
  assert.equal(operator.handleAuthorize.call(context, { username: 'attacker', remoteIP: '192.0.2.10' }), false);
  config.whiteListedIps = '';
  assert.equal(operator.handleAuthorize.call(context, { username: 'attacker', remoteIP: '192.0.2.10' }), false);
  assert.equal(operator.handleAuthorize.call(context, { username: 'root', remoteIP: '192.0.2.10' }), true);
  assert.equal(operator.handleAuthorize.call(context, { username: 'root', remoteIP: '203.0.113.10' }), false);
  context.operator.status = 'IMPORT_FAILED';
  assert.equal(context.status, 'OK');
  assert.equal(operator.handleAuthorize.call(context, { username: 'root', remoteIP: '192.0.2.10' }), false);
});

test('master DB admission requires an admitted replication peer, not raw connections or discovery', () => {
  const config = { dbUser: 'root', whiteListedIps: '127.0.0.1', operatorAuthEnforceAt: '2000-01-01T00:00:00Z' };
  const { operator } = fixture({}, { './config': config });
  const sockets = new Map();
  const context = {
    status: 'OK',
    operator: {
      status: 'OK', ghosted: false, IamMaster: true, serverSocket: { engine: { clientsCount: 99 }, sockets: { sockets } },
    },
  };
  const params = { username: 'root', remoteIP: '127.0.0.1' };
  assert.equal(operator.handleAuthorize.call(context, params), false);
  const peer = { connected: true, data: { operatorAuthenticated: true, operatorReplica: false } };
  sockets.set('peer', peer);
  assert.equal(operator.handleAuthorize.call(context, params), false);
  peer.data.operatorReplica = true;
  assert.equal(operator.handleAuthorize.call(context, params), true);
  peer.data.operatorAuthenticated = false;
  assert.equal(operator.handleAuthorize.call(context, params), false);
  config.operatorAuthEnforceAt = '2100-01-01T00:00:00Z';
  assert.equal(operator.handleAuthorize.call(context, params), true);
  peer.connected = false;
  assert.equal(operator.handleAuthorize.call(context, params), false);
});

test('automatic local-network authorization accepts only valid RFC1918 IPv4 addresses', () => {
  const config = { dbUser: 'root', whiteListedIps: '', authMasterOnly: false };
  const { operator } = fixture({}, { './config': config });
  function authorize(remoteIP, username = 'root') {
    // Match production: every connection gets its own server context.
    return operator.handleAuthorize.call({
      status: 'OK', operator: { status: 'OK', ghosted: false, IamMaster: false }, appIPList: [], authorizedApp: null,
    }, { remoteIP, username });
  }
  for (const ip of [
    '10.0.0.0', '10.0.0.1', '10.255.255.255',
    '172.16.0.0', '172.17.0.2', '172.31.255.255',
    '192.168.0.0', '192.168.1.5', '192.168.255.255',
  ]) {
    assert.equal(authorize(ip), true, ip);
    assert.equal(authorize(ip, 'wrong-user'), false, ip);
  }
  for (const ip of [
    '9.255.255.255', '11.0.0.0', '172.0.0.1', '172.15.255.255',
    '172.32.0.0', '172.217.0.1', '172.255.255.255',
    '192.167.255.255', '192.169.0.0', '8.8.8.8', '100.64.0.1',
    '127.0.0.1', '169.254.1.1', '::1', 'fc00::1',
    '172', '172.evil', '172.16.0.256', '172.016.0.1', '172.16.0.1.extra', '', undefined,
  ]) assert.equal(authorize(ip), false, String(ip));
  config.authMasterOnly = true;
  assert.equal(authorize('172.17.0.2'), false);
  const masterContext = {
    status: 'OK',
    operator: {
      status: 'OK', ghosted: false, IamMaster: true, serverSocket: { sockets: { sockets: new Map([['replica', { connected: true, data: { operatorAuthenticated: true, operatorReplica: true } }]]) } },
    },
    appIPList: [],
  };
  assert.equal(operator.handleAuthorize.call(masterContext, { username: 'root', remoteIP: '172.17.0.2' }), true);
  masterContext.operator.ghosted = true;
  assert.equal(operator.handleAuthorize.call(masterContext, { username: 'root', remoteIP: '172.17.0.2' }), false);
});

test('public 172 addresses require explicit whitelist or discovered application membership', () => {
  const ip = '172.32.10.20';
  const config = { dbUser: 'root', whiteListedIps: '', authMasterOnly: false };
  const { operator } = fixture({}, { './config': config });
  const context = { status: 'OK', operator: { status: 'OK', ghosted: false, IamMaster: false }, appIPList: [] };
  const params = { username: 'root', remoteIP: ip };
  assert.equal(operator.handleAuthorize.call(context, params), false);
  config.whiteListedIps = ip;
  assert.equal(operator.handleAuthorize.call(context, params), true);
  config.whiteListedIps = '';
  context.appIPList = [ip];
  assert.equal(operator.handleAuthorize.call(context, params), true);
  assert.equal(operator.handleAuthorize.call(context, { ...params, username: 'wrong-user' }), false);
});

test('missing or empty DB environment values retain root/secret and reject blank client passwords', async () => {
  for (const env of [{}, { DB_USER: '', DB_INIT_PASS: '' }]) {
    const module = { exports: {} };
    vm.runInNewContext(fs.readFileSync(path.join(__dirname, '../ClusterOperator/config.js'), 'utf8'), {
      module, process: { env },
    });
    const config = module.exports;
    assert.equal(config.dbUser, 'root');
    assert.equal(config.dbPass, 'secret');
    for (const password of ['secret', '']) {
      const { server, socket, operator } = fixture({ getPassword: () => config.dbPass }, { './config': config });
      server.status = 'OK';
      server.operator.ghosted = false;
      server.appIPList = [];
      config.whiteListedIps = '192.0.2.10';
      server.onAuthorize = operator.handleAuthorize;
      server.onPacket = server.helloPacketHandler;
      // eslint-disable-next-line no-await-in-loop
      await receive(server, hello('root', password), 1);
      assert.equal(socket.writes[0][4], password ? 0 : 0xff);
      assert.equal(Boolean(socket.ended), !password);
    }
  }
});

test('successful handshake, ping and clean disconnect do not emit logs', async () => {
  const { server, logs, socket } = fixture();
  server.onPacket = server.helloPacketHandler;
  await receive(server, hello(), 1);
  await receive(server, Buffer.from([constants.COM_PING]));
  server.end();
  socket.emit('end');
  socket.emit('close', false);
  assert.equal(logs.length, 0);
  assert.equal(socket.writes.length, 2);
  assert.equal(socket.writes[0][3], 2);
  assert.equal(socket.writes[1][3], 1);
});

test('prepared read failures reach the client as ERR with original DB error details', async () => {
  const {
    server, logs, pool, socket,
  } = fixture();
  const error = Object.assign(new Error('table missing'), {
    code: 'ER_NO_SUCH_TABLE', errno: 1146, sqlState: '42S02',
  });
  let restored = false;
  pool.getConnectionById = () => ({
    disableSocketWrite() {},
    query: async () => [null, null, error],
    setSocket() { restored = true; },
  });
  pool.getSocketById = () => socket;
  server.preparedStatements.set(1, { sql: 'SELECT * FROM missing', numParams: 0 });
  await receive(server, Buffer.from([constants.COM_STMT_EXECUTE, 1, 0, 0, 0, 0, 1, 0, 0, 0]));
  assert.equal(restored, true);
  assert.equal(socket.writes.length, 1);
  assert.equal(socket.writes[0][4], 0xff);
  assert.equal(socket.writes[0].readUInt16LE(5), 1146);
  assert.equal(socket.writes[0].toString('ascii', 8, 13), '42S02');
  assert.ok(logs.some(({ message }) => /COM_STMT_EXECUTE.*code=ER_NO_SUCH_TABLE errno=1146 sqlState=42S02/.test(message)));
});

test('unavailable prepared query paths return errors instead of success', async () => {
  for (const reason of ['status', 'pool', 'write']) {
    const {
      server, socket, pool, logs,
    } = fixture();
    if (reason === 'status') server.operator.status = 'SYNC';
    pool.getConnectionById = () => (reason === 'pool' ? null : {
      disableSocketWrite() {}, setSocket() {},
    });
    pool.getSocketById = () => socket;
    server.operator.sendWriteQuery = async () => null;
    server.preparedStatements.set(1, { sql: 'INSERT INTO t VALUES (1)', numParams: 0 });
    // eslint-disable-next-line no-await-in-loop
    await receive(server, Buffer.from([constants.COM_STMT_EXECUTE, 1, 0, 0, 0, 0, 1, 0, 0, 0]));
    assert.equal(socket.writes[0][4], 0xff, reason);
    assert.ok(logs.some(({ level }) => level === 'error'), reason);
  }
});

test('command exceptions include context and live restore status rejects established clients', async () => {
  const { server, logs } = fixture();
  await receive(server, Buffer.from([constants.COM_QUERY]));
  assert.ok(logs.some(({ message }) => /COM_QUERY.*command failed.*TypeError/.test(message)));
  server.operator.status = 'IMPORT_FAILED';
  await receive(server, Buffer.from([constants.COM_QUERY]));
  assert.equal(server.status, 'OK');
  assert.equal(server.socket.writes.at(-1)[4], 0xff);
});

test('prepared write failures from master and replica retain the database error', async () => {
  const error = Object.assign(new Error('duplicate entry'), { errno: 1062, sqlState: '23000' });
  for (const result of [[[null, null, error], 123, 456], [null, null, error]]) {
    const {
      server, pool, socket, logs,
    } = fixture();
    pool.getConnectionById = () => ({ disableSocketWrite() {}, setSocket() {} });
    pool.getSocketById = () => socket;
    server.operator.sendWriteQuery = async () => result;
    server.preparedStatements.set(1, { sql: 'INSERT INTO t VALUES (1)', numParams: 0 });
    // eslint-disable-next-line no-await-in-loop
    await receive(server, Buffer.from([constants.COM_STMT_EXECUTE, 1, 0, 0, 0, 0, 1, 0, 0, 0]));
    assert.equal(socket.writes[0][4], 0xff);
    assert.equal(socket.writes[0].readUInt16LE(5), 1062);
    assert.ok(logs.some(({ message }) => /errno=1062 sqlState=23000.*duplicate entry/.test(message)));
  }
});

test('synchronous write and end failures use the operator error logger', () => {
  const { server, socket, logs } = fixture();
  socket.write = () => { throw new Error('write failed'); };
  assert.throws(() => server.sendOK({ message: 'OK' }), /write failed/);
  socket.end = () => { throw new Error('end failed'); };
  server.end();
  assert.ok(logs.some(({ message }) => /socket write failed.*write failed/.test(message)));
  assert.ok(logs.some(({ message }) => /ending connection failed.*end failed/.test(message)));
});

async function connectedClient(t, options = {}, operatorDependencies = {}) {
  const context = fixture(options, operatorDependencies);
  const { server, socket } = context;
  const stream = new Duplex({
    read() {},
    write(chunk, encoding, callback) {
      socket.emit('data', Buffer.from(chunk));
      callback();
    },
  });
  socket.write = (data) => { socket.writes.push(Buffer.from(data)); return stream.push(Buffer.from(data)); };
  socket.end = () => stream.push(null);
  const connecting = mysql.createConnection({
    stream, user: 'client', password: TEST_PASSWORD, multipleStatements: true,
  });
  server.onPacket = server.helloPacketHandler;
  server.sequence = 0;
  server.sendServerHello();
  const client = await connecting;
  const clientErrors = [];
  client.on('error', (err) => clientErrors.push(err));
  t.after(() => { client.destroy(); stream.destroy(); });
  return { ...context, client, clientErrors };
}

function batchBackend(context) {
  const { server, socket, pool } = context;
  const executed = [];
  const replicated = [];
  let forwarding = true;
  const backend = {
    disableSocketWrite() { forwarding = false; },
    setSocket() { forwarding = true; },
    async query(sql) {
      executed.push(typeof sql === 'string' ? sql : sql.sql);
      const result = {
        affectedRows: 1, insertId: 0, serverStatus: constants.SERVER_STATUS_AUTOCOMMIT, warningStatus: 0,
      };
      // Each independent backend command starts at sequence 1 with MORE_RESULTS clear.
      if (forwarding) socket.write(Buffer.from([7, 0, 0, 1, 0, 1, 0, 2, 0, 0, 0]));
      return [result, undefined];
    },
  };
  pool.getConnectionById = () => backend;
  pool.getSocketById = () => socket;
  const write = async (sql) => {
    replicated.push(sql);
    const [result] = await backend.query(sql);
    return [result, replicated.length, Date.now()];
  };
  server.sendWriteQuery = write;
  server.operator.sendWriteQuery = write;
  return { backend, executed, replicated };
}

test('mysql2 receives nine chained write results and can run the next query', { timeout: 5000 }, async (t) => {
  const context = await connectedClient(t);
  const { client, clientErrors } = context;
  const { executed, replicated } = batchBackend(context);
  const statements = Array.from({ length: 8 }, (_, i) => `CREATE TABLE t${i} (id INT)`);
  statements.push('INSERT INTO t0 VALUES (1)');
  const [results] = await client.query(statements.join('; '));
  await context.server._packetQueue;
  await client.ping();
  assert.equal(results.length, 9);
  assert.equal(executed.length, 9);
  assert.equal(replicated.length, 9);
  await client.query('INSERT INTO t0 VALUES (2)');
  assert.equal(clientErrors.length, 0);
});

test('mixed batches preserve SELECT rows, binary data and large UTF-8 values', { timeout: 5000 }, async (t) => {
  const context = await connectedClient(t);
  const { client, clientErrors } = context;
  const { backend, replicated } = batchBackend(context);
  const query = backend.query.bind(backend);
  const text = '\u20ac'.repeat(1500);
  const binary = Buffer.from([0, 0xff, 0xfe, 0x80]);
  const columns = ['payload', 'duplicate', 'duplicate', 'raw_data'].map((name, i) => ({
    name, columnType: i === 3 ? 252 : 253, characterSet: i === 3 ? 63 : 8,
  }));
  backend.query = async (sql) => {
    const result = await query(sql);
    if (sql.sql && sql.sql.startsWith('SELECT')) {
      assert.equal(sql.rowsAsArray, true);
      return [[[text, 'first', 'second', binary], [null, '', 'third', Buffer.alloc(0)]], columns];
    }
    return result;
  };
  const [results] = await client.query({
    sql: 'SELECT payload, duplicate, duplicate, raw_data FROM t; INSERT INTO t VALUES (1); SELECT payload, duplicate, duplicate, raw_data FROM t',
    rowsAsArray: true,
  });
  assert.equal(results.length, 3);
  assert.deepEqual(results[0], [[text, 'first', 'second', binary], [null, '', 'third', Buffer.alloc(0)]]);
  assert.equal(results[1].affectedRows, 1);
  assert.deepEqual(results[2], results[0]);
  assert.equal(replicated.length, 1);
  await client.ping();
  assert.equal(clientErrors.length, 0);
});

test('a failed batch stops at the error and mysql2 can reuse the connection', { timeout: 5000 }, async (t) => {
  const context = await connectedClient(t);
  const { client, server, logs } = context;
  batchBackend(context);
  const write = server.operator.sendWriteQuery;
  const attempts = [];
  const error = Object.assign(new Error('duplicate entry'), { errno: 1062, sqlState: '23000' });
  server.operator.sendWriteQuery = async (sql) => {
    attempts.push(sql);
    if (attempts.length === 2) return [[null, null, error], 2, Date.now()];
    return write(sql);
  };
  await assert.rejects(client.query('INSERT INTO t VALUES (1); INSERT INTO t VALUES (1); INSERT INTO t VALUES (3)'), {
    errno: 1062, sqlState: '23000',
  });
  assert.equal(attempts.length, 2);
  assert.ok(logs.some(({ message }) => /multi-statement query failed at statement=2\/3/.test(message)));
  await client.ping();
  await client.query('INSERT INTO t VALUES (4)');
});

test('batch OK packets preserve status, warnings and large insert IDs across sequence wrap', { timeout: 5000 }, async (t) => {
  const context = await connectedClient(t);
  const { client, server, clientErrors } = context;
  batchBackend(context);
  const insertId = 2 ** 32;
  server.operator.sendWriteQuery = async () => [{
    affectedRows: 2 ** 25,
    insertId,
    serverStatus: constants.SERVER_STATUS_IN_TRANS,
    warningStatus: 3,
  }, 1, Date.now()];
  const [results] = await client.query(Array(260).fill('INSERT INTO t VALUES (1)').join('; '));
  assert.equal(results.length, 260);
  // eslint-disable-next-line no-bitwise
  assert.equal(results[0].serverStatus, constants.SERVER_STATUS_IN_TRANS | constants.SERVER_MORE_RESULTS_EXISTS);
  assert.equal(results.at(-1).serverStatus, constants.SERVER_STATUS_IN_TRANS);
  assert.equal(results[0].warningStatus, 3);
  assert.equal(results[0].insertId, insertId);
  assert.equal(results[0].affectedRows, 2 ** 25);
  await client.ping();
  assert.equal(clientErrors.length, 0);
});

test('follower waits for delayed replication echoes before finishing a batch', { timeout: 5000 }, async (t) => {
  const master = new EventEmitter();
  master.disconnect = () => {};
  let sequence = 0;
  const applications = [];
  const acknowledgements = [];
  let context;
  const backlog = {
    sequenceNumber: 0,
    async pushQuery(sql, seq, timestamp, buffer, connId) {
      this.sequenceNumber = seq;
      const result = await context.pool.getConnectionById(connId).query(sql);
      return [result[0], seq, timestamp];
    },
  };
  context = await connectedClient(t, {}, {
    'socket.io-client': { io: { connect: () => master } },
    './Backlog': backlog,
  });
  const {
    operator, server, client, clientErrors,
  } = context;
  const { backend, executed } = batchBackend(context);
  let release;
  const delay = new Promise((resolve) => { release = resolve; });
  const query = backend.query.bind(backend);
  backend.query = async (sql) => { await delay; return query(sql); };
  operator.masterNode = '192.0.2.1';
  operator.IamMaster = false;
  operator.status = 'OK';
  operator.initMasterConnection();
  server.operator = operator;
  const apply = master.listeners('query')[0];
  master.on('writeQuery', (sql, connId, callback) => {
    sequence += 1;
    applications.push(apply(sql, sequence, Date.now(), connId));
    // Socket.IO delivers the echo before the ack, but does not await its handler.
    callback({ status: 'OK', result: { affectedRows: 1, insertId: 0, serverStatus: 2 } });
    acknowledgements.push(sequence);
  });
  const batch = client.query('CREATE TABLE t (id INT); INSERT INTO t VALUES (1)');
  await new Promise((resolve) => { setImmediate(resolve); });
  release();
  const [results] = await batch;
  await Promise.all(applications);
  await client.ping();
  assert.equal(results.length, 2);
  assert.equal(acknowledgements.length, 2);
  assert.equal(executed.length, 2);
  assert.equal(clientErrors.length, 0);
});

test('a buffered client echo stays pending until the missing replication sequence arrives', async () => {
  const master = new EventEmitter();
  master.disconnect = () => {};
  const applied = [];
  const backlog = {
    sequenceNumber: 0,
    async pushQuery(sql, seq, timestamp) {
      applied.push(seq);
      this.sequenceNumber = seq;
      return [{ affectedRows: 1 }, seq, timestamp];
    },
  };
  const { operator } = fixture({}, {
    'socket.io-client': { io: { connect: () => master } },
    'memory-cache': { get: () => true },
    './Backlog': backlog,
  });
  operator.masterNode = '192.0.2.1';
  operator.status = 'OK';
  operator.initMasterConnection();
  const receiveEcho = master.listeners('query')[0];
  let buffered;
  master.on('writeQuery', (sql, connId, ack) => {
    buffered = receiveEcho(sql, 2, Date.now(), connId);
    ack({ status: 'OK', result: { affectedRows: 1 } });
  });
  let completed = false;
  const write = operator.sendWriteQuery('INSERT INTO t VALUES (1)', 0, null, null, true).then((result) => {
    completed = true;
    return result;
  });
  await buffered;
  assert.equal(completed, false);
  assert.equal(operator.pendingLocalWrites.size, 1);
  await receiveEcho('CREATE TABLE t (id INT)', 1, Date.now(), false);
  assert.equal((await write).affectedRows, 1);
  assert.deepEqual(applied, [1, 2]);
  assert.equal(operator.pendingLocalWrites.size, 0);
});

test('disconnect waits for an already running local apply before releasing suppression', async () => {
  const master = new EventEmitter();
  master.disconnect = () => {};
  let release;
  const delay = new Promise((resolve) => { release = resolve; });
  const backlog = {
    sequenceNumber: 0,
    async pushQuery(sql, seq, timestamp) {
      this.sequenceNumber = seq;
      await delay;
      return [{ affectedRows: 1 }, seq, timestamp];
    },
  };
  const { operator } = fixture({}, {
    'socket.io-client': { io: { connect: () => master } }, './Backlog': backlog,
  });
  operator.masterNode = '192.0.2.1';
  operator.status = 'OK';
  operator.initMasterConnection();
  const receiveEcho = master.listeners('query')[0];
  let application;
  master.on('writeQuery', (sql, connId, ack) => {
    application = receiveEcho(sql, 1, Date.now(), connId);
    ack({ status: 'OK', result: { affectedRows: 1 } });
  });
  let completed = false;
  const write = operator.sendWriteQuery('INSERT INTO t VALUES (1)', 0, null, null, true).catch((error) => {
    completed = true;
    return error;
  });
  operator.closeMasterConnection();
  await new Promise((resolve) => { setImmediate(resolve); });
  assert.equal(completed, false);
  release();
  await application;
  assert.match((await write).message, /Master disconnected/);
  assert.equal(operator.pendingLocalWrites.size, 0);
});

test('local replication errors reject the originating write and clear its pending state', async () => {
  const master = new EventEmitter();
  const error = Object.assign(new Error('local apply failed'), { errno: 1146, sqlState: '42S02' });
  const { operator, logs } = fixture({}, {
    './Backlog': { pushQuery: async () => [[null, null, error], 1, Date.now()] },
  });
  master.on('writeQuery', (sql, id, ack) => {
    operator.applyReplicatedQuery(sql, 1, Date.now(), id);
    ack({ status: 'OK', result: { affectedRows: 1 } });
  });
  await assert.rejects(operator.forwardClientWrite('INSERT INTO t VALUES (1)', 0, master), { errno: 1146 });
  assert.equal(operator.pendingLocalWrites.size, 0);
  assert.ok(logs.some(({ message }) => /replication conn=0 seq=1.*local apply failed/.test(message)));
});

// Exercise the real Operator listener and MySQL TLS upgrade over TCP with
// real client implementations. The database pool is isolated as in the other
// protocol tests so no external database or cluster is required.
function tlsCertificates(t) {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), 'mysql-tls-test-'));
  t.after(() => fs.rmSync(directory, { recursive: true, force: true }));
  const cert = path.join(directory, 'cert.pem');
  const key = path.join(directory, 'key.pem');
  const args = ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
    '-keyout', key, '-out', cert, '-subj', '/CN=localhost', '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1'];
  execFileSync('openssl', args, { stdio: 'ignore' });
  return { cert, key, ca: fs.readFileSync(cert) };
}

async function tlsListener(t, settings) {
  const { emulator, pool, logs } = fixture();
  const sockets = new Set();
  const allocated = new Map();
  const released = [];
  let nextId = 0;
  let listener;
  const config = {
    externalDBPort: 0, dbUser: 'client', whiteListedIps: '127.0.0.1', ...settings,
  };
  const operator = loadModule('ClusterOperator/Operator.js', {
    net: {
      ...net,
      createServer(handler) {
        listener = net.createServer((socket) => {
          sockets.add(socket);
          socket.once('close', () => sockets.delete(socket));
          handler(socket);
        });
        const listen = listener.listen.bind(listener);
        listener.listen = (port) => listen(port, '127.0.0.1');
        return listener;
      },
    },
    './config': config,
    './Security': { getKey: () => TEST_PASSWORD },
    '../lib/mysqlServer': emulator,
    '../lib/mysqlConstants': constants,
    '../lib/log': Object.fromEntries(['error', 'warn', 'info', 'debug'].map((level) => [
      level, (message) => logs.push({ level, message }),
    ])),
  });
  pool.getFreeConnection = async (socket) => {
    const id = nextId;
    nextId += 1;
    allocated.set(id, socket);
    return id;
  };
  pool.releaseConnection = (id) => { released.push(id); allocated.delete(id); };
  operator.status = 'OK';
  operator.localDB = { serverVersion: '8.0.36' };
  const fields = [{ name: 'value', columnType: constants.MYSQL_TYPE_LONG }];
  const { handleCommand } = operator;
  operator.handleCommand = function handleQuery(params) {
    if (params.command === constants.COM_QUERY) {
      if (/^SELECT 42/i.test(params.extra.toString())) {
        this.sendDefinitions(fields);
        this.sendRows([[42]]);
      } else {
        this.sendOK({ message: 'OK' });
      }
      return;
    }
    handleCommand.call(this, params);
  };
  operator.handleStmtResult = async () => ({ fields, rows: [{ value: 42 }] });
  operator.initInBoundConnections('mysql');
  assert.ok(listener, logs.map(({ message }) => String(message)).join('\n'));
  t.after(async () => {
    for (const socket of allocated.values()) socket.destroy();
    for (const socket of sockets) socket.destroy();
    await new Promise((resolve) => { listener.close(resolve); });
  });
  await once(listener, 'listening');
  return {
    port: listener.address().port, allocated, released, logs,
  };
}

test('MySQL TLS configuration requires a valid certificate and key', (t) => {
  const { emulator } = fixture();
  const { cert, key } = tlsCertificates(t);
  assert.equal(emulator.createTLSContext({}), null);
  assert.throws(() => emulator.createTLSContext({ dbTLSCert: cert }), /DB_TLS_CERT and DB_TLS_KEY/);
  assert.throws(() => emulator.createTLSContext({ dbTLSKey: key }), /DB_TLS_CERT and DB_TLS_KEY/);
  assert.throws(() => emulator.createTLSContext({ dbTLSRequired: true }), /DB_TLS_CERT and DB_TLS_KEY/);
  assert.throws(() => emulator.createTLSContext({ dbTLSCert: cert, dbTLSKey: cert }));
  assert.ok(emulator.createTLSContext({ dbTLSCert: cert, dbTLSKey: key }));
});

test('mysql2 and MariaDB negotiate TLS, authenticate and run queries; optional TLS permits legacy clients', { timeout: 15000 }, async (t) => {
  const { cert, key, ca } = tlsCertificates(t);
  const listener = await tlsListener(t, { dbTLSCert: cert, dbTLSKey: key });
  const options = {
    host: '127.0.0.1', port: listener.port, user: 'client', password: TEST_PASSWORD,
  };
  const secure = await mysql.createConnection({
    ...options,
    ssl: {
      ca, verifyIdentity: true, minVersion: 'TLSv1.2', maxVersion: 'TLSv1.2',
    },
  });
  t.after(() => secure.destroy());
  assert.equal(secure.connection.stream.getProtocol(), 'TLSv1.2');
  assert.equal(secure.connection.stream.encrypted, true);
  assert.equal(secure.connection.stream.authorized, true);
  assert.equal([...listener.allocated.values()][0].encrypted, true);
  await secure.ping();
  assert.equal((await secure.query('SELECT 42 AS value'))[0][0].value, 42);
  assert.equal((await secure.execute('SELECT ? AS value', [42]))[0][0].value, 42);
  const mariaClient = await maria.createConnection({ ...options, ssl: { ca }, timezone: 'Z' });
  t.after(() => mariaClient.destroy());
  assert.equal((await mariaClient.query('SELECT 42 AS value'))[0].value, 42);
  const plain = await mysql.createConnection(options);
  t.after(() => plain.destroy());
  assert.equal(Boolean(plain.connection.stream.encrypted), false);
  await plain.ping();
  const serverClosed = Promise.all([...listener.allocated.values()].map((socket) => once(socket, 'close')));
  await secure.end();
  await mariaClient.end();
  await plain.end();
  await serverClosed;
  assert.equal(listener.allocated.size, 0);
  assert.deepEqual(listener.released.sort(), [0, 1, 2]);
});

test('required MySQL TLS rejects plaintext, untrusted certificates and invalid credentials before pool allocation', { timeout: 15000 }, async (t) => {
  const { cert, key, ca } = tlsCertificates(t);
  const listener = await tlsListener(t, { dbTLSCert: cert, dbTLSKey: key, dbTLSRequired: true });
  const options = {
    host: '127.0.0.1', port: listener.port, user: 'client', password: TEST_PASSWORD,
  };
  await assert.rejects(mysql.createConnection(options), { errno: 1045 });
  await assert.rejects(mysql.createConnection({ ...options, ssl: {} }), /self.signed certificate/i);
  await assert.rejects(mysql.createConnection({
    ...options, host: 'wrong.test', stream: net.connect(listener.port, '127.0.0.1'), ssl: { ca, verifyIdentity: true },
  }), /hostname\/ip does not match/i);
  await assert.rejects(mysql.createConnection({ ...options, ssl: { ca }, password: 'wrong' }), { errno: 1045 });
  await assert.rejects(mysql.createConnection({ ...options, ssl: { ca }, user: 'wrong' }), { errno: 1045 });
  assert.equal(listener.allocated.size, 0);
  assert.equal(listener.released.length, 0);
  const secure = await mysql.createConnection({
    ...options, ssl: { ca, minVersion: 'TLSv1.3', maxVersion: 'TLSv1.3' },
  });
  t.after(() => secure.destroy());
  assert.equal(secure.connection.stream.getProtocol(), 'TLSv1.3');
  await secure.ping();
  await secure.end();
});

test('MySQL TLS handles a fragmented SSLRequest followed by a coalesced TLS ClientHello', { timeout: 15000 }, async (t) => {
  const { cert, key, ca } = tlsCertificates(t);
  const { port } = await tlsListener(t, { dbTLSCert: cert, dbTLSKey: key, dbTLSRequired: true });
  const socket = net.connect(port, '127.0.0.1');
  let pending = Buffer.alloc(0);
  let combined = false;
  const stream = new Duplex({
    read() {},
    write(chunk, encoding, callback) {
      if (combined) {
        socket.write(chunk, callback);
        return;
      }
      pending = Buffer.concat([pending, chunk]);
      if (pending.length <= 36) {
        callback();
        return;
      }
      // SSLRequest has a 32-byte payload. First send part of its packet,
      // then send the remainder together with the start of the TLS record.
      assert.equal(pending.readUIntLE(0, 3), 32);
      combined = true;
      socket.write(pending.subarray(0, 7), () => {
        setTimeout(() => socket.write(pending.subarray(7), callback), 20);
      });
    },
    final(callback) { socket.end(callback); },
  });
  socket.on('data', (data) => stream.push(data));
  socket.on('end', () => stream.push(null));
  socket.on('error', (err) => stream.destroy(err));
  t.after(() => { stream.destroy(); socket.destroy(); });
  const client = await mysql.createConnection({
    stream, host: '127.0.0.1', user: 'client', password: TEST_PASSWORD, ssl: { ca },
  });
  t.after(() => client.destroy());
  assert.equal(combined, true);
  await client.ping();
  await client.end();
});

test('MySQL TLS cannot be bypassed by piping plaintext authentication after an SSLRequest', { timeout: 15000 }, async (t) => {
  const { cert, key } = tlsCertificates(t);
  const listener = await tlsListener(t, { dbTLSCert: cert, dbTLSKey: key });
  const socket = net.connect(listener.port, '127.0.0.1');
  t.after(() => socket.destroy());
  const [greeting] = await once(socket, 'data');
  const saltStart = greeting.indexOf(0, 5) + 5;
  const salt = Buffer.concat([greeting.subarray(saltStart, saltStart + 8), greeting.subarray(saltStart + 27, saltStart + 39)]);
  assert.equal(salt.length, 20);
  const request = Buffer.alloc(36);
  request.writeUIntLE(32, 0, 3);
  request[3] = 1;
  request.writeUInt32LE(constants.CLIENT_PROTOCOL_41 | constants.CLIENT_SECURE_CONNECTION | constants.CLIENT_SSL, 4);
  const login = hello();
  token(TEST_PASSWORD, salt).copy(login, login.length - 20);
  const loginHeader = Buffer.alloc(4);
  loginHeader.writeUIntLE(login.length, 0, 3);
  loginHeader[3] = 2;
  const closed = once(socket, 'close');
  socket.write(Buffer.concat([request, loginHeader, login]));
  await closed;
  assert.equal(listener.allocated.size, 0);
  assert.equal(listener.released.length, 0);
});

test('MySQL TLS capability is absent when certificates are unset', { timeout: 5000 }, async (t) => {
  const { port } = await tlsListener(t, {});
  await assert.rejects(mysql.createConnection({
    host: '127.0.0.1', port, user: 'client', password: TEST_PASSWORD, ssl: {},
  }), { code: 'HANDSHAKE_NO_SSL_SUPPORT' });
});

test('MySQL TLS protocol errors after authentication release the pooled connection', { timeout: 5000 }, async (t) => {
  const { cert, key, ca } = tlsCertificates(t);
  const listener = await tlsListener(t, { dbTLSCert: cert, dbTLSKey: key });
  const raw = net.connect(listener.port, '127.0.0.1');
  t.after(() => raw.destroy());
  const client = await mysql.createConnection({
    stream: raw, user: 'client', password: TEST_PASSWORD, ssl: { ca },
  });
  client.on('error', () => {});
  t.after(() => client.destroy());
  await client.ping();
  const [secureSocket] = listener.allocated.values();
  const closed = new Promise((resolve) => { secureSocket.once('close', resolve); });
  // Send an invalid TLS record on the underlying transport, after login.
  raw.write(Buffer.from([0x17, 0x03, 0x03, 0, 1, 0]));
  await closed;
  assert.equal(listener.allocated.size, 0);
  assert.deepEqual(listener.released, [0]);
});
