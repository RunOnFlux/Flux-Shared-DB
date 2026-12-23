/* eslint-disable no-param-reassign */
/* eslint-disable no-nested-ternary */
/* eslint-disable no-else-return */
/* eslint-disable no-case-declarations */
/* eslint-disable no-restricted-syntax */
/* eslint-disable no-await-in-loop */
/* eslint-disable no-unused-vars */
const timer = require('timers/promises');
const fs = require('fs');
const net = require('net');
const http = require('http');
const { io } = require('socket.io-client');
const missingQueryBuffer = require('memory-cache');
const BackLog = require('./Backlog');
const dbClient = require('./DBClient');
const log = require('../lib/log');
const fluxAPI = require('../lib/fluxAPI');
const config = require('./config');
const mySQLServer = require('../lib/mysqlServer');
const mySQLConsts = require('../lib/mysqlConstants');
const sqlAnalyzer = require('../lib/sqlAnalyzer');
const ConnectionPool = require('../lib/ConnectionPool');
const Security = require('./Security');
const operatorAuth = require('../lib/operatorAuth');
const IdService = require('./IdService');
const SqlImporter = require('../lib/mysqlimport');

const IMPORT_IN_PROGRESS = 'IMPORT_IN_PROGRESS';
const IMPORT_RETRY_IN_PROGRESS = 'IMPORT_RETRY_IN_PROGRESS';
const IMPORT_RETRY_AWAITING_PRIMARY = 'IMPORT_RETRY_AWAITING_PRIMARY';
const REPLICATED_IMPORT_IN_PROGRESS = 'REPLICATED_IMPORT_IN_PROGRESS';
const SNAPSHOT_RETRY_DELAY = 2 * 60 * 1000;
const MAX_SNAPSHOT_RETRY_DELAY = 30 * 60 * 1000;
// Status checks to the master while catching up after a snapshot import: 5 tries,
// 2 s, 4 s, 6 s and 8 s apart (20 s in all).
const SNAPSHOT_STATUS_ATTEMPTS = 5;
const SNAPSHOT_STATUS_RETRY_DELAY = 2000;
const BEACON_SNAPSHOT_NAME = /^B_\d+$/;

function nextSnapshotRetry(attempt) {
  return Date.now() + Math.min(SNAPSHOT_RETRY_DELAY * 2 ** (attempt - 1), MAX_SNAPSHOT_RETRY_DELAY);
}

// Only RFC1918 IPv4 ranges qualify for automatic local-network access.
// Validate the full address before checking octets; textual prefixes also
// match malformed addresses and public ranges such as 172.32.0.0/11.
function isPrivateIPv4(ip) {
  if (!net.isIPv4(ip)) return false;
  const [first, second] = ip.split('.').map(Number);
  return first === 10 || (first === 172 && second >= 16 && second <= 31)
    || (first === 192 && second === 168);
}

class Operator {
  static localDB = null;

  static OpNodes = [];

  static ClusterStatus = [];

  static masterCandidates = [];

  static AppNodes = [];

  static clientNodes = [];

  static appLocations = [];

  static nodeInstances = 0;

  static masterNode = null;

  static IamMaster = false;

  static apiKey = null;

  static myIP = null;

  static masterWSConn;

  static status = 'INIT';

  static importFailure = null;

  static snapshotRecoveryRequired = false;

  static dbConnStatus = 'NOT_CONNECTED';

  static serverSocket;

  static keys = {};

  static authorized = {};

  static lastBufferSeqNo = 0;

  static firstBufferSeqNo = 0;

  static prevWriteQuery = '';

  static connectionDrops = 0;

  static ghosted = false;

  static downloadingBackup = false;

  static masterQueue = [];

  static ticket = 0;

  static sessionQueries = {};

  static pendingLocalWrites = new Map();

  static syncing = false;

  static buffer = {};

  static dbConnectionFails = 0;

  static containerDataPath = '';

  static initStatusSince = null;

  /**
  * [initLocalDB]
  */
  static async initLocalDB() {
    await BackLog.createBacklog();
    if (config.dbInitDB) {
      try {
        await this.localDB.createDB(config.dbInitDB);
        BackLog.UserDBClient = this.localDB;
        BackLog.UserDBClient.setDB(config.dbInitDB);
        BackLog.UserDBClient.query("SET GLOBAL sql_mode='ONLY_FULL_GROUP_BY,STRICT_TRANS_TABLES,IGNORE_SPACE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION,ALLOW_INVALID_DATES'");
        log.info(`${config.dbInitDB} database created on local DB.`);
        await ConnectionPool.init({ numberOfConnections: 10, maxConnections: 100, db: config.dbInitDB });
      } catch (err) {
        log.info(err);
      }
    }
  }

  /**
  * [initLocalDB]
  */
  static getTicket() {
    this.ticket += 1;
    return this.ticket;
  }

  static closeMasterConnection() {
    if (this.masterWSConn) {
      try {
        for (const pending of this.pendingLocalWrites.values()) pending.disconnected();
        this.masterWSConn.removeAllListeners();
        this.masterWSConn.disconnect();
        this.masterWSConn = null;
      } catch (err) {
        log.error(err);
      }
    }
  }

  /**
  * [initMasterConnection]
  */
  static initMasterConnection() {
    this.closeMasterConnection();
    log.info(`master node: ${this.masterNode}`);
    if (this.masterNode && !this.IamMaster) {
      log.info(`establishing persistent connection to master node...${this.masterNode}`);
      try {
        const conn = io.connect(operatorAuth.peerURL(this.masterNode, config.containerApiPort), {
          ...operatorAuth.clientOptions(() => conn.io.engine.id, config, 'replica'),
          transports: ['websocket'],
          reconnection: false,
          timeout: 2000,
        });
        this.masterWSConn = conn;
        conn.on('connect', async (socket) => {
          if (this.masterWSConn !== conn) return;
          const { engine } = conn.io;
          log.info('connected to master, Sharing keys...');
          try {
            /*
            const keys = await fluxAPI.shareKeys(Security.publicKey, this.masterWSConn);
            // log.info(Security.privateDecrypt(keys.commAESKey));
            Security.setCommKeys(Security.privateDecrypt(keys.commAESKey), Security.privateDecrypt(keys.commAESIV));
            // log.info(`commAESKey is: ${Security.privateDecrypt(keys.commAESKey)}`);
            // log.info(`commAESIV is: ${Security.privateDecrypt(keys.commAESIV)}`);
            if (this.dbConnStatus === 'WRONG_KEY' && keys.key) {
              const myKeys = Security.privateDecrypt(keys.key).split(':');
              log.info(`myKeys is: ${myKeys[0]}:${myKeys[1]}`);
              // Security.setKey(myKeys[0]);
              Security.setIV(myKeys[1]);
              await this.initDB();
            } else {
              await fluxAPI.updateKey(Security.encryptComm(`N${this.myIP}`), Security.encryptComm(`${Security.getKey()}:${Security.getIV()}`), this.masterWSConn);
            }
            */
          } catch (err) {
            log.error(err);
          }

          this.syncLocalDB();
          engine.once('upgrade', () => {
            log.info(`transport protocol: ${engine.transport.name}`); // in most cases, prints "websocket"
          });
        });
        this.masterWSConn.on('connect_error', async (reason) => {
          log.info(`connection error: ${reason}`);
          this.closeMasterConnection();
          if (this.snapshotRetry) return; // The health check reconnects without starting an election.
          // abort findmaster if compression or import is happening
          if (this.status !== 'COMPRESSING' && !BackLog.exitOnError) {
            await this.findMaster();
            this.initMasterConnection();
          }
        });
        this.masterWSConn.on('disconnect', async () => {
          log.info('disconnected from master...', 'red');
          if (this.restoringSnapshot) {
            const snapshot = this.restoringSnapshot;
            this.restoringSnapshot = null;
            try { await this.failImport(snapshot, new Error('Master disconnected during restore')); } catch (error) { log.error(error); }
          }
          this.connectionDrops += 1;
          this.closeMasterConnection();
          if (this.snapshotRetry) return;
          // abort findmaster if compression or import is happening
          if (this.status !== 'COMPRESSING' && !BackLog.exitOnError) {
            await this.findMaster();
            this.initMasterConnection();
          }
        });
        this.masterWSConn.on('restoreState', async (state, acknowledge) => {
          if (this.snapshotRetry) {
            this.snapshotRetry.invalidated = true;
            acknowledge({ status: 'ERROR', error: 'Replica is still recovering a snapshot' });
            return;
          }
          try {
            await this.handleRestoreState(state);
            acknowledge({ status: 'OK' });
          } catch (error) {
            this.status = 'IMPORT_FAILED';
            acknowledge({ status: 'ERROR', error: error.message });
          }
        });
        this.masterWSConn.on('query', async (query, sequenceNumber, timestamp, connId) => {
          if (this.snapshotRetry) {
            if (Number.isSafeInteger(sequenceNumber)) {
              this.snapshotRetry.latest = Math.max(this.snapshotRetry.latest, sequenceNumber);
            }
            return; // Catch-up reads these records from the master's durable backlog.
          }
          if (this.restoringSnapshot) {
            await this.queueRestoreQuery(query, sequenceNumber, timestamp);
            return;
          }
          log.info(`query from master:${sequenceNumber},${timestamp},${connId}`);
          if (this.status === 'OK') {
            // if it's the next sequnce number in line push it to the backlog, else put it in buffer
            if (sequenceNumber === BackLog.sequenceNumber + 1) {
              await this.applyReplicatedQuery(query, sequenceNumber, timestamp, connId);
              // push queries from buffer until there is a gap or the buffer is empty
              while (this.buffer[BackLog.sequenceNumber + 1] !== undefined) {
                const nextQuery = this.buffer[BackLog.sequenceNumber + 1];
                if (nextQuery !== undefined && nextQuery !== null) {
                  // log.info(JSON.stringify(nextQuery), 'magenta');
                  log.info(`moving seqNo ${nextQuery.sequenceNumber} from buffer to backlog`, 'magenta');
                  await this.applyReplicatedQuery(nextQuery.query, nextQuery.sequenceNumber, nextQuery.timestamp, nextQuery.connId);
                  delete this.buffer[nextQuery.sequenceNumber];
                }
              }
              if (this.lastBufferSeqNo > BackLog.sequenceNumber + 1) {
                let i = 1;
                while (this.buffer[BackLog.sequenceNumber + 1] === undefined && i < 5) {
                  if (missingQueryBuffer.get(BackLog.sequenceNumber + i) !== true) {
                    log.info(`missing seqNo ${BackLog.sequenceNumber + i}, asking master to resend`, 'magenta');
                    missingQueryBuffer.put(BackLog.sequenceNumber + i, true, 10000);
                    await fluxAPI.askQuery(BackLog.sequenceNumber + i, this.masterWSConn);
                    i += 1;
                  }
                }
              }
            } else if (sequenceNumber > BackLog.sequenceNumber + 1) {
              if (this.buffer[sequenceNumber] === undefined) {
                this.buffer[sequenceNumber] = {
                  query, sequenceNumber, timestamp, connId,
                };
                log.info(`pushing seqNo ${sequenceNumber} to the buffer`, 'magenta');
                this.lastBufferSeqNo = sequenceNumber;
                if (this.buffer[BackLog.sequenceNumber + 1] === undefined && missingQueryBuffer.get(BackLog.sequenceNumber + 1) !== true) {
                  let i = 1;
                  while (this.buffer[BackLog.sequenceNumber + 1] === undefined && i < 5) {
                    if (missingQueryBuffer.get(BackLog.sequenceNumber + i) !== true) {
                      log.info(`missing seqNo ${BackLog.sequenceNumber + i}, asking master to resend`, 'magenta');
                      missingQueryBuffer.put(BackLog.sequenceNumber + i, true, 10000);
                      await fluxAPI.askQuery(BackLog.sequenceNumber + i, this.masterWSConn);
                      i += 1;
                    }
                  }
                }
              }
            }
          } else if (this.status === 'SYNC' || this.status === 'COMPRESSING') {
            // push to buffer
            await BackLog.pushQuery(query, sequenceNumber, timestamp, true, connId);
            this.pendingLocalWrites.get(connId)?.cancel(new Error(`Local write buffered while operator status=${this.status}`));
          } else {
            log.info(`omitted query status: ${this.status}`);
            this.pendingLocalWrites.get(connId)?.cancel(new Error(`Local write omitted while operator status=${this.status}`));
          }
        });
        this.masterWSConn.on('updateKey', async (key, value) => {
          const decKey = Security.decryptComm(key);
          log.info(`updateKey master:${decKey},${value}`);
          await BackLog.pushKey(decKey, value);
          Operator.keys[decKey] = value;
        });
        this.masterWSConn.on('userSession', (op, key, value) => {
          if (op === 'add') { IdService.addNewSession(key, value); } else { IdService.removeSession(key); }
        });
        this.masterWSConn.on('rollBack', async (seqNo) => {
          if (this.snapshotRetry) {
            this.snapshotRetry.invalidated = true;
            return;
          }
          log.info(`rollback request from master, rewinding to ${seqNo}`);
          const previousStatus = this.status;
          this.status = 'ROLLBACK';
          if (await BackLog.rebuildDatabase(seqNo) === false) {
            const beacon = await BackLog.readBeaconFile();
            await this.failImport(beacon?.backupFilename || 'rollback', new Error('Rollback requires a base snapshot')).catch((error) => log.error(error));
          } else if (previousStatus === 'SYNC') {
            this.syncLocalDB();
          } else {
            this.status = previousStatus;
          }
        });
        this.masterWSConn.on('compressionStart', async (seqNo) => {
          log.info(`compressionStart request, seqNo: ${seqNo}`);
          await BackLog.pushKey('lastCompression', seqNo, false);
        });
      } catch (e) {
        log.error(e);
        this.closeMasterConnection();
      }
    }
  }

  /**
  * [initInBoundConnections]
  * @param {string} serverType [description]
  */
  static initInBoundConnections(serverType) {
    try {
      if (serverType === 'mysql') {
        const tlsContext = mySQLServer.createTLSContext(config);
        // init mysql port
        net.createServer((so) => {
          mySQLServer.createServer({
            socket: so,
            tlsContext,
            tlsRequired: config.dbTLSRequired,
            getPassword: () => Security.getKey(),
            onAuthorize: this.handleAuthorize,
            onCommand: this.handleCommand,
            onStmtResult: this.handleStmtResult,
            operator: this,
            localDB: this.localDB,
            serverVersion: this.localDB?.serverVersion,
            serverSocket: this.serverSocket,
            masterWSConn: this.masterWSConn,
            BACKLOG_DB: config.dbBacklog,
            IamMaster: this.IamMaster,
            masterNode: this.masterNode,
            appIPList: this.appIPList,
            status: this.status,
            isNotBacklogQuery: this.isNotBacklogQuery,
            sendWriteQuery: this.sendWriteQuery,
          });
        }).on('error', (err) => {
          log.error(`[mysqlServer listener port=${config.externalDBPort}] ${err.stack || err}`);
        }).listen(config.externalDBPort);

        log.info(`Started mysql server on port ${config.externalDBPort}`);
      }
    } catch (err) {
      log.error(err);
    }
  }

  /**
  * [handleAuthorize]
  * @param {object} param [description]
  */
  static handleAuthorize(param) {
    try {
      if (this.operator.status !== 'OK' || this.operator.ghosted) {
        // log.info(`status: ${this.status},${this.operator.status}, rejecting connection`);
        return false;
      }
      // wait untill there are incomming connections
      if (this.operator.IamMaster && !operatorAuth.hasReplicationPeer(this.operator.serverSocket, config)) {
        log.warn('no incomming connections: refusing DB client auth', 'yellow');
        return false;
      }
      const remoteIp = param.remoteIP;
      if (!net.isIP(remoteIp)) return false;
      if (param.username !== config.dbUser) {
        log.warn(`wrong db username from ${remoteIp}:${param.username}`, 'yellow');
        return false;
      }
      const whiteList = config.whiteListedIps.split(',');
      // temporary whitelist ip for flux team debugging, should be removed after final release
      if ((whiteList.length && whiteList.includes(remoteIp))) {
        log.info(`remote ip ${remoteIp} connected`);
        return true;
      }
      // apps only can connect to the master node
      if (!this.operator.IamMaster && (config.authMasterOnly)) {
        log.info(`DB connection rejected from ${remoteIp}, authMasterOnly: ${config.authMasterOnly}`);
        return false;
      }
      if (isPrivateIPv4(remoteIp)) {
        return true;
      }
      if (this.appIPList.includes(remoteIp)) return true;
      log.info(`DB connection rejected from ${remoteIp}`);
    } catch (err) {
      log.error(err);
    }
    return false;
  }

  /**
  * [sendWriteQuery]
  * @param {string} query [description]
  */
  static async sendWriteQuery(query, connId = false, fullQuery = null, masterSocket = null, waitForLocalApply = false) {
    if (this.masterNode !== null) {
      if (!this.IamMaster) {
        log.info(`forwarding query to master node: ${this.masterNode}`);
        const { masterWSConn } = this;
        if (masterWSConn) {
          if (waitForLocalApply && Number.isInteger(connId) && connId >= 0) {
            return this.forwardClientWrite(query, connId, masterWSConn);
          }
          return new Promise((resolve) => {
            masterWSConn.emit('writeQuery', query, connId, (response) => {
              resolve(response.result);
            });
          });
        }
      }
      const result = await BackLog.pushQuery(query, 0, Date.now(), false, connId, fullQuery || query);
      // log.info(`sending query to slaves: ${JSON.stringify(result)}`);
      if (result) {
        // log.info(`emitting ${result[1]}`);
        if (this.serverSocket) {
          this.serverSocket.emit('query', query, result[1], result[2], false);
        } else {
          masterSocket.emit('query', query, result[1], result[2], false);
        }
      }
      return result;
    }
    return null;
  }

  static async forwardClientWrite(query, connId, masterSocket) {
    if (masterSocket.connected === false) throw new Error('Master is not connected');
    if (this.pendingLocalWrites.has(connId)) throw new Error(`Local write already pending for connection ${connId}`);
    let finishApply;
    let finishAck;
    const localApplied = new Promise((resolve) => { finishApply = resolve; });
    const acknowledged = new Promise((resolve) => { finishAck = resolve; });
    const pending = {
      query,
      applying: false,
      error: null,
      complete(error = null) { finishApply({ error: this.error || error }); },
      cancel(error) {
        this.error = error;
        // A running query must drain while the emulator still suppresses raw bytes.
        if (!this.applying) this.complete(error);
      },
    };
    this.pendingLocalWrites.set(connId, pending);
    const disconnected = () => {
      const error = new Error('Master disconnected before the local write completed');
      pending.cancel(error);
      finishAck({ error });
      // A buffered echo can be replayed later, after this client has moved on.
      for (const entry of Object.values(this.buffer)) {
        if (entry.connId === connId && entry.query === query) entry.connId = false;
      }
    };
    pending.disconnected = disconnected;
    masterSocket.once('disconnect', disconnected);
    try {
      masterSocket.emit('writeQuery', query, connId, (response) => {
        if (!response || response.status === 'error') {
          const error = new Error(response?.message || String(response?.result || 'Master rejected write'));
          pending.cancel(error);
          finishAck({ error });
        } else {
          log.debug(`[replication conn=${connId}] master acknowledged write; waiting for local apply`);
          finishAck(response);
        }
      });
      const [response, applied] = await Promise.all([acknowledged, localApplied]);
      if (response.error || applied.error) throw response.error || applied.error;
      return response.result;
    } finally {
      masterSocket.off('disconnect', disconnected);
      this.pendingLocalWrites.delete(connId);
    }
  }

  static async applyReplicatedQuery(query, sequenceNumber, timestamp, connId) {
    const candidate = this.pendingLocalWrites.get(connId);
    const pending = candidate?.query === query ? candidate : null;
    if (pending) pending.applying = true;
    try {
      const result = await BackLog.pushQuery(query, sequenceNumber, timestamp, false, connId);
      const localResult = result?.[0];
      if (Array.isArray(localResult) && localResult[2]) throw localResult[2];
      if (pending && !localResult) throw new Error('Replicated client write returned no local database result');
      if (pending) {
        log.debug(`[replication conn=${connId} seq=${sequenceNumber}] local write completed`);
        pending.complete();
      }
    } catch (error) {
      log.error(`[replication conn=${connId} seq=${sequenceNumber}] local apply failed: ${error.stack || error}`);
      if (pending) pending.complete(error);
    }
  }

  /**
  * [rollBack]
  * @param {int} seq [description]
  */
  static async rollBack(seqNo) {
    try {
      if (this.status !== 'ROLLBACK') {
        if (this.IamMaster) {
          if (BackLog.snapshotCheckpoint) {
            log.error('Rollback requires a base snapshot because earlier SQL is not in the backlog');
            return false;
          }
          this.status = 'ROLLBACK';
          log.info(`rolling back to ${seqNo}`);
          this.serverSocket.emit('rollBack', seqNo);
          await BackLog.rebuildDatabase(seqNo);
          this.status = 'OK';
        } else {
          const { masterWSConn } = this;
          if (masterWSConn) {
            return new Promise((resolve) => {
              masterWSConn.emit('rollBack', seqNo, (response) => {
                resolve(response.result);
              });
            });
          }
        }
      }
      return null;
    } catch (e) {
      log.error(JSON.stringify(e));
      return null;
    }
  }

  static async pushToBacklog(query, seq = 0, timestamp = false) {
    // eslint-disable-next-line no-return-await
    return await BackLog.pushQuery(query, seq, timestamp);
  }

  static async doCompressCheck() {
    let prevSeqNo = await BackLog.getKey('lastCompression', false);
    if (!prevSeqNo) {
      const beaconContent = await BackLog.readBeaconFile();
      if (beaconContent && beaconContent.seqNo) {
        prevSeqNo = beaconContent.seqNo;
      }
    }
    log.compress(`lastCompression ${prevSeqNo}`, 'cyan');
    const updates = await BackLog.getNumberOfUpdates();
    log.compress(`number of updates ${updates}`, 'cyan');
    const beaconContent = await BackLog.readBeaconFile();
    log.compress(`beacon: ${JSON.stringify(beaconContent)}, firstSeqNo: ${BackLog.firstSequenceNumber}`, 'cyan');
    if (prevSeqNo) {
      if (BackLog.sequenceNumber > Number(prevSeqNo) + 50000 && updates >= 50000) {
        log.compress(`triggering compression: seqNo=${BackLog.sequenceNumber}, prevSeqNo=${prevSeqNo}, updates=${updates}`, 'yellow');
        this.comperssBacklog();
      } else if (!beaconContent) {
        log.compress('triggering compression: no beacon file found', 'yellow');
        this.comperssBacklog();
      }
    } else if (updates >= 50000) {
      log.compress(`triggering compression: no lastCompression key, updates=${updates}`, 'yellow');
      this.comperssBacklog();
    }
  }

  /**
  * [downloadBackup]
  *
  */
  static async downloadBackup(filename, filesize) {
    return new Promise((resolve, reject) => {
      const fileUrl = `http://${this.masterNode}:${config.debugUIPort}/${filename}/${filesize}`;
      const filePath = `./dumps/${filename}.sql`;
      log.info(`downloading backup from ${fileUrl}`);
      const file = fs.createWriteStream(filePath);
      const request = http.get(fileUrl, (response) => {
        if (response.statusCode !== 200) {
          log.error(`Failed to download file. Status code: ${response.statusCode}`);
          fs.unlink(filePath, (err) => {
            if (err) {
              log.error(`Error deleting partially created file: ${err}`);
            }
          });
          reject(new Error(`Failed to download file. Status code: ${response.statusCode}`));
          return;
        }

        response.pipe(file);

        file.on('finish', () => {
          log.info('download finished.');
          file.close();
          resolve(); // Resolve the promise after successful download
        });
      });

      request.on('error', (error) => {
        log.error(`Error downloading file: ${error.message}`);
        fs.unlink(filePath, (err) => {
          if (err) {
            log.error(`Error deleting partially created file: ${err}`);
          }
        });
        reject(error); // Reject the promise with the error
      });
    });
  }

  /**
  * [comperssBacklog]
  *
  */
  static async comperssBacklog() {
    const timestamp = new Date().getTime();
    const backupFilename = `B_${timestamp}`;
    try {
      this.status = 'COMPRESSING';
      log.compress(`compression started: file=${backupFilename}`, 'yellow');
      // check for recent bad backup file
      const beaconContent = await BackLog.readBeaconFile();
      if (beaconContent && 'newFileName' in beaconContent) {
        log.compress(`previous beacon: newFileName=${beaconContent.newFileName}, backupFilename=${beaconContent.backupFilename}`, 'cyan');
        // check if recent backup has failed
        if (beaconContent.newFileName !== beaconContent.backupFilename) {
          log.compress(`incomplete backup detected, removing ${beaconContent.newFileName}`, 'red');
          BackLog.deleteBackupFile(beaconContent.newFileName, false);
        }
      }
      // set new backup file name
      if (beaconContent) {
        beaconContent.newFileName = backupFilename;
        await BackLog.adjustBeaconFile(beaconContent);
      }
      const seqNo = BackLog.sequenceNumber;
      log.compress(`creating snapshot at seqNo=${seqNo}`, 'cyan');
      await BackLog.pushKey('lastCompression', seqNo, false);
      // log.info('key set', 'cyan');
      this.emitCompressionStart(seqNo);
      // log.info('key emmited', 'cyan');
      // create snapshot
      await BackLog.dumpBackup(backupFilename);
      const fileStats = fs.statSync(`./dumps/${backupFilename}.sql`);
      // eslint-disable-next-line no-param-reassign
      const BackupFilesize = fileStats.size;
      log.compress(`snapshot created: file=${backupFilename}.sql, size=${BackupFilesize} bytes`, 'cyan');
      if (BackupFilesize > 1024) {
        // update beacon file
        await BackLog.adjustBeaconFile({
          seqNo, backupFilename, BackupFilesize, newFileName: backupFilename,
        });
        // clear old backlogs
        // await BackLog.clearLogs(seqNo);
        log.compress('compression finished, moving buffer records to backlog', 'green');
        await BackLog.moveBufferToBacklog();
        // delete old snapshots, keep last 2
        const files = await BackLog.listSqlFiles();
        for (let i = 0; i < files.length - 2; i += 1) BackLog.deleteBackupFile(files[i].fileName, true);
      } else {
        // remove the bad file
        log.compress(`snapshot too small (${BackupFilesize} bytes), removing bad file`, 'red');
        BackLog.deleteBackupFile(backupFilename, false);
      }
      // find a new master if old connection is lost
      const { masterWSConn } = this;
      if (masterWSConn === null) {
        await this.findMaster();
        this.initMasterConnection();
      } else {
        log.compress('compression completed successfully', 'green');
        this.status = 'OK';
      }
    } catch (e) {
      // remove the bad file
      BackLog.deleteBackupFile(backupFilename, true);
      log.compress(`compression FAILED: ${e.message || JSON.stringify(e)}`, 'red');
      log.error(`error happened while compressing backlog, moving buffer records to backlog ${JSON.stringify(e)}`, 'red');
      await BackLog.moveBufferToBacklog();
      this.status = 'OK';
      log.error(JSON.stringify(e));
    }
  }

  /**
  * [emitUserSession]
  * @param {string} key [description]
  * @param {string} value [description]
  */
  static async emitUserSession(op, key, value) {
    if (this.IamMaster && this.serverSocket) {
      this.serverSocket.emit('userSession', op, key, value);
    } else {
      const { masterWSConn } = this;
      return new Promise((resolve) => {
        if (masterWSConn) {
          masterWSConn.emit('userSession', op, key, value, (response) => {
            resolve(response.result);
          });
        }
      });
    }
    return null;
  }

  /**
  * [emitCompressionStart]
  * @param {string} key [description]
  * @param {string} value [description]
  */
  static async emitCompressionStart(seqNo) {
    const { masterWSConn } = this;
    return new Promise((resolve) => {
      if (masterWSConn) {
        masterWSConn.emit('compressionStart', seqNo, (response) => {
          resolve(response.result);
        });
      }
    });
  }

  /**
  * [setServerSocket]
  * @param {socket} socket [description]
  */
  static async setServerSocket(socket) {
    this.serverSocket = socket;
  }

  /**
  * [isNotBacklogQuery]
  * @param {string} query [description]
  * @param {string} BACKLOG_DB [description]
  */
  static isNotBacklogQuery(query, BACKLOG_DB) {
    return !query.includes(BACKLOG_DB);
  }

  /**
  * [handleCommand]
  * @param {int} command [description]
  * @param {string} extra [description]
  */
  static async handleCommand({ command, extra, id }) {
    try {
      // command is a numeric ID, extra is a Buffer
      switch (command) {
        case mySQLConsts.COM_QUERY:
          if (this.operator.status !== 'OK') {
            this.sendError({ message: `Database is not ready: ${this.operator.status}`, errno: 1047, sqlState: 'HY000' });
            break;
          }
          const query = extra.toString();
          const analyzedQueries = sqlAnalyzer(query, 'mysql');
          if (analyzedQueries.length > 1) {
            await Operator.handleQueryBatch.call(this, analyzedQueries, query, id);
            break;
          }
          for (const [sql, type] of analyzedQueries) {
            if (type === 'w' && this.isNotBacklogQuery(sql, this.BACKLOG_DB)) {
              if (this.operator.sessionQueries[id] !== undefined) {
                await this.sendWriteQuery(this.operator.sessionQueries[id], -1);
                this.operator.sessionQueries[id] = undefined;
              }
              await this.sendWriteQuery(sql, id, query);
            } else {
              if (type === 's') this.operator.sessionQueries[id] = sql;
              await ConnectionPool.getConnectionById(id).query(sql, true);
            }
          }

          break;
        case mySQLConsts.COM_PING:
          this.sendOK({ message: 'OK' });
          break;
        case null:
        case undefined:
        case mySQLConsts.COM_QUIT:
          this.end();
          break;
        case mySQLConsts.COM_INIT_DB:
          await ConnectionPool.getConnectionById(id).query(`use ${extra}`);
          break;
        default:
          this.sendError({ message: `Unknown Command: ${command}`, errno: 1047, sqlState: '08S01' });
          break;
      }
    } catch (err) {
      this.logFailure('command failed', err);
    }
  }

  /**
  * Execute split COM_QUERY statements as one protocol response chain.
  */
  static async handleQueryBatch(statements, fullQuery, id) {
    let conn;
    let statementIndex = 0;
    let serverStatus = mySQLConsts.SERVER_STATUS_AUTOCOMMIT;
    log.debug(`${this.logContext()} multi-statement query started statements=${statements.length}`);
    try {
      conn = ConnectionPool.getConnectionById(id);
      if (!conn) throw new Error(`No database connection in pool for ${id}`);
      conn.disableSocketWrite();
      for (const [sql, type] of statements) {
        statementIndex += 1;
        this.batchStatement = `${statementIndex}/${statements.length}`;
        let rows;
        let fields;
        if (type === 'w' && this.isNotBacklogQuery(sql, this.BACKLOG_DB)) {
          if (this.operator.sessionQueries[id] !== undefined) {
            await this.operator.sendWriteQuery(this.operator.sessionQueries[id], -1);
            this.operator.sessionQueries[id] = undefined;
          }
          const result = await this.operator.sendWriteQuery(sql, id, fullQuery, null, true);
          // Master returns [result, sequence, timestamp]; replicas return result directly.
          if (Array.isArray(result) && result[0] === null && result[2] && typeof result[2] === 'object') throw result[2];
          rows = Array.isArray(result) ? result[0] : result;
          if (Array.isArray(rows) && rows[2]) throw rows[2];
          if (!rows) throw new Error('Batch write returned no database result');
        } else {
          if (type === 's') this.operator.sessionQueries[id] = sql;
          let error;
          // Positional rows preserve duplicate column names in SELECT results.
          [rows, fields, error] = await conn.query({ sql, rowsAsArray: true }, true);
          if (error) throw error;
        }
        if (rows && rows.serverStatus != null) serverStatus = rows.serverStatus;
        // eslint-disable-next-line no-bitwise
        const responseStatus = (serverStatus & ~mySQLConsts.SERVER_MORE_RESULTS_EXISTS)
          | (statementIndex < statements.length ? mySQLConsts.SERVER_MORE_RESULTS_EXISTS : 0);
        if (fields && fields.length) {
          this.sendDefinitions(fields, { serverStatus: responseStatus });
          this.sendRows(rows, { serverStatus: responseStatus });
        } else {
          this.sendOK({
            message: rows.info || '',
            affectedRows: rows.affectedRows || 0,
            insertId: rows.insertId || 0,
            warningCount: rows.warningStatus || 0,
            serverStatus: responseStatus,
          });
        }
      }
      log.debug(`${this.logContext()} multi-statement query completed statements=${statementIndex}`);
    } catch (err) {
      this.logFailure(`multi-statement query failed at statement=${statementIndex}/${statements.length}`, err);
      this.sendError({
        message: err.message || 'Batch query failed', errno: err.errno || 1105, sqlState: err.sqlState || 'HY000', error: err,
      });
    } finally {
      this.batchStatement = null;
      if (conn) conn.setSocket(ConnectionPool.getSocketById(id), id);
    }
  }

  /**
  * [handleStmtResult]
  * Called by the mysqlServer emulator for COM_STMT_EXECUTE queries.
  * Runs the interpolated SQL and returns structured { rows, fields } so the
  * emulator can encode the response as binary-protocol rows instead of
  * forwarding the raw text-protocol bytes (which would desync mysql2).
  * @param {string} sql  Fully-interpolated SQL string
  * @param {int}    id   Connection ID
  */
  static async handleStmtResult(sql, id) {
    // log.query(`handleStmtResult [conn=${id}] sql: ${sql}`);
    try {
      // Reject prepared queries during SYNC/ROLLBACK so they cannot appear successful.
      const opStatus = this.operator.status;
      if (opStatus !== 'OK') {
        throw new Error(`Prepared query rejected: operator status=${opStatus}`);
      }

      const conn = ConnectionPool.getConnectionById(id);
      if (!conn) {
        throw new Error(`No database connection in pool for ${id}`);
      }

      // Classify the query the same way handleCommand does for COM_QUERY.
      // Write queries (INSERT/UPDATE/DELETE/…) must go through sendWriteQuery so
      // they are pushed to the backlog and replicated to slave nodes — otherwise
      // prepared-statement writes would only run on the local DB and slaves would
      // never see the change.
      const analyzedQueries = sqlAnalyzer(sql, 'mysql');
      const hasWrite = analyzedQueries.some(
        ([q, type]) => type === 'w' && this.isNotBacklogQuery(q, this.BACKLOG_DB),
      );
      // log.query(`handleStmtResult [conn=${id}] classified as: ${hasWrite ? 'WRITE' : 'READ'}`);

      if (hasWrite) {
        // CRITICAL: disable raw byte forwarding before sendWriteQuery.
        // BackLog.pushQuery calls conn.query() which causes MariaDB's raw
        // text-protocol OK packet to flow through rawCallback → client socket
        // while enableSocketWrite=true. mysql2 would then receive that raw packet
        // AND the emulator's binary OK — causing "packets out of order".
        conn.disableSocketWrite();
        try {
          // Use this.operator.sendWriteQuery (live Operator reference) — NOT
          // this.sendWriteQuery — so that the live masterNode / IamMaster /
          // serverSocket / masterWSConn values are used rather than the
          // stale snapshot that was captured when createServer() was called.
          // Without this, a client that connected before findMaster() completed
          // (e.g. during Docker restart) would have masterNode=null in the
          // emulator snapshot and sendWriteQuery would silently return null,
          // dropping every prepared-statement write without touching the backlog.
          // log.query(`handleStmtResult [conn=${id}] calling sendWriteQuery (masterNode=${this.operator.masterNode}, IamMaster=${this.operator.IamMaster})`);
          const backlogResult = await this.operator.sendWriteQuery(sql, id, sql, null, true);
          if (backlogResult === null || backlogResult === undefined) {
            throw new Error('Prepared write returned no result from master');
          }
          // Master returns [ResultSetHeader, seq, ts]; slave returns ResultSetHeader
          // directly (the master's result[0] forwarded back via callback).
          if (Array.isArray(backlogResult) && backlogResult[0] === null && backlogResult[2] && typeof backlogResult[2] === 'object') {
            throw backlogResult[2]; // DBClient error tuple forwarded by the master
          }
          const okPacket = Array.isArray(backlogResult) ? backlogResult[0] : backlogResult;
          if (Array.isArray(okPacket) && okPacket[2]) throw okPacket[2];
          if (!okPacket) throw new Error('Prepared write returned no database result');
          const affectedRows = (okPacket && okPacket.affectedRows) || 0;
          const insertId = (okPacket && okPacket.insertId) || 0;
          // log.query(`handleStmtResult [conn=${id}] write done — affectedRows=${affectedRows}, insertId=${insertId}`);
          return {
            rows: { affectedRows, insertId },
            fields: [],
          };
        } finally {
          // Re-enable for subsequent COM_QUERY raw-proxy usage.
          conn.setSocket(ConnectionPool.getSocketById(id), id);
        }
      }

      // Read query — disable raw byte streaming so text-protocol bytes from the
      // upstream DB don't leak to the mysql2 client (which expects binary protocol).
      conn.disableSocketWrite();
      try {
        const [rows, fields, err] = await conn.query(sql, true);
        if (err) {
          // log.error(`handleStmtResult [conn=${id}] read error: ${err}`);
          throw err; // propagates to _sendBinaryResultSet catch → ERR packet
        }
        const rowCount = Array.isArray(rows) ? rows.length : 0;
        // log.query(`handleStmtResult [conn=${id}] read done — ${rowCount} row(s)`);
        return { rows, fields };
      } finally {
        // Re-enable for subsequent COM_QUERY raw-proxy usage.
        conn.setSocket(ConnectionPool.getSocketById(id), id);
      }
    } catch (err) {
      this.logFailure('prepared query failed', err);
      // Let the emulator send an ERR packet instead of converting failure to OK.
      throw err;
    }
  }

  static restoreInProgress = false;

  static restoringSnapshot = null;

  static restoreQueue = Promise.resolve();

  static restoreError = null;

  static snapshotCheck = null;

  static snapshotRetry = null;

  static async markImport(snapshot, code, sequenceNumber, recovery = this.importFailure?.snapshot === snapshot
    ? this.importFailure.recovery : undefined) {
    this.importFailure = { snapshot, code };
    if (recovery) this.importFailure.recovery = recovery;
    this.snapshotRecoveryRequired = true;
    const importing = [IMPORT_IN_PROGRESS, IMPORT_RETRY_IN_PROGRESS, REPLICATED_IMPORT_IN_PROGRESS].includes(code);
    if (code === IMPORT_RETRY_AWAITING_PRIMARY) {
      this.importFailure.sequenceNumber = sequenceNumber;
      this.status = 'SYNC';
    } else {
      this.status = importing ? 'IMPORTING' : 'IMPORT_FAILED';
    }
    await BackLog.pushKey('snapshotImportFailure', JSON.stringify(this.importFailure), false, true);
  }

  static async failImport(snapshot, error) {
    this.status = 'IMPORT_FAILED';
    this.syncing = false;
    BackLog.compressionTask = -2;
    const recovery = this.importFailure?.snapshot === snapshot && this.importFailure.recovery;
    if (recovery) recovery.retryAt = nextSnapshotRetry(recovery.attempt);
    await this.markImport(snapshot, error.code || 'IMPORT_FAILED');
    log.error(`Snapshot import failed: ${snapshot} (${this.importFailure.code})`);
  }

  static async clearImportFailure() {
    await BackLog.pushKey('snapshotImportFailure', null, false, true);
    this.importFailure = null;
    this.snapshotRecoveryRequired = false;
  }

  static async notifyRestore(phase, snapshot) {
    const sockets = this.serverSocket?.sockets?.sockets;
    if (!sockets) throw new Error('Replication transport is unavailable');
    const replicas = [...sockets.values()].filter((socket) => socket.connected && socket.data.operatorReplica);
    await Promise.all(replicas.map(async (socket) => {
      const response = await socket.timeout(30000).emitWithAck('restoreState', { phase, snapshot });
      if (response?.status !== 'OK') throw new Error(response?.error || 'Replica did not acknowledge snapshot restore');
    }));
  }

  static async handleRestoreState({ phase, snapshot }) {
    if (typeof snapshot !== 'string' || !snapshot || /[/\\]/.test(snapshot)) throw new Error('Invalid snapshot name');
    if (phase === 'begin') {
      if (this.restoreInProgress) throw new Error('A local restore is already running');
      this.restoringSnapshot = snapshot;
      this.restoreError = null;
      this.restoreQueue = Promise.resolve();
      await this.markImport(snapshot, REPLICATED_IMPORT_IN_PROGRESS);
      return;
    }
    if (this.restoringSnapshot !== snapshot) throw new Error('Snapshot restore state does not match');
    await this.restoreQueue;
    if (phase === 'failed') {
      this.restoringSnapshot = null;
      await this.failImport(snapshot, this.restoreError || new Error('Master snapshot import failed'));
      return;
    }
    if (this.restoreError) throw this.restoreError;
    if (phase === 'reset') {
      await BackLog.resetForSnapshot();
      BackLog.sequenceNumber = 0;
      return;
    }
    if (phase !== 'complete') throw new Error('Unknown snapshot restore phase');
    await this.clearImportFailure();
    await this.dropPreservedDatabase();
    this.restoringSnapshot = null;
    this.status = 'OK';
  }

  // The data set aside before an import is only dropped once an import has
  // replaced it. Failing to drop it costs disk space, not correctness.
  static async dropPreservedDatabase() {
    try { await BackLog.dropPreservedDatabase?.(); } catch (error) { log.error(error); }
  }

  static queueRestoreQuery(query, sequenceNumber, timestamp) {
    this.restoreQueue = this.restoreQueue.then(async () => {
      if (this.restoreError) return;
      try {
        if (sequenceNumber !== BackLog.sequenceNumber + 1) throw new Error('Snapshot replication sequence gap');
        const result = await BackLog.pushQuery(query, sequenceNumber, timestamp);
        if (!result?.[0]) throw new Error('Snapshot replica did not confirm execution');
        if (Array.isArray(result[0]) && result[0][2]) throw result[0][2];
      } catch (error) {
        this.restoreError = error;
        await this.failImport(this.restoringSnapshot, error);
      }
    }).catch((error) => { this.restoreError = error; log.error(error); });
    return this.restoreQueue;
  }

  // All snapshot imports share one strict parser, durable fence and cleanup path.
  static async restoreSnapshot(snapshot, { replicate = false, sequenceNumber, retryInterrupted = false } = {}) {
    if (this.restoreInProgress) throw new Error('A snapshot restore is already running');
    const fromBeacon = sequenceNumber !== undefined;
    if (fromBeacon && (replicate || !Number.isSafeInteger(sequenceNumber) || sequenceNumber <= 0)) throw new Error('Invalid snapshot sequence');
    this.restoreInProgress = true;
    let foreignKeyChecksOff = null;
    try {
      // A restart during the import must honor the retry delay before rebuilding again.
      const importCode = retryInterrupted ? IMPORT_RETRY_IN_PROGRESS : (replicate ? REPLICATED_IMPORT_IN_PROGRESS : IMPORT_IN_PROGRESS);
      const previousAttempt = this.importFailure?.snapshot === snapshot ? this.importFailure.recovery?.attempt : 0;
      const attempt = Number.isSafeInteger(previousAttempt) && previousAttempt > 0 ? Math.min(previousAttempt + 1, 5) : 1;
      const recovery = fromBeacon ? { sequenceNumber, attempt, retryAt: nextSnapshotRetry(attempt) } : null;
      await this.markImport(snapshot, importCode, undefined, recovery);
      if (replicate) {
        this.restoringSnapshot = snapshot;
        await this.notifyRestore('begin', snapshot);
        await this.notifyRestore('reset', snapshot);
        await BackLog.resetForSnapshot();
        BackLog.sequenceNumber = 0;
      } else {
        await BackLog.resetForSnapshot();
      }
      BackLog.executeLogs = false;
      // SQL errors must reject the import, never terminate before recording failure.
      BackLog.exitOnError = false;
      const execute = async (sql) => {
        if (fromBeacon) {
          const [rows, , error] = await BackLog.UserDBClient.query(sql, true) || [];
          if (error) throw error;
          if (rows == null) throw new Error('Snapshot SQL was not confirmed');
          return rows;
        }
        return replicate ? this.sendWriteQuery(sql, false, null, this.serverSocket) : this.pushToBacklog(sql, 0, false);
      };
      const importer = new SqlImporter({ requireResult: true, callback: execute });
      importer.onProgress(({ bytes_processed: processed, total_bytes: total }) => {
        BackLog.compressionTask = total ? Math.floor((processed / total) * 100) : 0;
      });
      importer.setEncoding('utf8');
      // Dumps list tables alphabetically, so a table can reference one created
      // later in the file. Checks are off for the import, through the same
      // channel that runs its statements, and back on once it completes.
      // After a failure only the local session is reset: a replicated restore
      // must not send writes once it has failed.
      await execute('SET FOREIGN_KEY_CHECKS=0');
      if (fromBeacon) foreignKeyChecksOff = execute;
      await importer.import(`./dumps/${snapshot}.sql`);
      foreignKeyChecksOff = null;
      await execute('SET FOREIGN_KEY_CHECKS=1');
      await this.dropPreservedDatabase();
      if (replicate) await this.notifyRestore('complete', snapshot);
      if (fromBeacon) {
        // The dump establishes a baseline. Only subsequent primary records belong in the backlog.
        await BackLog.saveSnapshotCheckpoint(sequenceNumber);
        await this.markImport(snapshot, IMPORT_RETRY_AWAITING_PRIMARY, sequenceNumber);
        this.snapshotRetry = { snapshot, latest: sequenceNumber };
      } else {
        await this.clearImportFailure();
      }
      this.status = replicate ? 'OK' : 'SYNC';
      BackLog.compressionTask = -1;
    } catch (error) {
      if (foreignKeyChecksOff) {
        try { await foreignKeyChecksOff('SET FOREIGN_KEY_CHECKS=1'); } catch (resetError) { log.error(resetError); }
      }
      // Followers are already fenced before any database reset or imported SQL.
      if (replicate && this.restoringSnapshot) {
        try { await this.notifyRestore('failed', snapshot); } catch (notifyError) { log.error(notifyError); }
      }
      try { await this.failImport(snapshot, error); } catch (persistError) {
        log.error(`Could not persist snapshot failure: ${persistError.message}`);
        error.persistenceError = persistError;
      }
      throw error;
    } finally {
      this.restoreInProgress = false;
      this.restoringSnapshot = null;
      BackLog.executeLogs = true;
      BackLog.exitOnError = false;
    }
  }

  static async syncLocalDB() {
    if (this.snapshotRetry) {
      await this.syncRetriedSnapshot();
      return;
    }
    if (this.importFailure) return;
    if (this.syncing) {
      log.info('syncLocalDB already in progress, skipping.', 'yellow');
      return;
    }
    if (this.masterWSConn && this.masterWSConn.connected) {
      this.syncing = true;
      // A restored snapshot resumes synchronization before this invocation exits.
      let selfManagedSync = false;
      try {
        const syncConn = this.masterWSConn;
        this.status = 'SYNC';
        log.info('Status SYNC', 'yellow');
        // check for beacon file presence
        let tries = 1;
        let status = await fluxAPI.getStatus(this.masterNode, config.containerApiPort, 3000);
        while (!status && tries < 5) {
          status = await fluxAPI.getStatus(this.masterNode, config.containerApiPort, 3000);
          tries += 1;
        }
        if (!status) {
          log.warn('Master node not reachable, Sync proccess halted.', 'red');
          this.syncing = false;
          await this.findMaster();
          this.initMasterConnection();
          return;
        }
        if (status.importFailure || status.status === 'IMPORTING' || status.status === 'IMPORT_FAILED') {
          await this.failImport(status.importFailure?.snapshot || 'master-restore', new Error('Master snapshot is not ready'));
          return;
        }
        log.info(JSON.stringify(status));
        log.info(`current seq no: ${BackLog.sequenceNumber}`);
        if (this.snapshotRecoveryRequired || ('firstSequenceNumber' in status && status.firstSequenceNumber > BackLog.sequenceNumber + 1)) {
          log.info(`Master node's first SequenceNumber: ${status.firstSequenceNumber}`);
          let beaconContent = await BackLog.readBeaconFile();
          while (!beaconContent) {
            log.info('Waiting for beacon file to be created...');
            await timer.setTimeout(3000);
            beaconContent = await BackLog.readBeaconFile();
          }
          log.info(`beacon file: ${JSON.stringify(beaconContent)}`);
          if (this.snapshotRecoveryRequired || beaconContent.seqNo > BackLog.sequenceNumber) {
            while (!fs.existsSync(`./dumps/${beaconContent.backupFilename}.sql`)) {
              log.info(`Waiting for ${beaconContent.backupFilename}.sql to be created...`);
              await timer.setTimeout(3000);
            }
            log.info(`file size: ${fs.statSync(`./dumps/${beaconContent.backupFilename}.sql`).size}`);
            while (fs.statSync(`./dumps/${beaconContent.backupFilename}.sql`).size !== beaconContent.BackupFilesize) {
              log.info(`filesize don't match ${fs.statSync(`./dumps/${beaconContent.backupFilename}.sql`).size}, ${beaconContent.BackupFilesize}`);
              await timer.setTimeout(3000);
            }
            selfManagedSync = true;
            try {
              await this.restoreSnapshot(beaconContent.backupFilename, { sequenceNumber: beaconContent.seqNo });
              this.syncing = false;
              await this.syncLocalDB();
            } catch (error) {
              this.syncing = false;
              log.error(error);
            }
            return;
          }
        }
        /*
      try {
        const response = await fluxAPI.getKeys(this.masterWSConn);
        const keys = JSON.parse(Security.decryptComm(Buffer.from(response.keys, 'hex')));
        // eslint-disable-next-line guard-for-in
        for (const key in keys) {
          BackLog.pushKey(key, keys[key]);
          Operator.keys[key] = keys[key];
        }
      } catch (err) {
        log.error(err);
      }
      */
        let masterSN = BackLog.sequenceNumber + 1;

        let copyBuffer = false;
        const startSeqNo = BackLog.sequenceNumber;
        BackLog.executeLogs = false;
        while (BackLog.sequenceNumber < masterSN) {
          if (this.masterWSConn !== syncConn) {
            log.warn('masterWSConn was replaced during sync, aborting.', 'red');
            BackLog.executeLogs = true;
            this.syncing = false;
            return;
          }
          try {
            const index = BackLog.sequenceNumber;
            const response = await fluxAPI.getBackLog(index + 1, syncConn);
            if (response && response.status === 'OK') {
              masterSN = response.sequenceNumber;
              for (const record of response.records) {
                if (this.status !== 'SYNC') {
                  log.warn('Sync proccess halted.', 'red');
                  this.syncing = false;
                  return;
                }
                if (record.seq === BackLog.sequenceNumber + 1) {
                  await BackLog.pushQuery(record.query, record.seq, record.timestamp);
                } else {
                  log.info(`wrong seq no from master ${record.seq}`, 'red');
                  status = await fluxAPI.getStatus(this.masterNode, config.containerApiPort, 3000);
                  log.info(`asking for master status: ${JSON.stringify(status)}`, 'red');
                  if (this.snapshotRecoveryRequired || ('firstSequenceNumber' in status && status.firstSequenceNumber > BackLog.sequenceNumber + 1)) {
                    log.info('starting over...', 'red');
                    this.syncing = false;
                    this.syncLocalDB();
                    return;
                  }
                }
              }
              copyBuffer = true;
              let percent = 0;
              if (masterSN !== 0 && masterSN !== startSeqNo) percent = Math.round(((index + response.records.length - startSeqNo) / (masterSN - startSeqNo)) * 1000);
              if (startSeqNo === masterSN) percent = 1000;
              log.info(`sync backlog from ${index + 1} to ${index + response.records.length} - [${'='.repeat(Math.floor(percent / 50))}>${'-'.repeat(Math.floor((1000 - percent) / 50))}] %${percent / 10}`, 'cyan');
            }
          } catch (err) {
            BackLog.executeLogs = true;
            log.error(err);
          }
        }
        BackLog.executeLogs = true;
        this.syncing = false;
        log.info(`sync finished, moving remaining records from backlog, copyBuffer:${copyBuffer}`, 'cyan');
        if (copyBuffer) await BackLog.moveBufferToBacklog();
        log.info('Status OK', 'green');
        this.status = 'OK';
      } catch (err) {
        log.error('Unexpected error in syncLocalDB:', err);
      } finally {
        if (!selfManagedSync) {
          this.syncing = false;
          BackLog.executeLogs = true;
        }
      }
    }
  }

  /**
  * [updateAppInfo]
  */
  static async updateAppInfo(waitForPeers = true) {
    try {
      if (this.nodeInstances === 0) {
        const Specifications = await fluxAPI.getApplicationSpecs(config.DBAppName);
        this.nodeInstances = Specifications.instances;
        if (Specifications.compose && Array.isArray(Specifications.compose)) {
          const targetItem = Specifications.compose.find((item) => item && item.repotag.includes('runonflux/shared-db') && item.name === 'operator');
          config.containerDataPath = targetItem.containerData;
          log.info(`Container Data: ${config.containerDataPath}`);
        }
      }
      if (fs.existsSync('./dumps/compression.disable')) {
        config.containerDataPath = '';
      }
      // fetch cluster ip's
      if (this.appLocations.length === 0) {
        log.info(`fetching cluster list for ${config.DBAppName}...`);
        this.appLocations = await fluxAPI.getApplicationIP(config.DBAppName);
        setTimeout(() => {
          this.appLocations = [];
        }, 2 * 60 * 1000);
      }
      let ipList = this.appLocations;
      if (!waitForPeers && ipList.length < this.nodeInstances / 2) return false;
      const prevMaster = await BackLog.getKey('masterIP', false);
      const myip = await BackLog.getKey('myIP', false);
      if (prevMaster) {
        log.info(`previous master was ${prevMaster}`);
        if (ipList.some((obj) => obj.ip.includes(prevMaster))) {
          log.info('previous master is in the node list. continue...');
        } else {
          log.info('previous master is NOT in the node list.');
          while (ipList.length < this.nodeInstances / 2) {
            log.info(`Waiting for all nodes to spawn ${ipList.length}/${this.nodeInstances}...`);
            await timer.setTimeout(10000);
            ipList = await fluxAPI.getApplicationIP(config.DBAppName);
          }
        }
      } else {
        log.info('no master node defined before.');
        while (ipList.length < this.nodeInstances / 2) {
          log.info(`Waiting for all nodes to spawn ${ipList.length}/${this.nodeInstances}...`);
          await timer.setTimeout(10000);
          ipList = await fluxAPI.getApplicationIP(config.DBAppName);
        }
      }
      let appIPList = [];
      if (config.DBAppName === config.AppName) {
        appIPList = ipList;
      } else {
        appIPList = await fluxAPI.getApplicationIP(config.AppName);
      }
      this.OpNodes = [];
      for (let i = 0; i < ipList.length; i += 1) {
        // extraxt ip from upnp nodes
        if (ipList[i].ip.includes(':')) {
          // eslint-disable-next-line prefer-destructuring
          ipList[i].ip = ipList[i].ip.split(':')[0];
        }
        this.OpNodes.push({
          ip: ipList[i].ip, active: false, seqNo: 0, staticIp: ipList[i].staticIp, osUptime: ipList[i].osUptime,
        });
      }
      for (let i = 0; i < appIPList.length; i += 1) {
        // eslint-disable-next-line prefer-destructuring
        if (appIPList[i].ip.includes(':')) appIPList[i].ip = appIPList[i].ip.split(':')[0];
        this.AppNodes.push(appIPList[i].ip);
      }

      let activeNodes = 1;
      const statusPromises = this.OpNodes
        .filter((ipObj) => myip !== ipObj.ip) // Skip own IP upfront
        .map((ipObj, index) => {
          log.info(`Asking status from: ${ipObj.ip}:${config.containerApiPort}`);
          return fluxAPI.getStatus(ipObj.ip, config.containerApiPort)
            .then((status) => {
              log.info(`${ipObj.ip}'s response was: ${JSON.stringify(status)}`);
              const invalidElectionPeer = !waitForPeers && status && (status.remoteIP === ipObj.ip
                || !Number.isSafeInteger(status.sequenceNumber) || status.sequenceNumber < 0
                || !ipList.some(({ ip }) => ip === status.remoteIP));
              if (!status || status === 'null' || status.importFailure || invalidElectionPeer) {
                ipObj.active = false;
              } else {
                activeNodes += 1;
                ipObj.seqNo = status.sequenceNumber;
                ipObj.active = true;
                this.myIP = status.remoteIP;
              }
              return { index, status }; // Preserve original array index
            })
            .catch((error) => {
              log.error(`Error from ${ipObj.ip}: ${error.message}`);
              return { index, status: null }; // Handle errors as null status
            });
        });

      // Wait for all calls to complete
      const results = await Promise.all(statusPromises);
      log.info(`results: ${JSON.stringify(results)}`);
      // If a primary appeared during the election probes, let recovery verify and follow it.
      if (!waitForPeers && results.some(({ status }) => status?.status === 'OK' && status.masterIP && !status.importFailure)) return false;
      const participantCount = waitForPeers ? ipList.length : Math.max(ipList.length, this.nodeInstances);
      const activeNodePer = 100 * (activeNodes / participantCount);
      log.info(`${activeNodePer} percent of nodes are active`);
      if (this.myIP !== null && activeNodePer >= 50 && (waitForPeers || activeNodes > 1)) {
        log.info(`My ip is ${this.myIP}`);
        BackLog.pushKey('myIP', this.myIP, false);
        return true;
      }
      if (waitForPeers) {
        log.info('Not enough active nodes, retriying again...');
        await timer.setTimeout(15000);
        return await this.updateAppInfo();
      }
    } catch (err) {
      log.error(err);
    }
    return false;
  }

  /**
  * [doHealthCheck]
  */
  static async doHealthCheck() {
    try {
      if (this.restoreInProgress || this.restoringSnapshot) return;
      if (this.importFailure || this.snapshotRecoveryRequired || this.snapshotRetry) {
        await this.checkIfBeaconExists();
        if (this.snapshotRetry) {
          if (!this.masterWSConn && !this.syncing) {
            const master = await this.discoverSnapshotRecoveryMaster();
            if (master && !this.IamMaster && !this.masterWSConn && !this.syncing) this.initMasterConnection();
          }
        } else if (!this.importFailure && !this.snapshotRecoveryRequired) {
          await this.findMaster();
          this.initMasterConnection();
        }
        return;
      }
      // Restart container if node is stuck in INIT for too long.
      if ((this.status || '').toUpperCase() === 'INIT') {
        if (!this.initStatusSince) this.initStatusSince = Date.now();
        const initDurationMs = Date.now() - this.initStatusSince;
        if (initDurationMs > 15 * 60 * 1000) {
          const initDurationSec = Math.floor(initDurationMs / 1000);
          log.error(`Node stuck in INIT for ${initDurationSec}s. Restarting container...`, 'red');
          process.exit(1);
        }
      } else {
        this.initStatusSince = null;
      }

      // check db connection
      /*
      log.info('health check');
      if (await BackLog.testDB()) {
        this.dbConnectionFails = 0;
      } else {
        this.dbConnectionFails += 1;
      }
      if (this.dbConnectionFails > 3) {
        log.error('DB connection tests failed, node marked for uninstall.', 'red');
        this.status = 'UNINSTALL';
        return;
      }
      */
      ConnectionPool.keepFreeConnections();
      BackLog.keepConnections();
      await BackLog.purgeBinLogs();
      /*
      if (fs.existsSync('./dumps/compression.enable')) {
        config.containerDataPath = 's:/app/dumps';
      } else {
        config.containerDataPath = '';
      } */
      // check if syncthing replication is enabled
      if (config.containerDataPath.includes('s:/app/dumps')) {
        // abort health check if doing compression, or if import is happening
        if (this.status === 'COMPRESSING' || BackLog.exitOnError) return;
        // check if beacon file has ben updated.
        if (this.status === 'OK') {
          if (!this.IamMaster) await this.doCompressCheck();
          const beaconContent = await BackLog.readBeaconFile();
          log.info(JSON.stringify(beaconContent));
          if (beaconContent) {
            const firstSequenceNumber = await BackLog.getFirstSequenceNumber();
            log.info(`checking if cleanup needed ${firstSequenceNumber},${beaconContent.seqNo},${BackLog.sequenceNumber}`, 'cyan');
            if (beaconContent.seqNo > firstSequenceNumber && beaconContent.seqNo < BackLog.sequenceNumber + 2000) {
              // clear old backlogs
              if (beaconContent.seqNo - firstSequenceNumber > 25000) {
                log.info(`clearing logs older than ${firstSequenceNumber + 25000}`);
                await BackLog.clearLogs(firstSequenceNumber + 25000);
              } else {
                log.info(`clearing logs older than ${beaconContent.seqNo}`);
                await BackLog.clearLogs(beaconContent.seqNo);
              }
            }
          }
        }
      }
      // update node list
      const ipList = await fluxAPI.getApplicationIP(config.DBAppName);
      let appIPList = [];
      if (config.DBAppName === config.AppName) {
        appIPList = ipList;
      } else {
        appIPList = await fluxAPI.getApplicationIP(config.AppName);
      }
      if (appIPList.length > 0) {
        const OpNodesTmp = [];
        const ClusterStatusTmp = [];
        let checkMasterIp = false;
        let masterConflicts = 0;
        for (let i = 0; i < ipList.length; i += 1) {
          let nodeReachable = false;
          let seqNo = 0;
          let masterIP = '';
          const fullIP = ipList[i].ip;
          if (ipList[i].ip.includes(':')) {
            // eslint-disable-next-line prefer-destructuring
            ipList[i].ip = ipList[i].ip.split(':')[0];
          }
          if (this.myIP && ipList[i].ip === this.myIP) {
            nodeReachable = true;
            seqNo = BackLog.sequenceNumber;
            masterIP = this.masterNode;
          } else {
            const status = await fluxAPI.getStatus(ipList[i].ip, config.containerApiPort, 5000);
            if (status && status !== 'null' && !status.importFailure) {
              nodeReachable = true;
              seqNo = status.sequenceNumber;
              masterIP = status.masterIP;
              if (this.masterNode && status.masterIP !== 'null' && status.masterIP !== null && status.masterIP !== this.masterNode) masterConflicts += 1;
            }
          }
          OpNodesTmp.push({
            ip: ipList[i].ip, active: nodeReachable, seqNo, staticIp: ipList[i].staticIp, osUptime: ipList[i].osUptime,
          });
          ClusterStatusTmp.push({
            ip: fullIP, active: nodeReachable, seqNo, staticIp: ipList[i].staticIp, osUptime: ipList[i].osUptime, masterIP,
          });
          if (this.masterNode && ipList[i].ip === this.masterNode) checkMasterIp = true;
        }

        this.OpNodes = OpNodesTmp;

        if (masterConflicts > 1) {
          log.info('master conflicts detected, should find a new master', 'yellow');
          this.closeMasterConnection();
          await this.findMaster();
          this.initMasterConnection();
          return;
        }
        ClusterStatusTmp.sort((a, b) => {
          // Priority 0: Master node
          if (a.ip.split(':')[0] === this.masterNode) {
            return -1;
          }
          if (b.ip.split(':')[0] === this.masterNode) {
            return 1;
          }
          // Priority 1: Sort by seqNo in descending order
          if (a.seqNo !== b.seqNo) {
            return b.seqNo - a.seqNo; // Higher seqNo comes first
          }
          // Priority 2: Sort by staticIp, with true preferred
          const aStaticIp = a.staticIp === true ? 2 : a.staticIp === false ? 1 : 0;
          const bStaticIp = b.staticIp === true ? 2 : b.staticIp === false ? 1 : 0;
          if (aStaticIp !== bStaticIp) {
            return bStaticIp - aStaticIp; // Higher staticIp value comes first
          }
          // Priority 3: Sort by osUptime in descending order
          const aUptime = a.osUptime || 0; // Use 0 if osUptime is null
          const bUptime = b.osUptime || 0;
          if (aUptime !== bUptime) {
            return bUptime - aUptime; // Higher osUptime comes first
          }
          return 0; // All priorities are equal
        });
        this.AppNodes = [];
        this.ClusterStatus = ClusterStatusTmp;
        for (let i = 0; i < appIPList.length; i += 1) {
          // eslint-disable-next-line prefer-destructuring
          if (appIPList[i].ip.includes(':')) appIPList[i].ip = appIPList[i].ip.split(':')[0];
          this.AppNodes.push(appIPList[i].ip);
        }
        // check if master is working
        if (!this.IamMaster && this.masterNode && this.status !== 'INIT') {
          let MasterIP = await fluxAPI.getMaster(this.masterNode, config.containerApiPort);
          let tries = 1;
          while ((MasterIP === null || MasterIP === 'null') && tries < 3) {
            tries += 1;
            log.info(`master not responding, tries :${tries}`);
            MasterIP = await fluxAPI.getMaster(this.masterNode, config.containerApiPort);
          }
          // log.debug(`checking master node ${this.masterNode}: ${MasterIP}`);
          if (MasterIP === null || MasterIP === 'null' || MasterIP !== this.masterNode) {
            log.info('master not responding, running findMaster...');
            this.closeMasterConnection();
            await this.findMaster();
            this.initMasterConnection();
            return;
          }
        }
        if (this.masterNode && !checkMasterIp) {
          log.info('master removed from the list, should find a new master', 'yellow');
          this.closeMasterConnection();
          this.masterNode = null;
          this.IamMaster = false;
          await this.findMaster();
          this.initMasterConnection();
          return;
        }
        if (this.IamMaster && !operatorAuth.hasReplicationPeer(this.serverSocket, config) && this.status !== 'INIT') {
          log.info('No incomming connections, should find a new master', 'yellow');
          this.closeMasterConnection();
          await this.findMaster();
          this.initMasterConnection();
          return;
        }
      }
      // check connection stability
      if (this.connectionDrops > 3) {
        this.ghosted = true;
        log.info(`health check! connection drops: ${this.connectionDrops}`, 'red');
        log.info('Ghosted', 'red');
      } else if (this.ghosted) {
        log.info(`health check! connection drops: ${this.connectionDrops}`, 'green');
        log.info('Ghosting removed', 'red');
        this.ghosted = false;
      }
      this.connectionDrops = 0;

      // record stats snapshot for dashboard charts
      this.recordStats();
    } catch (err) {
      log.error(err);
    }
  }

  /**
  * [recordStats] - Appends a stats snapshot to stats.json, pruning entries older than 30 days
  */
  static async recordStats() {
    try {
      const [backlogCount, bufferCount] = await Promise.all([
        BackLog.getTotalLogsCount(false),
        BackLog.getTotalLogsCount(true),
      ]);
      const entry = {
        ts: Date.now(),
        seqNo: BackLog.sequenceNumber,
        backlogCount,
        bufferCount,
        status: this.status,
        isMaster: this.IamMaster,
      };
      const statsFile = 'stats.json';
      const cutoff = Date.now() - 30 * 24 * 60 * 60 * 1000; // 30 days
      // Append one JSON line (NDJSON format)
      fs.appendFileSync(statsFile, `${JSON.stringify(entry)}\n`);
      // Prune entries older than 30 days: rewrite only if file is getting big
      const size = fs.existsSync(statsFile) ? fs.statSync(statsFile).size : 0;
      if (size > 2 * 1024 * 1024) { // 2MB — prune old entries
        const lines = fs.readFileSync(statsFile, 'utf8').split('\n').filter(Boolean);
        const kept = lines.filter((l) => {
          try { return JSON.parse(l).ts >= cutoff; } catch (_) { return false; }
        });
        fs.writeFileSync(statsFile, `${kept.join('\n')}\n`);
      }
    } catch (err) {
      log.error(`recordStats failed: ${err.message}`);
    }
  }

  static async checkIfBeaconExists(newerThan = 0) {
    if (this.snapshotCheck) return this.snapshotCheck;
    if (this.restoreInProgress || this.restoringSnapshot || (this.snapshotRetry && !newerThan)) return undefined;
    this.snapshotCheck = this.checkLocalSnapshot(newerThan);
    try {
      return await this.snapshotCheck;
    } finally {
      this.snapshotCheck = null;
    }
  }

  static async checkLocalSnapshot(newerThan = 0) {
    const beacon = await BackLog.readBeaconFile();
    // Only a published snapshot with a usable checkpoint can restart recovery.
    const validBeacon = beacon && typeof beacon.backupFilename === 'string' && BEACON_SNAPSHOT_NAME.test(beacon.backupFilename)
      && Number.isSafeInteger(beacon.seqNo) && beacon.seqNo > newerThan
      && Number.isSafeInteger(beacon.BackupFilesize) && beacon.BackupFilesize > 0;
    if (newerThan && (!validBeacon || beacon.backupFilename === this.snapshotRetry?.snapshot)) return;
    let savedFailure;
    try {
      savedFailure = await BackLog.getKey('snapshotImportFailure', false, true);
    } catch (error) {
      this.status = 'IMPORT_FAILED';
      this.snapshotRecoveryRequired = true;
      throw error;
    }
    if (savedFailure) {
      try {
        const failure = JSON.parse(savedFailure);
        if (!failure || typeof failure.snapshot !== 'string' || typeof failure.code !== 'string') throw new Error('Invalid import state');
        this.importFailure = failure;
      } catch (_) {
        this.importFailure = { snapshot: null, code: 'INVALID_IMPORT_STATE' };
      }
      this.snapshotRecoveryRequired = true;
      this.status = 'IMPORT_FAILED';
    }
    const pending = this.importFailure;
    if (!newerThan && pending?.code === IMPORT_RETRY_AWAITING_PRIMARY
        && Number.isSafeInteger(pending.sequenceNumber) && pending.sequenceNumber > 0
        && pending.sequenceNumber === BackLog.snapshotCheckpoint
        && pending.sequenceNumber === BackLog.sequenceNumber) {
      this.masterNode = null;
      this.IamMaster = false;
      this.snapshotRetry = { snapshot: pending.snapshot, latest: pending.sequenceNumber };
      this.status = 'SYNC';
      return;
    }
    if (!validBeacon) return;
    const sameSnapshot = beacon.backupFilename === pending?.snapshot;
    const previousSequence = pending?.recovery?.sequenceNumber ?? pending?.sequenceNumber ?? BackLog.snapshotCheckpoint;
    if (beacon.seqNo < previousSequence) return;
    if (sameSnapshot && pending.recovery?.retryAt > Date.now()) return;
    if (BackLog.sequenceNumber !== 0 && !this.snapshotRecoveryRequired) return;
    if (!this.snapshotRecoveryRequired && beacon.seqNo <= BackLog.sequenceNumber) return;
    const file = `./dumps/${beacon.backupFilename}.sql`;
    // A later health check retries once Syncthing has delivered the complete file.
    if (!fs.existsSync(file) || fs.statSync(file).size !== beacon.BackupFilesize) {
      this.status = 'SYNC';
      this.snapshotRecoveryRequired = true;
      return;
    }
    try {
      this.closeMasterConnection();
      this.masterNode = null;
      this.IamMaster = false;
      this.snapshotRetry = null;
      if (sameSnapshot) log.info(`Retrying snapshot ${beacon.backupFilename} from the beginning after ${pending.code}`);
      await this.restoreSnapshot(beacon.backupFilename, { sequenceNumber: beacon.seqNo, retryInterrupted: sameSnapshot });
    } catch (error) { log.error(error); }
  }

  static async discoverSnapshotRecoveryMaster() {
    const retry = this.snapshotRetry;
    const { master, primaryReported, backlogPruned } = await this.findSnapshotRecoveryMaster(BackLog.sequenceNumber);
    if (this.snapshotRetry !== retry || this.masterWSConn || this.syncing) return null;
    if (!master) {
      if (backlogPruned) await this.checkIfBeaconExists(BackLog.sequenceNumber);
      if (!primaryReported && this.hasCompletedSnapshot()) return this.findMaster(true, true);
      return null;
    }
    if (this.masterNode && master.ip !== this.masterNode && !this.hasCompletedSnapshot()) {
      this.snapshotRetry = null;
      this.masterNode = null;
      await this.failImport(retry.snapshot, new Error('Master changed during snapshot recovery'));
      return null;
    }
    this.masterNode = master.ip;
    retry.latest = master.sequenceNumber;
    return this.masterNode;
  }

  static async findSnapshotRecoveryMaster(sequenceNumber) {
    if (!config.DBAppName) return {};
    const locations = await fluxAPI.getApplicationIP(config.DBAppName);
    const ips = [...new Set(locations.map(({ ip }) => typeof ip === 'string' && ip.split(':')[0]).filter(net.isIPv4))];
    // The existing primary candidate must also be able to authenticate to this replica.
    this.OpNodes = ips.map((ip) => ({ ip }));
    const peers = await Promise.all(ips.map(async (ip) => ({
      ip,
      status: await fluxAPI.getStatus(ip, config.containerApiPort, 3000),
    })));
    const masters = peers.filter(({ ip, status }) => status?.status === 'OK' && status.masterIP === ip
      && status.remoteIP !== ip && !status.importFailure);
    if (masters.length !== 1) return { primaryReported: masters.length > 0 };
    const [{ ip, status }] = masters;
    if (!Operator.canReplaySnapshot(status, ip, sequenceNumber)) {
      return {
        primaryReported: true,
        backlogPruned: Number.isSafeInteger(status.firstSequenceNumber) && status.firstSequenceNumber > sequenceNumber + 1,
      };
    }
    this.myIP = status.remoteIP;
    return { master: { ip, sequenceNumber: status.sequenceNumber } };
  }

  static canReplaySnapshot(status, masterIP, sequenceNumber) {
    return status?.status === 'OK' && status.masterIP === masterIP && !status.importFailure
      && Number.isSafeInteger(status.sequenceNumber) && status.sequenceNumber >= sequenceNumber
      && Number.isSafeInteger(status.firstSequenceNumber) && status.firstSequenceNumber >= 0
      && status.firstSequenceNumber <= sequenceNumber + 1;
  }

  static async syncRetriedSnapshot() {
    const conn = this.masterWSConn;
    if (this.syncing || !conn?.connected) return;
    this.syncing = true;
    const retry = this.snapshotRetry;
    const masterIP = this.masterNode;
    const verifyMaster = async () => {
      // A status check that gets no answer is retried while the master connection
      // holds, so one dropped request does not discard a completed import. A status
      // that rules out continuing still ends the recovery at once.
      let status = null;
      for (let attempt = 1; attempt <= SNAPSHOT_STATUS_ATTEMPTS; attempt += 1) {
        // eslint-disable-next-line no-await-in-loop
        status = await fluxAPI.getStatus(masterIP, config.containerApiPort, 3000);
        if (status || attempt === SNAPSHOT_STATUS_ATTEMPTS) break;
        if (this.masterWSConn !== conn || !conn.connected || retry.invalidated) break;
        log.info(`Master ${masterIP} did not answer a snapshot recovery status check (attempt ${attempt}/${SNAPSHOT_STATUS_ATTEMPTS}), retrying`);
        // eslint-disable-next-line no-await-in-loop
        await timer.setTimeout(SNAPSHOT_STATUS_RETRY_DELAY * attempt);
      }
      if (!Operator.canReplaySnapshot(status, masterIP, BackLog.sequenceNumber)) throw new Error('Master cannot continue snapshot recovery');
      retry.latest = Math.max(retry.latest, status.sequenceNumber);
    };
    try {
      await verifyMaster();
      let recoveryRecorded = false;
      do {
        if (this.masterWSConn !== conn || !conn.connected || retry.invalidated) throw new Error('Master connection changed during snapshot recovery');
        if (BackLog.sequenceNumber < retry.latest) {
          const page = await fluxAPI.getBackLog(BackLog.sequenceNumber + 1, conn);
          if (page?.status !== 'OK' || !Array.isArray(page.records) || !page.records.length || !Number.isSafeInteger(page.sequenceNumber)) {
            throw new Error('Master did not supply the required snapshot backlog');
          }
          retry.latest = Math.max(retry.latest, page.sequenceNumber);
          for (const { seq, query, timestamp } of page.records) {
            if (seq !== BackLog.sequenceNumber + 1 || seq > page.sequenceNumber || retry.invalidated) throw new Error('Snapshot recovery backlog has a sequence gap');
            if (this.importFailure?.code !== IMPORT_RETRY_IN_PROGRESS) {
              // Re-fence before applying backlog SQL if writes arrived while clearing the marker.
              await this.markImport(retry.snapshot, IMPORT_RETRY_IN_PROGRESS);
              recoveryRecorded = false;
              this.status = 'SYNC';
              if (this.masterWSConn !== conn || !conn.connected || retry.invalidated) throw new Error('Master connection changed during snapshot recovery');
            }
            await BackLog.applySnapshotBacklogQuery(query, seq, timestamp);
          }
        }
        if (!recoveryRecorded && BackLog.sequenceNumber >= retry.latest) {
          await verifyMaster();
          if (BackLog.sequenceNumber >= retry.latest && this.masterWSConn === conn && conn.connected && !retry.invalidated) {
            // A live write can arrive while the marker is being cleared. Keep draining before serving.
            await this.clearImportFailure();
            recoveryRecorded = true;
          }
        }
      } while (!recoveryRecorded || BackLog.sequenceNumber < retry.latest);
      if (this.masterWSConn !== conn || !conn.connected || retry.invalidated) throw new Error('Master connection changed during snapshot recovery');
      this.status = 'OK';
      log.info(`Recovered interrupted snapshot ${retry.snapshot} at sequence ${BackLog.sequenceNumber}`);
    } catch (error) {
      this.closeMasterConnection();
      this.masterNode = null;
      await this.failImport(retry.snapshot, error).catch((persistError) => log.error(persistError));
      log.error(error);
    } finally {
      this.snapshotRetry = null;
      this.syncing = false;
    }
  }

  /**
  * [findMaster]
  */
  static async findMaster(resetMasterCandidates = true, snapshotElection = false) {
    try {
      if (this.restoreInProgress || this.restoringSnapshot) return null;
      if (this.status === 'UNINSTALL') return null;

      if (snapshotElection) {
        if (!this.hasCompletedSnapshot()) return null;
      } else {
        await this.checkIfBeaconExists();
        if (this.snapshotRetry) return this.masterNode || await this.discoverSnapshotRecoveryMaster();
        if (this.importFailure || this.snapshotRecoveryRequired) return null;
        this.status = 'INIT';
      }

      this.masterNode = null;
      this.IamMaster = false;
      // get dbappspecs
      if (config.DBAppName) {
        if (resetMasterCandidates) this.masterCandidates = [];
        const enoughPeers = await this.updateAppInfo(!snapshotElection);
        if (snapshotElection && (!enoughPeers || !this.hasCompletedSnapshot())) return null;
        // find master candidate
        for (let i = 0; i < this.OpNodes.length; i += 1) {
          if (this.OpNodes[i].ip === this.myIP) {
            this.OpNodes[i].active = true;
            this.OpNodes[i].seqNo = BackLog.sequenceNumber;
          }
        }
        // eslint-disable-next-line no-confusing-arrow, no-nested-ternary
        this.OpNodes.sort((a, b) => {
          // Priority 1: Sort by seqNo in descending order
          if (a.seqNo !== b.seqNo) {
            return b.seqNo - a.seqNo; // Higher seqNo comes first
          }
          // Priority 2: Sort by staticIp, with true preferred
          const aStaticIp = a.staticIp === true ? 2 : a.staticIp === false ? 1 : 0;
          const bStaticIp = b.staticIp === true ? 2 : b.staticIp === false ? 1 : 0;
          if (aStaticIp !== bStaticIp) {
            return bStaticIp - aStaticIp; // Higher staticIp value comes first
          }
          // Priority 3: Sort by osUptime in descending order
          const aUptime = a.osUptime || 0; // Use 0 if osUptime is null
          const bUptime = b.osUptime || 0;
          if (aUptime !== bUptime) {
            return bUptime - aUptime; // Higher osUptime comes first
          }
          return 0; // All priorities are equal
        });
        this.masterCandidates = [];
        const masterSeqNo = this.OpNodes[0].seqNo;
        for (let i = 0; i < this.OpNodes.length; i += 1) {
          if (this.OpNodes[i].active && this.OpNodes[i].seqNo === masterSeqNo) {
            this.masterCandidates.push(this.OpNodes[i].ip);
          }
        }
        log.info(`working cluster ip's: ${JSON.stringify(this.OpNodes)}`);
        log.info(`masterCandidates: ${JSON.stringify(this.masterCandidates)}`);
        await timer.setTimeout(500);
        // A recovering follower waits for the selected peer to finish election before requesting SQL.
        if (snapshotElection && this.masterCandidates[0] !== this.myIP) return null;
        // if first candidate is me i'm the master
        if (this.masterCandidates[0] === this.myIP) {
          let MasterIP = this.myIP;
          // ask second candidate for confirmation
          if (this.masterCandidates.length > 1) {
            log.info(`asking second candidate for confirmation: ${MasterIP}`);
            MasterIP = await fluxAPI.getMaster(this.masterCandidates[1], config.containerApiPort);
          }
          if (MasterIP === this.myIP) {
            if (snapshotElection) {
              if (!this.hasCompletedSnapshot()) return null;
              await this.clearImportFailure();
              this.snapshotRetry = null;
            }
            this.IamMaster = true;
            this.masterNode = this.myIP;
            this.status = 'OK';
            log.info('Status OK', 'green');
          } else if (snapshotElection) {
            return null;
          } else if (MasterIP === null || MasterIP === 'null') {
            log.info('retrying FindMaster...');
            return this.findMaster(false);
          } else {
            this.masterNode = MasterIP;
          }
        } else {
          // ask first candidate who the master is
          log.info(`asking master from ${this.masterCandidates[0]}`);
          const MasterIP = await fluxAPI.getMaster(this.masterCandidates[0], config.containerApiPort);
          log.info(`response was ${MasterIP}`);
          if (MasterIP === null || MasterIP === 'null') {
            log.info('retrying FindMaster...');
            return this.findMaster(false);
          }
          if (MasterIP === this.myIP) {
            this.IamMaster = true;
            this.masterNode = this.myIP;
            this.status = 'OK';
            log.info('Status OK', 'green');
            BackLog.pushKey('masterIP', this.masterNode, false);
            log.info(`Master node is ${this.masterNode}`, 'yellow');
            return this.masterNode;
          }
          if (this.masterCandidates[0] !== MasterIP) {
            log.info(`asking master for confirmation @ ${MasterIP}:${config.containerApiPort}`);
            const MasterIP2 = await fluxAPI.getMaster(MasterIP, config.containerApiPort);
            log.info(`response from ${MasterIP} was ${MasterIP2}`);
            if (MasterIP2 === MasterIP && this.masterCandidates.includes(MasterIP)) {
              this.masterNode = MasterIP;
            } else {
              log.info('master node not matching, retrying...');
              return this.findMaster(false);
            }
          } else {
            this.masterNode = MasterIP;
          }
        }
        log.info(`Master node is ${this.masterNode}`, 'yellow');
        BackLog.pushKey('masterIP', this.masterNode, false);
        return this.masterNode;
      }
      log.info('DB_APPNAME environment variabele is not defined.');
    } catch (err) {
      log.info('error while finding master');
      log.error(err);
      if (this.importFailure || this.snapshotRecoveryRequired) return null;
      return this.findMaster(false);
    }
    return null;
  }

  static hasCompletedSnapshot() {
    return !this.restoreInProgress && this.importFailure?.code === IMPORT_RETRY_AWAITING_PRIMARY
      && Number.isSafeInteger(BackLog.snapshotCheckpoint) && BackLog.snapshotCheckpoint > 0
      && this.importFailure.sequenceNumber === BackLog.snapshotCheckpoint
      && BackLog.sequenceNumber === BackLog.snapshotCheckpoint;
  }

  static peerElectionState() {
    if (this.hasCompletedSnapshot()) return { importFailure: null, sequenceNumber: BackLog.sequenceNumber };
    return {
      importFailure: this.importFailure,
      sequenceNumber: this.snapshotRecoveryRequired || this.snapshotRetry ? 0 : BackLog.sequenceNumber,
    };
  }

  /**
  * [getMaster]
  */
  static getMaster(includeElectionCandidate = false) {
    if (this.importFailure || this.snapshotRecoveryRequired || this.snapshotRetry) {
      return includeElectionCandidate && this.hasCompletedSnapshot() ? this.masterCandidates[0] || null : null;
    }
    if (this.masterNode === null) {
      if (this.masterCandidates.length) {
        return this.masterCandidates[0];
      }
    } else {
      return this.masterNode;
    }
    return null;
  }

  /**
  * [ConnectLocalDB]
  */
  static async ConnectLocalDB() {
    // wait for local db to boot up

    this.localDB = await dbClient.createClient();
    let tries = 0;
    if (this.localDB === 'WRONG_KEY') {
      return false;
    } else {
      while (this.localDB === null) {
        log.info('Waiting for local DB to boot up...');
        tries += 1;
        if (tries > 450) { // more than 15 minutes
          log.info('db check failed.', 'red');
          this.status = 'UNINSTALL';
        }
        await timer.setTimeout(2000);
        this.localDB = await dbClient.createClient();
      }
      log.info('Connected to local DB.');
    }
    return true;
  }

  /**
  * [initDB]
  */
  static async initDB() {
    if (await this.ConnectLocalDB()) {
      await this.initLocalDB();
      this.initInBoundConnections(config.dbType);
      this.dbConnStatus = 'CONNECTED';
      // Security.setKey(Security.generateNewKey());
      // TODO: RESET DB PASS
    } else {
      this.dbConnStatus = 'WRONG_KEY';
    }
  }

  /**
  * [resolveAppName] - Fetches appName from local hostinfo API if env vars are not set
  */
  static async resolveAppName() {
    if (config.DBAppName) return; // already set via env
    try {
      const response = await new Promise((resolve, reject) => {
        const req = http.get('http://fluxnode.service:16101/hostinfo', { timeout: 3000 }, (res) => {
          let data = '';
          res.on('data', (chunk) => { data += chunk; });
          res.on('end', () => resolve(data));
        });
        req.on('error', reject);
        req.on('timeout', () => { req.destroy(); reject(new Error('hostinfo timeout')); });
      });
      const parsed = JSON.parse(response);
      const appName = parsed?.data?.appName;
      if (appName) {
        config.DBAppName = appName;
        if (!config.AppName) config.AppName = appName;
        log.info(`Resolved appName from hostinfo: ${appName}`);
      } else {
        log.warn('hostinfo response did not contain appName.');
      }
    } catch (err) {
      log.warn(`Could not resolve appName from hostinfo: ${err.message}`);
    }
  }

  /**
  * [init]
  */
  static async init() {
    await this.resolveAppName();
    await this.initDB();
  }
}
module.exports = Operator;
