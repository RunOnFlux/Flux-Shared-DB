/* eslint-disable no-else-return */
/* eslint-disable no-restricted-syntax */
const timer = require('timers/promises');
const queryCache = require('memory-cache');
const fs = require('fs');
const path = require('path');
const dbClient = require('./DBClient');
const config = require('./config');
const log = require('../lib/log');
const Security = require('./Security');
const ConnectionPool = require('../lib/ConnectionPool');
const utill = require('../lib/utill');
const mysqldump = require('../lib/mysqldump');

class BackLog {
  static buffer = [];

  static sequenceNumber = 0;

  static snapshotCheckpoint = 0;

  static bufferSequenceNumber = 0;

  static bufferStartSequenceNumber = 0;

  static compressionTask = -1;

  static BLClient = null;

  static UserDBClient = null;

  static writeLock = false;

  static executeLogs = true;

  static exitOnError = false;

  static BLqueryCache = queryCache;

  /**
  * [createBacklog]
  * @param {object} params [description]
  */
  static async createBacklog(UserDBClient) {
    this.BLClient = await dbClient.createClient();
    this.UserDBClient = UserDBClient;
    try {
      if (config.dbType === 'mysql') {
        const dbList = await this.BLClient.query(`SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = '${config.dbBacklog}'`);
        if (dbList.length === 0) {
          log.info('Backlog DB not defined yet, creating backlog DB...');
          await this.BLClient.createDB(config.dbBacklog);
        } else {
          log.info('Backlog DB already exists, moving on...');
        }
        await this.BLClient.setDB(config.dbBacklog);
        let tableList = await this.BLClient.query(`SELECT * FROM INFORMATION_SCHEMA.tables 
          WHERE table_schema = '${config.dbBacklog}' and table_name = '${config.dbBacklogCollection}'`);
        if (tableList.length === 0) {
          log.info('Backlog table not defined yet, creating backlog table...');
          await this.BLClient.query(`CREATE TABLE ${config.dbBacklogCollection} (seq bigint, query longtext, timestamp bigint) ENGINE=InnoDB;`);
          await this.BLClient.query(`ALTER TABLE \`${config.dbBacklog}\`.\`${config.dbBacklogCollection}\`
            MODIFY COLUMN \`seq\` bigint(0) UNSIGNED NOT NULL FIRST,
            ADD PRIMARY KEY (\`seq\`),
            ADD UNIQUE INDEX \`seq\`(\`seq\`);`);
        } else {
          log.info('Backlog table already exists, moving on...');
        }
        tableList = await this.BLClient.query(`SELECT * FROM INFORMATION_SCHEMA.tables 
          WHERE table_schema = '${config.dbBacklog}' and table_name = '${config.dbBacklogBuffer}'`);
        if (tableList.length === 0) {
          log.info('Backlog buffer table not defined yet, creating buffer table...');
          await this.BLClient.query(`CREATE TABLE ${config.dbBacklogBuffer} (seq bigint, query longtext, timestamp bigint) ENGINE=InnoDB;`);
          await this.BLClient.query(`ALTER TABLE \`${config.dbBacklog}\`.\`${config.dbBacklogBuffer}\` 
            MODIFY COLUMN \`seq\` bigint(0) UNSIGNED NOT NULL FIRST,
            ADD PRIMARY KEY (\`seq\`),
            ADD UNIQUE INDEX \`seq\`(\`seq\`);`);
        } else {
          log.info('Backlog buffer table already exists, moving on...');
        }
        tableList = await this.BLClient.query(`SELECT * FROM INFORMATION_SCHEMA.tables 
          WHERE table_schema = '${config.dbBacklog}' and table_name = '${config.dbOptions}'`);
        if (tableList.length === 0) {
          log.info('Backlog options table not defined yet, creating options table...');
          await this.BLClient.query(`CREATE TABLE ${config.dbOptions} (k varchar(64), value text, PRIMARY KEY (k)) ENGINE=InnoDB;`);
        } else {
          log.info('Backlog options table already exists, moving on...');
        }
      }
    } catch (e) {
      log.error(`Error creating backlog: ${e}`);
    }
    if (config.dbType === 'mysql') {
      await this.loadSnapshotCheckpoint();
      log.info(`Last Seq No: ${this.sequenceNumber}`);
    }
  }

  /**
  * [pushQuery]
  * @param {string} query [description]
  * @param {int} timestamp [description]
  * @return {Array}
  */
  static async pushQuery(query, seq = 0, timestamp, buffer = false, connId = false, fullQuery = '') {
    // eslint-disable-next-line no-param-reassign
    if (timestamp === undefined) timestamp = Date.now();
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        if (buffer) {
          if (this.bufferStartSequenceNumber === 0) this.bufferStartSequenceNumber = seq;
          this.bufferSequenceNumber = seq;
          await this.BLClient.execute(
            `INSERT INTO ${config.dbBacklogBuffer} (seq, query, timestamp) VALUES (?,?,?)`,
            [seq, query, timestamp],
          );
          return [null, seq, timestamp];
        } else {
          this.writeLock = true;
          const startTime = performance.now();
          let result = null;
          if (seq === 0) { this.sequenceNumber += 1; } else {
            this.sequenceNumber = seq;
          }
          const seqForThis = this.sequenceNumber;
          this.BLClient.query('SET sql_log_bin = 0;');
          const BLResult = this.BLClient.execute(
            `INSERT INTO ${config.dbBacklogCollection} (seq, query, timestamp) VALUES (?,?,?)`,
            [seqForThis, query, timestamp],
          );
          const firstQ = performance.now() - startTime;
          /*
          this.BLqueryCache.put(seqForThis, {
            query, seq: seqForThis, timestamp, connId, ip: false,
          }, 20 * 60);
          */
          this.writeLock = false;
          // Abort query execution if there is an error in backlog insert
          if (false && Array.isArray(BLResult) && BLResult[2]) {
            log.error(`Error in SQL: ${JSON.stringify(BLResult[2])}`);
            if (this.exitOnError) {
              log.info(`error executing query, ${query}, ${seq}`, 'red');
              // process.exit(1);
            }
          } else {
            if (connId === false) {
              result = await this.UserDBClient.query(query, false, fullQuery);
            } else if (connId >= 0) {
              result = await ConnectionPool.getConnectionById(connId).query(query, false, fullQuery);
            }
            const totalT = performance.now() - startTime;
            if (this.executeLogs) log.info(`executed ${seqForThis}, (${firstQ}, ${totalT})`);
            if (Array.isArray(result) && result[2]) {
              log.error(`Error in SQL: ${JSON.stringify(result[2])}`);
              if (this.exitOnError) {
                log.info(`error executing query, ${query}, ${seq}`, 'red');
                // process.exit(1);
              }
            }
          }
          return [result, seqForThis, timestamp];
        }
      }
    } catch (e) {
      this.writeLock = false;
      log.error(`error executing query, ${query}, ${seq}`);
      if (this.exitOnError) {
        log.info(`restarting... error executing query, ${query}, ${seq}`, 'red');
        process.exit(1);
      }
    }
    return [];
  }

  /**
  * [getLogs]
  * @param {int} startFrom [description]
  * @param {int} pageSize [description]
  * @return {Array}
  */
  static async getLogs(startFrom, pageSize) {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        const totalRecords = await this.BLClient.query(`SELECT * FROM ${config.dbBacklogCollection} WHERE seq >= ${startFrom} ORDER BY seq LIMIT ${pageSize}`);
        const trimedRecords = utill.trimArrayToSize(totalRecords, 5 * 1024 * 1024);
        log.info(`sending backlog records ${startFrom},${pageSize}, records: ${trimedRecords.length}`);
        return trimedRecords;
      }
    } catch (e) {
      log.error(e);
    }
    return [];
  }

  /**
  * [getLogsByTime]
  * @param {int} startFrom [description]
  * @param {int} length [description]
  * @return {Array}
  */
  static async getLogsByTime(startFrom, length) {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        const totalRecords = await this.BLClient.execute(`SELECT seq, LEFT(query,10) as query, timestamp FROM ${config.dbBacklogCollection} WHERE timestamp >= ? AND timestamp < ? ORDER BY seq`, [startFrom, Number(startFrom) + Number(length)]);
        return totalRecords;
      }
    } catch (e) {
      log.error(e);
    }
    return [];
  }

  /**
  * [getLogs]
  * @param {int} index [description]
  * @return {object}
  */
  static async getLog(index) {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        const record = await this.BLClient.query(`SELECT * FROM ${config.dbBacklogCollection} WHERE seq=${index}`);
        // log.info(`backlog records ${startFrom},${pageSize}:${JSON.stringify(totalRecords)}`);
        return record;
      }
    } catch (e) {
      log.error(e);
    }
    return [];
  }

  /**
  * [getDateRange]
  * @return {object}
  */
  static async getDateRange() {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        const record = await this.BLClient.execute(`SELECT MIN(timestamp) AS min_timestamp, MAX(timestamp) AS max_timestamp FROM ${config.dbBacklogCollection}`);
        log.info(record);
        return record[0];
      }
    } catch (e) {
      log.error(e);
    }
    return [];
  }

  /**
  * [getTotalLogsCount]
  * @return {int}
  */
  static async getTotalLogsCount(buffer = false) {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    } else {
      try {
        if (config.dbType === 'mysql') {
          const table = buffer ? config.dbBacklogBuffer : config.dbBacklogCollection;
          const totalRecords = await this.BLClient.query(`SELECT count(*) as total FROM ${table}`);
          return totalRecords[0].total ?? 0;
        }
      } catch (e) {
        log.error(e);
      }
    }
    return 0;
  }

  /**
  * [getLastSequenceNumber]
  * @return {int}
  */
  static async getLastSequenceNumber(buffer = false, required = false) {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    } else {
      try {
        if (config.dbType === 'mysql') {
          let records = [];
          if (buffer) {
            records = await this.BLClient.query(`SELECT seq as seqNo FROM ${config.dbBacklogBuffer} ORDER BY seq DESC LIMIT 1`);
          } else {
            records = await this.BLClient.query(`SELECT seq as seqNo FROM ${config.dbBacklogCollection} ORDER BY seq DESC LIMIT 1`);
          }
          if (Array.isArray(records) && records[0] === null && records[2]) throw records[2];
          if (required && !Array.isArray(records)) throw new Error('Backlog position read was not confirmed');
          if (records.length) return records[0].seqNo;
        }
      } catch (e) {
        if (required) throw e;
        log.error(e);
      }
    }
    return buffer ? 0 : this.snapshotCheckpoint;
  }

  /**
  * [getFirstSequenceNumber]
  * @return {int}
  */
  static async getFirstSequenceNumber(buffer = false) {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    } else {
      try {
        if (config.dbType === 'mysql') {
          let records = [];
          if (buffer) {
            records = await this.BLClient.query(`SELECT seq as seqNo FROM ${config.dbBacklogBuffer} ORDER BY seq ASC LIMIT 1`);
          } else {
            records = await this.BLClient.query(`SELECT seq as seqNo FROM ${config.dbBacklogCollection} ORDER BY seq ASC LIMIT 1`);
          }
          if (records.length) return records[0].seqNo;
        }
      } catch (e) {
        log.error(e);
      }
    }
    return !buffer && this.snapshotCheckpoint ? this.snapshotCheckpoint + 1 : 0;
  }

  /**
  * [getNumberOfUpdates]
  * @return {int}
  */
  static async getNumberOfUpdates(buffer = false) {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    } else {
      try {
        if (config.dbType === 'mysql') {
          let records = [];
          if (buffer) {
            records = await this.BLClient.query(`SELECT COUNT(*) AS update_count FROM (SELECT 1 FROM ${config.dbBacklogBuffer} WHERE query LIKE 'update%' OR query LIKE 'set%' LIMIT 50000) AS subquery`);
          } else {
            records = await this.BLClient.query(`SELECT COUNT(*) AS update_count FROM (SELECT 1 FROM ${config.dbBacklogCollection} WHERE query LIKE 'update%' OR query LIKE 'set%' LIMIT 50000) AS subquery`);
          }
          if (records.length) return records[0].update_count ?? 0;
        }
      } catch (e) {
        log.error(e);
      }
    }
    return 0;
  }

  static async loadSnapshotCheckpoint() {
    const stored = await this.getKey('snapshotCheckpoint', false, true);
    const checkpoint = stored === null ? 0 : Number(stored);
    if (!Number.isSafeInteger(checkpoint) || checkpoint < 0) throw new Error('Invalid snapshot checkpoint');
    this.snapshotCheckpoint = checkpoint;
    this.sequenceNumber = Math.max(checkpoint, await this.getLastSequenceNumber(false, true));
  }

  static async saveSnapshotCheckpoint(sequenceNumber) {
    if (!Number.isSafeInteger(sequenceNumber) || sequenceNumber < 0) throw new Error('Invalid snapshot checkpoint');
    await this.pushKey('snapshotCheckpoint', sequenceNumber || null, false, true);
    this.snapshotCheckpoint = sequenceNumber;
    this.sequenceNumber = sequenceNumber;
  }

  /**
  * [keepConnections]
  */
  static async keepConnections() {
    if (config.dbType === 'mysql' && this.BLClient) {
      await this.BLClient.setDB(config.dbBacklog);
      await this.UserDBClient.setDB(config.dbInitDB);
    }
  }

  /**
  * [clearLogs]
  */
  static async clearLogs(seqNo = 0) {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        if (seqNo !== 0) {
          await this.BLClient.execute(`DELETE FROM ${config.dbBacklogCollection} where seq<=?`, [seqNo]);
        } else {
          await this.BLClient.query(`DELETE FROM ${config.dbBacklogCollection}`);
          this.sequenceNumber = this.snapshotCheckpoint;
        }
      }
    } catch (e) {
      log.error(e);
    }
    log.info('backlog data removed successfully.');
  }

  static async applySnapshotBacklogQuery(query, sequence, timestamp) {
    const [rows, , error] = await this.UserDBClient.query(query, true) || [];
    if (error) {
      // As in normal sync, the backlog includes statements that returned SQL errors.
      const statementError = Number.isInteger(error.errno) && typeof error.sqlState === 'string'
        && !error.sqlState.startsWith('08') && !error.fatal
        && !['ER_SERVER_SHUTDOWN', 'ER_CONNECTION_KILLED'].includes(error.code);
      if (!statementError) throw error;
      log.error(`Snapshot recovery SQL error at sequence ${sequence}: ${error.code || error.errno}`);
    } else if (rows == null) {
      throw new Error('Snapshot recovery query was not confirmed');
    }
    const result = await this.BLClient.execute(
      `INSERT INTO ${config.dbBacklogCollection} (seq, query, timestamp) VALUES (?,?,?)`,
      [sequence, query, timestamp],
    );
    if (Array.isArray(result) && result[2]) throw result[2];
    if (result?.affectedRows !== 1) throw new Error('Snapshot recovery backlog insert was not confirmed');
    this.sequenceNumber = sequence;
    return [rows, sequence, timestamp];
  }

  // Snapshot resets must stop on SQL errors instead of logging and continuing.
  static preservedDatabaseName() {
    return `${config.dbInitDB}__pre_snapshot`;
  }

  /**
  * Moves the database a snapshot import is about to replace into a side schema,
  * so an import that fails does not cost the data it was meant to replace.
  *
  * Only the first attempt moves anything. A side schema that already exists
  * holds the data from before the first failed attempt, and a later attempt
  * would otherwise overwrite it with that attempt's partial import, so it is
  * left alone. A successful import drops it (dropPreservedDatabase).
  *
  * RENAME TABLE moves metadata, not rows, and moves every table in one atomic
  * statement. MySQL refuses to move a table that has triggers to another schema;
  * the triggers are definitions the snapshot recreates, so they are dropped
  * first. Views cannot move across schemas and are not data, so they stay
  * behind and go with the database.
  */
  static async preserveDatabaseBeforeSnapshot() {
    const identifier = (value) => `\`${String(value).replace(/`/g, '``')}\``;
    const select = async (sql, params) => {
      const rows = await this.BLClient.execute(sql, params);
      if (Array.isArray(rows) && rows[0] === null && rows[2]) throw rows[2];
      if (!Array.isArray(rows)) throw new Error('Snapshot preservation query was not confirmed');
      return rows;
    };
    const run = async (sql) => {
      const result = await this.BLClient.query(sql);
      if (Array.isArray(result) && result[0] === null && result[2]) throw result[2];
      if (result == null) throw new Error('Snapshot preservation was not confirmed');
    };
    const live = config.dbInitDB;
    const preserved = this.preservedDatabaseName();
    if (preserved.length > 64) {
      log.info(`Database name ${live} is too long to preserve before a snapshot import`);
      return null;
    }
    const existing = await select('SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = ?', [preserved]);
    if (existing.length) {
      log.info(`${preserved} already holds the data from before an earlier failed import; keeping it`);
      return null;
    }
    const tables = (await select(
      "SELECT TABLE_NAME AS name FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_TYPE = 'BASE TABLE'",
      [live],
    )).map((row) => row.name);
    if (!tables.length) return null;
    const triggers = await select('SELECT TRIGGER_NAME AS name FROM INFORMATION_SCHEMA.TRIGGERS WHERE TRIGGER_SCHEMA = ?', [live]);
    // One connection runs these one at a time whichever way they are issued.
    await Promise.all(triggers.map((trigger) => run(`DROP TRIGGER IF EXISTS ${identifier(live)}.${identifier(trigger.name)}`)));
    await run(`CREATE DATABASE ${identifier(preserved)}`);
    try {
      await run(`RENAME TABLE ${tables.map((table) => `${identifier(live)}.${identifier(table)} TO ${identifier(preserved)}.${identifier(table)}`).join(', ')}`);
    } catch (error) {
      // Left in place, an empty side schema would make the next attempt believe
      // the data was already preserved and drop it. The import stops here,
      // before anything is dropped.
      try { await run(`DROP DATABASE IF EXISTS ${identifier(preserved)}`); } catch (dropError) { log.error(dropError); }
      throw error;
    }
    log.info(`Moved ${tables.length} tables from ${live} to ${preserved} before the snapshot import`);
    return preserved;
  }

  /**
  * Drops the side schema once a snapshot import has succeeded.
  */
  static async dropPreservedDatabase() {
    const preserved = this.preservedDatabaseName();
    if (preserved.length > 64) return;
    const result = await this.BLClient.query(`DROP DATABASE IF EXISTS \`${preserved.replace(/`/g, '``')}\``);
    if (Array.isArray(result) && result[0] === null && result[2]) throw result[2];
  }

  static async resetForSnapshot() {
    if (!this.BLClient || !this.UserDBClient) throw new Error('Snapshot database clients are unavailable');
    const identifier = (value) => `\`${String(value).replace(/`/g, '``')}\``;
    const run = async (client, sql) => {
      const result = await client.query(sql);
      if (Array.isArray(result) && result[0] === null && result[2]) throw result[2];
      if (result == null) throw new Error('Snapshot reset was not confirmed');
    };
    await this.preserveDatabaseBeforeSnapshot();
    await run(this.BLClient, `DROP DATABASE IF EXISTS ${identifier(config.dbInitDB)}`);
    await run(this.BLClient, `CREATE DATABASE ${identifier(config.dbInitDB)}`);
    await run(this.UserDBClient, `USE ${identifier(config.dbInitDB)}`);
    await run(this.BLClient, `DELETE FROM ${identifier(config.dbBacklogCollection)}`);
    await run(this.BLClient, `TRUNCATE TABLE ${identifier(config.dbBacklogBuffer)}`);
    if (this.snapshotCheckpoint) await this.saveSnapshotCheckpoint(0);
    this.sequenceNumber = 0;
    this.firstSequenceNumber = 0;
    this.bufferSequenceNumber = 0;
    this.bufferStartSequenceNumber = 0;
    this.buffer = [];
  }

  /**
  * [rebuildDatabase]
  */
  static async rebuildDatabase(seqNo) {
    if (this.snapshotCheckpoint) {
      log.error('Rollback requires a base snapshot because earlier SQL is not in the backlog');
      return false;
    }
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        await this.BLClient.query(`DROP DATABASE ${config.dbInitDB}`);
        await this.BLClient.createDB(config.dbInitDB);
        this.UserDBClient.setDB(config.dbInitDB);
        await this.BLClient.setDB(config.dbBacklog);
        const records = await this.BLClient.execute('SELECT * FROM backlog WHERE seq<=? ORDER BY seq', [seqNo]);
        // console.log(records);
        for (const record of records) {
          log.info(`executing seq(${record.seq})`);
          try {
            // eslint-disable-next-line no-await-in-loop, no-unused-vars
            const result = await this.UserDBClient.query(record.query);
          } catch (e) {
            log.error(e);
          }
          // eslint-disable-next-line no-await-in-loop
        }
        await this.BLClient.execute('DELETE FROM backlog WHERE seq>?', [seqNo]);
        await this.clearBuffer();
      }
    } catch (e) {
      log.error(e);
    }
    this.buffer = [];
    log.info(`DB and backlog rolled back to ${seqNo}`);
    return true;
  }

  /**
  * [destroyBacklog]
  */
  static async destroyBacklog() {
    if (!this.BLClient) this.BLClient = await dbClient.createClient();
    try {
      if (config.dbType === 'mysql') {
        await this.BLClient.query(`DROP DATABASE ${config.dbBacklog}`);
        this.snapshotCheckpoint = 0;
        this.sequenceNumber = 0;
      }
    } catch (e) {
      log.error(e);
    }
    log.info(`${config.dbBacklog} database and all it's data erased successfully.`);
  }

  /**
  * [clearBacklog]
  */
  static async clearBacklog() {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        // await this.BLClient.query(`DELETE FROM ${config.dbBacklogCollection}`);
        await this.BLClient.query(`DROP TABLE ${config.dbBacklogCollection}`);
        await timer.setTimeout(100);
        await this.BLClient.query(`CREATE TABLE ${config.dbBacklogCollection} (seq bigint, query longtext, timestamp bigint) ENGINE=InnoDB;`);
        await this.BLClient.query(`ALTER TABLE \`${config.dbBacklog}\`.\`${config.dbBacklogCollection}\`
          MODIFY COLUMN \`seq\` bigint(0) UNSIGNED NOT NULL FIRST,
          ADD PRIMARY KEY (\`seq\`),
          ADD UNIQUE INDEX \`seq\`(\`seq\`);`);
        this.sequenceNumber = this.snapshotCheckpoint;
      }
    } catch (e) {
      log.error(e);
    }
    this.buffer = [];
    log.info('Backlog table recreated successfully.');
  }

  /**
  * [clearBuffer]
  */
  static async clearBuffer() {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        await this.BLClient.query(`TRUNCATE TABLE ${config.dbBacklogBuffer}`);
        this.bufferSequenceNumber = 0;
        this.bufferStartSequenceNumber = 0;
      }
    } catch (e) {
      log.error(e);
    }
    this.buffer = [];
    log.info('All buffer data removed successfully.');
  }

  static async pushToBacklog(query, seq = false, timestamp = false) {
    // eslint-disable-next-line no-param-reassign
    if (timestamp === false) timestamp = Date.now();
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        if (this.sequenceNumber === undefined) this.sequenceNumber = 0;
        // log.info(`executing ${this.sequenceNumber}`);
        this.sequenceNumber += 1;
        const seqForThis = this.sequenceNumber;
        const BLResult = await this.BLClient.execute(
          `INSERT INTO ${config.dbBacklogCollection} (seq, query, timestamp) VALUES (?,?,?)`,
          [seqForThis, query, timestamp],
        );
        return [BLResult, seqForThis, timestamp];
      }
    } catch (e) {
      log.error(`error executing query, ${query}, ${seq}`);
    }
    return [];
  }

  /**
  * [moveBufferToBacklog]
  */
  static async moveBufferToBacklog() {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }

    if (config.dbType === 'mysql') {
      const records = await this.BLClient.query(`SELECT * FROM ${config.dbBacklogBuffer} ORDER BY seq`);
      for (const record of records) {
        try {
          if (record.seq === this.sequenceNumber + 1) {
            log.info(`copying seq(${record.seq}) from buffer`);
            // eslint-disable-next-line no-await-in-loop
            await this.pushQuery(record.query, record.seq, record.timestamp);
          }
        } catch (e) {
          log.error(e);
        }
        // eslint-disable-next-line no-await-in-loop
        await this.BLClient.execute(`DELETE FROM ${config.dbBacklogBuffer} WHERE seq=?`, [record.seq]);
      }
      const records2 = await this.BLClient.query(`SELECT * FROM ${config.dbBacklogBuffer} ORDER BY seq`);
      if (records2.length > 0) {
        this.bufferStartSequenceNumber = records2[0].seq;
        if (records2.length > 20) await this.moveBufferToBacklog();
      } else {
        this.bufferStartSequenceNumber = 0;
      }
    }
    // this.clearBuffer();
    log.info('All buffer data moved to backlog successfully.');
  }

  /**
  * [pushKey]
  */
  static async pushKey(key, value, encrypt = true, required = false) {
    const encryptedValue = (encrypt) ? Security.encrypt(value) : value;
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (required) {
        if (config.dbType !== 'mysql' || !this.BLClient) throw new Error('Options database is unavailable');
        const result = await this.BLClient.execute(`INSERT INTO ${config.dbOptions} (k, value) VALUES (?,?) ON DUPLICATE KEY UPDATE value=VALUES(value)`, [key, encryptedValue]);
        if (Array.isArray(result) && result[2]) throw result[2];
        if (!result || typeof result.affectedRows !== 'number') throw new Error('Options write was not confirmed');
      } else if (config.dbType === 'mysql') {
        const record = await this.BLClient.execute(`SELECT * FROM ${config.dbOptions} WHERE k=?`, [key]);
        if (record.length) {
          await this.BLClient.execute(`UPDATE ${config.dbOptions} SET value=? WHERE k=?`, [encryptedValue, key]);
        } else {
          await this.BLClient.execute(`INSERT INTO ${config.dbOptions} (k, value) VALUES (?,?)`, [key, encryptedValue]);
        }
      }
    } catch (e) {
      log.error(e);
      if (required) throw e;
    }
    this.buffer = [];
    // log.info('Key pushed.');
  }

  /**
  * [getKey]
  */
  static async getKey(key, decrypt = true, required = false) {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (required && (config.dbType !== 'mysql' || !this.BLClient)) throw new Error('Options database is unavailable');
      if (config.dbType === 'mysql') {
        const records = await this.BLClient.execute(`SELECT * FROM ${config.dbOptions} WHERE k=?`, [key]);
        if (Array.isArray(records) && records[2] && records[0] === null) throw records[2];
        if (required && !Array.isArray(records)) throw new Error('Options read was not confirmed');
        if (records.length) {
          return (decrypt) ? Security.encryptComm(Security.decrypt(records[0].value)) : records[0].value;
        }
      }
    } catch (e) {
      log.error(e);
      if (required) throw e;
    }
    return null;
  }

  /**
  * [removeKey]
  */
  static async removeKey(key) {
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        const records = await this.BLClient.execute(`DELETE FROM ${config.dbOptions} WHERE k=?`, [key]);
        if (records.length) {
          return true;
        }
      }
    } catch (e) {
      log.error(e);
    }
    return false;
  }

  /**
  * [getAllKeys]
  */
  static async getAllKeys() {
    const keys = {};
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    try {
      if (config.dbType === 'mysql') {
        const records = await this.BLClient.execute(`SELECT * FROM ${config.dbOptions}`);
        for (const record of records) {
          keys[record.k] = Security.encryptComm(Security.decrypt(record.value));
        }
      }
    } catch (e) {
      log.error(e);
    }
    return keys;
  }

  /**
  * [dumpBackup]
  */
  static async dumpBackup(filename = null) {
    const timestamp = new Date().getTime();
    // eslint-disable-next-line no-param-reassign
    if (!filename) filename = `B_${timestamp}`;
    if (!this.BLClient) {
      this.BLClient = await dbClient.createClient();
      if (this.BLClient && config.dbType === 'mysql') await this.BLClient.setDB(config.dbBacklog);
    }
    log.info(`creating backup file :${filename}.sql, SeqNo: ${this.sequenceNumber}`);
    if (this.BLClient) {
      const startTime = Date.now(); // Record the start time
      await mysqldump({
        connection: {
          host: config.dbHost,
          port: config.dbPort,
          user: config.dbUser,
          password: Security.getKey(),
          database: config.dbInitDB,
        },
        dump: {
          schema: {
            table: {
              dropIfExist: true,
            },
          },
          data: {
            verbose: false,
          },
        },
        dumpToFile: `./dumps/${filename}.sql`,
      });
      const endTime = Date.now(); // Record the end time
      log.info(`Backup file created in (${endTime - startTime} ms): ${filename}.sql`);
      return (filename);
    } else {
      log.info('Can not connect to the DB');
      return (null);
    }
  }

  /**
  * [listSqlFiles]
  */
  static async listSqlFiles() {
    const folderPath = './dumps/';
    try {
      const files = fs.readdirSync(folderPath);

      const sqlFilesInfo = files.map((file) => {
        const filePath = path.join(folderPath, file);
        const fileStats = fs.statSync(filePath);
        const isSqlFile = path.extname(file) === '.sql';

        if (isSqlFile) {
          return {
            fileName: file,
            fileSize: fileStats.size, // in bytes
            createdDateTime: fileStats.birthtime, // creation date/time
          };
        } else {
          return null; // Ignore non-SQL files
        }
      });

      // Filter out null entries (non-SQL files) and return the result
      return sqlFilesInfo.filter((info) => info !== null);
    } catch (error) {
      log.error(`Error reading folder: ${error}`);
      return [];
    }
  }

  /**
  * [deleteBackupFile]
  */
  static async deleteBackupFile(fileName, withExtention = false) {
    try {
      if (withExtention) {
        fs.unlinkSync(`./dumps/${fileName}`);
      } else {
        fs.unlinkSync(`./dumps/${fileName}.sql`);
      }
      log.info(`File "${fileName}" has been deleted.`);
    } catch (error) {
      log.error(`Error deleting file "${fileName}": ${error.message}`);
    }
  }

  static async testDB() {
    try {
      const dbList = await this.BLClient.query(`SELECT SCHEMA_NAME FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = '${config.dbBacklog}'`);
      if (dbList.length === 0) {
        log.error('DB test failed', 'red');
        return false;
      } else {
        log.info('DB test passes', 'green');
        return true;
      }
    } catch (error) {
      log.error('DB test failed', 'red');
      return false;
    }
  }

  static async adjustBeaconFile(object) {
    try {
      fs.writeFileSync('./dumps/beacon.json', JSON.stringify(object, null, 2));
    } catch (error) {
      console.error('Error writing to file:', error);
    }
  }

  static async readBeaconFile() {
    try {
      if (fs.existsSync('./dumps/beacon.json')) {
        const fileContent = fs.readFileSync('./dumps/beacon.json', 'utf8');
        const parsedContent = JSON.parse(fileContent);
        return parsedContent;
      }
      return null;
    } catch (error) {
      console.error('Error reading to file:', error);
      return null;
    }
  }

  /**
  * [purgeBinLogs]
  */
  static async purgeBinLogs() {
    try {
      if (config.dbType === 'mysql') {
        // log.info('PURGING BINLOGS', 'cyan');
        await this.UserDBClient.query('FLUSH LOGS');
        await this.UserDBClient.query("PURGE BINARY LOGS BEFORE '2036-04-03'");
      }
    } catch (e) {
      log.error(e);
    }
  }
}// end class

// eslint-disable-next-line func-names
module.exports = BackLog;
