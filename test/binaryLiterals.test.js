const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const os = require('os');
const path = require('path');
const vm = require('vm');
const { createRequire } = require('module');
const sqlFormatter = require('sql-formatter');
const Importer = require('../lib/mysqlimport');

// buildInsert and noformatWrap are internal to lib/mysqldump.js.
function loadDumper() {
  const filename = path.join(__dirname, '../lib/mysqldump.js');
  const localRequire = createRequire(filename);
  const context = {
    module: { exports: {} },
    exports: {},
    Buffer,
    console,
    process,
    require: (name) => (name === './log' ? { info() {}, warn() {}, error() {} } : localRequire(name)),
  };
  vm.runInNewContext(fs.readFileSync(filename, 'utf8'), context, { filename });
  return context;
}

test('formatted dumps contain plain hex and bit literals', () => {
  const { buildInsert, noformatWrap } = loadDumper();
  const table = { name: 't', columnsOrdered: ['a', 'b', 'c'] };
  const values = [
    `(1,${noformatWrap("X'0150cb1acb5cc938'")},${noformatWrap("b'0101'")})`,
    `(2,${noformatWrap("X''")},NULL)`,
  ];
  const sql = buildInsert(table, values, (s) => sqlFormatter.format(s));
  assert.ok(!sql.includes('NOFORMAT_WRAP'), sql);
  assert.match(sql, /X'0150cb1acb5cc938'/);
  assert.match(sql, /b'0101'/);
  assert.match(sql, /\(2, X'', NULL\)/);
});

test('the importer unwraps placeholders left in older dumps and leaves quoted text alone', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'sdb-wrap-'));
  const file = path.join(dir, 'dump.sql');
  fs.writeFileSync(file, [
    'INSERT INTO',
    '  `t` (`a`, `b`, `c`, `d`)',
    'VALUES',
    '  (1, NOFORMAT_WRAP ("##X\'ab01\'##"), NOFORMAT_WRAP("##b\'101\'##"), \'keep NOFORMAT_WRAP (\\"##X\\\'ab\\\'##\\")\');',
    '',
  ].join('\n'));
  const executed = [];
  const importer = new Importer({ requireResult: true, callback: async (sql) => { executed.push(sql); return [{ affectedRows: 1 }, [], null]; } });
  importer.setEncoding('utf8');
  await importer.import(file);
  assert.equal(executed.length, 1);
  assert.match(executed[0], /\(1, X'ab01', b'101', /);
  assert.ok(executed[0].includes('\'keep NOFORMAT_WRAP (\\"##X\\\'ab\\\'##\\")\''), executed[0]);
  fs.rmSync(dir, { recursive: true, force: true });
});
