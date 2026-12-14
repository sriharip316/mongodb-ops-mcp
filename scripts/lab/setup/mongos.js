// Sets up the sharded cluster through the first mongos: the first user, both
// shards, the service account as it exists through mongos, and the data the
// tools are exercised on: a sharded collection spread over both shards with
// a zone, an unsharded collection in the same database, and a database that
// is not sharded at all. Run on lab-<V>-s-a. Idempotent.
const V = process.env.LAB_VER.replace(/\./g, '');
const PW = process.env.LAB_PW;
const admin = db.getSiblingDB('admin');

function attempt(label, fn) {
  try {
    const r = fn();
    print(r && r.ok === 0 ? `${label}: ${r.codeName || r.code} ${r.errmsg || ''}` : `${label}: ok`);
    return r;
  } catch (e) {
    print(`${label}: ${e.codeName || e.code || ''} ${String(e.message).slice(0, 120)}`);
    return null;
  }
}
function insert(coll, docs) {
  try {
    coll.insertMany(docs, { ordered: false });
  } catch (e) {
    const errs = e.writeErrors || [];
    if (!errs.length || !errs.every((x) => x.code === 11000)) {
      print(`insert into ${coll.getCollection()}: ${e.codeName || e.code} ${String(e.message).slice(0, 160)}`);
    }
  }
}
function bulk(coll, n, withKey) {
  let batch = [];
  for (let k = 0; k < n; k++) {
    const d = { _id: k, a: k % 500, b: k % 97, c: 'v' + (k % 7), txt: 'padding-' + k };
    if (withKey) d.sk = k;
    batch.push(d);
    if (batch.length === 5000) {
      insert(coll, batch);
      batch = [];
    }
  }
  if (batch.length) insert(coll, batch);
}

// Through mongos the first user lands on the config servers.
attempt('createUser root', () => admin.createUser({ user: 'root', pwd: PW, roles: ['root'] }));
admin.auth('root', PW);

for (const name of ['sh1', 'sh2']) {
  for (let i = 0; i < 30; i++) {
    const r = attempt(`addShard ${name}`, () => admin.runCommand({ addShard: `${name}/lab-${V}-${name}:27017`, name }));
    if (r !== null) break;
    sleep(1000);
  }
}
sleep(2000);

attempt('createUser svc_ai_ops_ro', () => admin.createUser({
  user: 'svc_ai_ops_ro',
  pwd: PW,
  roles: ['clusterMonitor', { role: 'read', db: 'labdb' }],
}));
if (process.env.LAB_TLS === '1') {
  const ext = db.getSiblingDB('$external');
  attempt('createUser CN=svc_ai_ops_ro ($external)', () => ext.createUser({
    user: 'CN=svc_ai_ops_ro',
    roles: [{ role: 'clusterMonitor', db: 'admin' }, { role: 'read', db: 'labdb' }],
  }));
  if (!ext.getUser('CN=svc_ai_ops_ro')) {
    throw new Error('failed to create $external user CN=svc_ai_ops_ro');
  }
}

const lab = db.getSiblingDB('labdb');
attempt('enableSharding labdb', () => admin.runCommand({ enableSharding: 'labdb' }));
// The balancer would move and split chunks under the tests, and a chunk in
// flight is counted on both of its shards. It is stopped before the layout
// below is built; a manual moveChunk still works with it off.
attempt('balancerStop', () => admin.runCommand({ balancerStop: 1 }));
// MongoDB picks a new database's primary shard itself, and the database's
// unsharded collections live there: pin it, so that every run lays the data
// out the same way.
attempt('movePrimary labdb to sh1', () => admin.runCommand({ movePrimary: 'labdb', to: 'sh1' }));
if (db.getSiblingDB('config').databases.findOne({ _id: 'labdb' }).primary !== 'sh1') {
  throw new Error('the primary shard of labdb is not sh1');
}
attempt('shardCollection c_sharded', () => admin.runCommand({ shardCollection: 'labdb.c_sharded', key: { sk: 1 } }));
bulk(lab.c_sharded, 40000, true);
attempt('index c_sharded a', () => lab.c_sharded.createIndex({ a: 1 }));
attempt('index c_sharded b,c', () => lab.c_sharded.createIndex({ b: 1, c: 1 })); // left unused
for (const k of [5000, 10000, 15000, 20000, 25000, 30000, 35000]) {
  attempt(`splitAt ${k}`, () => admin.runCommand({ split: 'labdb.c_sharded', middle: { sk: k } }));
}
// Eight chunks of 5000 keys each. Every chunk is placed by hand, so that the
// layout is the same whatever shard the collection started on: the first
// five stay on sh1, the last three go to sh2. Moving a chunk onto the shard
// it is on already changes nothing, which makes a repeated run harmless.
const layout = [[0, 'sh1'], [5000, 'sh1'], [10000, 'sh1'], [15000, 'sh1'], [20000, 'sh1'],
  [25000, 'sh2'], [30000, 'sh2'], [35000, 'sh2']];
for (const [k, to] of layout) {
  attempt(`moveChunk at ${k} to ${to}`, () => admin.runCommand({ moveChunk: 'labdb.c_sharded', find: { sk: k }, to: to }));
}
attempt('addShardToZone sh1 zoneA', () => admin.runCommand({ addShardToZone: 'sh1', zone: 'zoneA' }));
attempt('updateZoneKeyRange', () => admin.runCommand({
  updateZoneKeyRange: 'labdb.c_sharded', min: { sk: 0 }, max: { sk: 5000 }, zone: 'zoneA',
}));

// Unsharded collection in a sharding-enabled database, and an unsharded database.
bulk(lab.c_unsharded, 20000, false);
attempt('index c_unsharded a', () => lab.c_unsharded.createIndex({ a: 1 }));
attempt('index c_unsharded b,c', () => lab.c_unsharded.createIndex({ b: 1, c: 1 })); // left unused
bulk(db.getSiblingDB('plaindb').c_plain, 5000, false);
lab.c_unsharded.find({ a: 5 }).itcount(); // give a_1 some usage
lab.c_sharded.find({ a: 5 }).itcount();

// kindsdb holds one collection of each kind list_collections reports a type
// for: a plain collection, a view, and a time-series collection, whose
// system.buckets.* backing collection is a system collection. It is created
// with the balancer stopped, so that nothing moves under the layout above.
const kinds = db.getSiblingDB('kindsdb');
insert(kinds.c, [{ _id: 1, a: 1 }, { _id: 2, a: 2 }]);
attempt('kindsdb view v', () => kinds.createView('v', 'c', [{ $match: { a: 1 } }]));
attempt('kindsdb timeseries ts', () => kinds.createCollection('ts', { timeseries: { timeField: 't', metaField: 'm' } }));
insert(kinds.ts, [{ t: new Date(), m: { id: 1 }, v: 1 }]);

print('loaded: c_sharded=' + lab.c_sharded.countDocuments({}) + ' c_unsharded=' + lab.c_unsharded.countDocuments({}));
printjson(db.getSiblingDB('config').shards.find({}, { _id: 1, host: 1, tags: 1 }).toArray());
const chunks = db.getSiblingDB('config').chunks.aggregate([
  // This collection alone: the cluster shards config.system.sessions on its own.
  { $match: { uuid: db.getSiblingDB('config').collections.findOne({ _id: 'labdb.c_sharded' }).uuid } },
  { $group: { _id: { shard: '$shard', jumbo: '$jumbo' }, n: { $sum: 1 } } },
]).toArray();
printjson(chunks);
// The integration tests expect this layout; a server that ended up
// elsewhere must stop the setup here rather than fail the tests later.
const perShard = {};
for (const c of chunks) perShard[c._id.shard] = (perShard[c._id.shard] || 0) + c.n;
if (perShard.sh1 !== 5 || perShard.sh2 !== 3) {
  throw new Error('labdb.c_sharded is spread as ' + JSON.stringify(perShard) + ', want 5 chunks on sh1 and 3 on sh2');
}
