// Initiates replica set rs0 with two data members, loads the data the tools
// are exercised on, and creates the service account. The arbiter joins later
// (addarb.js). Run on lab-<V>-rs-a over the localhost interface: when the
// election after rs.initiate makes the other member the primary, the script
// leaves with code 3 and lab.sh runs it there. Idempotent.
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
// A repeated load hits duplicate keys; only those are tolerated.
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

attempt('rs.initiate', () => rs.initiate({
  _id: 'rs0',
  members: [
    { _id: 0, host: `lab-${V}-rs-a:27017` },
    { _id: 1, host: `lab-${V}-rs-b:27017` },
  ],
}));
// The election after rs.initiate may make either member the primary, and
// users and data are written on the primary: lab.sh runs this script there.
// This node is not the primary once hello names another member. Naming
// itself is not enough: for a moment after the election a node reports
// itself as primary and still answers isWritablePrimary false.
let tries = 0;
let hello = db.hello();
const elsewhere = () => hello.primary && hello.primary !== hello.me;
while (!(hello.isWritablePrimary || elsewhere()) && tries++ < 240) {
  sleep(500);
  hello = db.hello();
}
if (!hello.isWritablePrimary) {
  if (!elsewhere()) throw new Error('rs0 has no primary after 120 s');
  print('rs0 primary after tries=' + tries + ': ' + hello.primary);
  quit(3);
}
print('rs0 primary after tries=' + tries);

// The first user ends the localhost exception; everything after is authenticated.
attempt('createUser root', () => admin.createUser({ user: 'root', pwd: PW, roles: ['root'] }));
admin.auth('root', PW);
// An arbiter counts towards majority without holding a copy of the data:
// pin the write concern before it joins.
attempt('setDefaultRWConcern', () => admin.runCommand({ setDefaultRWConcern: 1, defaultWriteConcern: { w: 1 } }));

const lab = db.getSiblingDB('labdb');
let batch = [];
for (let k = 0; k < 20000; k++) {
  batch.push({ _id: k, a: k % 500, b: k % 97, c: 'v' + (k % 7), txt: 'padding-' + k });
  if (batch.length === 5000) {
    insert(lab.c, batch);
    batch = [];
  }
}
attempt('index a', () => lab.c.createIndex({ a: 1 }));
attempt('index b,c', () => lab.c.createIndex({ b: 1, c: 1 })); // left unused
lab.c.find({ a: 5 }).itcount(); // give a_1 some usage
print('rs0 loaded: ' + lab.c.countDocuments({}));

// kindsdb holds one collection of each kind list_collections reports a type
// for: a plain collection, a view, and a time-series collection, whose
// system.buckets.* backing collection is a system collection.
const kinds = db.getSiblingDB('kindsdb');
insert(kinds.c, [{ _id: 1, a: 1 }, { _id: 2, a: 2 }]);
attempt('kindsdb view v', () => kinds.createView('v', 'c', [{ $match: { a: 1 } }]));
attempt('kindsdb timeseries ts', () => kinds.createCollection('ts', { timeseries: { timeField: 't', metaField: 'm' } }));
insert(kinds.ts, [{ t: new Date(), m: { id: 1 }, v: 1 }]);

// The account of SPEC.md §4.1: clusterMonitor, plus find on labdb for explain.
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

print(rs.status().members.map((m) => `${m.name} ${m.stateStr}`).join(', '));
