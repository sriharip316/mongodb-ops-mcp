// The standalone deployment: the first user over the localhost exception,
// the service account, and the same data as rs0. Run on lab-<V>-solo.
// Idempotent.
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

attempt('createUser root', () => admin.createUser({ user: 'root', pwd: PW, roles: ['root'] }));
admin.auth('root', PW);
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
let batch = [];
for (let k = 0; k < 20000; k++) {
  batch.push({ _id: k, a: k % 500, b: k % 97, c: 'v' + (k % 7), txt: 'padding-' + k });
  if (batch.length === 5000) {
    insert(lab.c, batch);
    batch = [];
  }
}
attempt('index a', () => lab.c.createIndex({ a: 1 }));
lab.c.find({ a: { $gt: 100 } }).itcount();
print('standalone loaded: ' + lab.c.countDocuments({}));

// kindsdb holds one collection of each kind list_collections reports a type
// for: a plain collection, a view, and a time-series collection, whose
// system.buckets.* backing collection is a system collection.
const kinds = db.getSiblingDB('kindsdb');
insert(kinds.c, [{ _id: 1, a: 1 }, { _id: 2, a: 2 }]);
attempt('kindsdb view v', () => kinds.createView('v', 'c', [{ $match: { a: 1 } }]));
attempt('kindsdb timeseries ts', () => kinds.createCollection('ts', { timeseries: { timeField: 't', metaField: 'm' } }));
insert(kinds.ts, [{ t: new Date(), m: { id: 1 }, v: 1 }]);
