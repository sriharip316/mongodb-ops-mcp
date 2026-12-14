// Initiates a shard (one electable member and one that only holds a copy, so
// that a strict secondary read preference has a node to go to), then creates
// the service account on the shard itself: a user created through mongos is
// not stored on the shard's members.
// Run on lab-<V>-sh1 / lab-<V>-sh2 over the localhost interface, with SHARD
// set by the caller's --eval preamble. Idempotent.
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

attempt(`rs.initiate ${SHARD}`, () => rs.initiate({
  _id: SHARD,
  members: [
    { _id: 0, host: `lab-${V}-${SHARD}:27017` },
    // Without a vote the electable member alone holds a majority.
    { _id: 1, host: `lab-${V}-${SHARD}-b:27017`, votes: 0, priority: 0 },
  ],
}));
let tries = 0;
while (!db.hello().isWritablePrimary && tries++ < 240) sleep(500);
if (!db.hello().isWritablePrimary) throw new Error(`${SHARD} has no primary after 120 s`);
print(`${SHARD} primary after tries=${tries}`);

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
