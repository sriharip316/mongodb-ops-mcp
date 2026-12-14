// Adds the arbiter to rs0. Run on rs0's primary after arbiter.js created the
// service account on the arbiter: once an arbiter is a member it cannot
// create a user, and it holds the users created on it alone. The script
// leaves with code 3 when it is not on the primary. Idempotent.
const V = process.env.LAB_VER.replace(/\./g, '');
const host = `lab-${V}-rs-arb:27017`;

if (!db.hello().isWritablePrimary) {
  print('the primary is ' + db.hello().primary);
  quit(3);
}
const admin = db.getSiblingDB('admin');
admin.auth('root', process.env.LAB_PW);
if (rs.status().members.some((m) => m.name === host)) {
  print('arbiter ' + host + ' is already a member');
} else {
  try {
    printjson(rs.addArb(host));
  } catch (e) {
    print('addArb: ' + (e.codeName || e.code || '') + ' ' + String(e.message).slice(0, 120));
  }
}
let tries = 0;
while (tries++ < 60) {
  const member = rs.status().members.find((m) => m.name === host);
  if (member && member.health === 1 && member.stateStr === 'ARBITER') break;
  sleep(500);
}
print(rs.status().members.map((m) => `${m.name} ${m.stateStr}`).join(', '));
