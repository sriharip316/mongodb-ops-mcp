// Initiates the single-node config-server replica set. Run on lab-<V>-cfg
// over the localhost interface, before the mongos nodes are set up.
// Idempotent.
try {
  printjson(rs.initiate({ _id: 'cfg', configsvr: true, members: [{ _id: 0, host: `lab-${process.env.LAB_VER.replace(/\./g, '')}-cfg:27017` }] }));
} catch (e) {
  print('rs.initiate cfg: ' + (e.codeName || e.message));
}
let tries = 0;
// Elections are slower under load: allow 120 s.
while (!db.hello().isWritablePrimary && tries++ < 240) sleep(500);
if (!db.hello().isWritablePrimary) throw new Error('cfg has no primary after 120 s');
print('cfg primary after tries=' + tries);
