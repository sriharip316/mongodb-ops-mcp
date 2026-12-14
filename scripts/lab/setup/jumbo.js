// Flags one chunk of the sharded collection as jumbo on the config server's
// own copy of config.chunks. A real jumbo chunk needs a document too large to
// split and a balancer round to notice it; the flag is what the chunk
// distribution tool reads, so the lab sets it where that tool reads it.
// Run on lab-<V>-cfg after mongos.js, and again right before the integration
// tests, because the balancer may clear the flag on a chunk it can split.
// Idempotent: it flags a chunk only while none is flagged.
const root = db.getSiblingDB('admin');
root.auth('root', process.env.LAB_PW);
const config = db.getSiblingDB('config');
const coll = config.collections.findOne({ _id: 'labdb.c_sharded' });
if (!coll) throw new Error('labdb.c_sharded is not in config.collections');
const flagged = config.chunks.countDocuments({ uuid: coll.uuid, jumbo: true });
if (flagged > 0) {
  print(flagged + ' chunk(s) already flagged jumbo');
} else {
  const chunk = config.chunks.find({ uuid: coll.uuid, shard: 'sh1', jumbo: { $ne: true } }).sort({ min: 1 }).limit(1).next();
  if (chunk) config.chunks.updateOne({ _id: chunk._id }, { $set: { jumbo: true } });
}
printjson(config.chunks.aggregate([
  { $match: { uuid: coll.uuid } },
  { $group: { _id: { shard: '$shard', jumbo: '$jumbo' }, n: { $sum: 1 } } },
]).toArray());
