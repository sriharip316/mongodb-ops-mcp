-- The CMDB rows of the lab, for the topology in scripts/lab/lab.sh. __V__ is
-- the version without its dot (70, 80, 90). Loaded after the schema, the
-- audit table and the grants of deploy/cmdb.
--
-- Four deployments, one per thing the routing and the guardrails depend on:
--   lab-rs      a replica set on the staging tier
--   lab-sharded a sharded cluster on the prod tier
--   lab-solo    a standalone on the dev tier
--   lab-ghost   a standalone whose nodes cannot be reached at all
-- plus the rows a resolver must refuse: one inactive server and one whose
-- direct_uri breaks the contract of SPEC.md §2.3.

USE agent_cmdb;

INSERT INTO mongodb_deployments (name, env_tier, mode, mongos_uri) VALUES
  ('lab-rs',      'staging', 'replica_set', NULL),
  ('lab-sharded', 'prod',    'sharded',     'mongodb://lab-__V__-s-a:27017,lab-__V__-s-b:27017/?authSource=__AUTH_SOURCE__'),
  ('lab-solo',    'dev',     'standalone',  NULL),
  ('lab-ghost',   'dev',     'standalone',  NULL);

INSERT INTO mongodb_replica_sets (deployment_name, name, role, uri) VALUES
  ('lab-rs',      'rs0', 'data_rs',       'mongodb://lab-__V__-rs-a:27017,lab-__V__-rs-b:27017/?replicaSet=rs0&authSource=__AUTH_SOURCE__'),
  ('lab-sharded', 'cfg', 'config_server', 'mongodb://lab-__V__-cfg:27017/?replicaSet=cfg&authSource=__AUTH_SOURCE__'),
  ('lab-sharded', 'sh1', 'shard',         'mongodb://lab-__V__-sh1:27017,lab-__V__-sh1-b:27017/?replicaSet=sh1&authSource=__AUTH_SOURCE__'),
  ('lab-sharded', 'sh2', 'shard',         'mongodb://lab-__V__-sh2:27017,lab-__V__-sh2-b:27017/?replicaSet=sh2&authSource=__AUTH_SOURCE__');

INSERT INTO mongodb_servers (name, fqdn, port, deployment_name, rs_name, node_type, direct_uri, is_active) VALUES
  -- Replica set rs0.
  ('lab-__V__-rs-a',   'lab-__V__-rs-a',   27017, 'lab-rs',      'rs0',  'mongod',        'mongodb://lab-__V__-rs-a:27017/?directConnection=true&authSource=__AUTH_SOURCE__',   TRUE),
  ('lab-__V__-rs-b',   'lab-__V__-rs-b',   27017, 'lab-rs',      'rs0',  'mongod',        'mongodb://lab-__V__-rs-b:27017/?directConnection=true&authSource=__AUTH_SOURCE__',   TRUE),
  ('lab-__V__-rs-arb', 'lab-__V__-rs-arb', 27017, 'lab-rs',      'rs0',  'arbiter',       'mongodb://lab-__V__-rs-arb:27017/?directConnection=true&authSource=__AUTH_SOURCE__', TRUE),
  -- Sharded cluster: its mongos, its config server and the members of its shards.
  ('lab-__V__-s-a',    'lab-__V__-s-a',    27017, 'lab-sharded', NULL,   'mongos',        'mongodb://lab-__V__-s-a:27017/?directConnection=true&authSource=__AUTH_SOURCE__',    TRUE),
  ('lab-__V__-s-b',    'lab-__V__-s-b',    27017, 'lab-sharded', NULL,   'mongos',        'mongodb://lab-__V__-s-b:27017/?directConnection=true&authSource=__AUTH_SOURCE__',    TRUE),
  ('lab-__V__-cfg',    'lab-__V__-cfg',    27017, 'lab-sharded', 'cfg',  'config_server', 'mongodb://lab-__V__-cfg:27017/?directConnection=true&authSource=__AUTH_SOURCE__',    TRUE),
  ('lab-__V__-sh1',    'lab-__V__-sh1',    27017, 'lab-sharded', 'sh1',  'mongod',        'mongodb://lab-__V__-sh1:27017/?directConnection=true&authSource=__AUTH_SOURCE__',    TRUE),
  ('lab-__V__-sh1-b',  'lab-__V__-sh1-b',  27017, 'lab-sharded', 'sh1',  'mongod',        'mongodb://lab-__V__-sh1-b:27017/?directConnection=true&authSource=__AUTH_SOURCE__',  TRUE),
  ('lab-__V__-sh2',    'lab-__V__-sh2',    27017, 'lab-sharded', 'sh2',  'mongod',        'mongodb://lab-__V__-sh2:27017/?directConnection=true&authSource=__AUTH_SOURCE__',    TRUE),
  ('lab-__V__-sh2-b',  'lab-__V__-sh2-b',  27017, 'lab-sharded', 'sh2',  'mongod',        'mongodb://lab-__V__-sh2-b:27017/?directConnection=true&authSource=__AUTH_SOURCE__',  TRUE),
  -- Standalone.
  ('lab-__V__-solo',   'lab-__V__-solo',   27017, 'lab-solo',    NULL,   'mongod',        'mongodb://lab-__V__-solo:27017/?directConnection=true&authSource=__AUTH_SOURCE__', TRUE),
  -- Unreachable: a name that does not resolve, and a port nobody listens on.
  ('lab-__V__-ghost',  'lab-__V__-ghost',  27017, 'lab-ghost',   NULL,   'mongod',        'mongodb://lab-__V__-ghost:27017/?directConnection=true&authSource=__AUTH_SOURCE__', TRUE),
  ('lab-__V__-refused','lab-__V__-s-a',    27999, 'lab-ghost',   NULL,   'mongod',        'mongodb://lab-__V__-s-a:27999/?directConnection=true&authSource=__AUTH_SOURCE__',   TRUE),
  -- Refused by the resolver: an inactive server, and a URI with a misspelled
  -- option (directConnecton), which the driver would otherwise ignore.
  ('lab-__V__-retired','lab-__V__-rs-b',   27018, 'lab-rs',      'rs0',  'mongod',        'mongodb://lab-__V__-rs-b:27018/?directConnection=true&authSource=__AUTH_SOURCE__', FALSE),
  ('lab-__V__-broken', 'lab-__V__-solo',   27018, 'lab-solo',    NULL,   'mongod',        'mongodb://lab-__V__-solo:27018/?directConnecton=true&authSource=__AUTH_SOURCE__', TRUE);
