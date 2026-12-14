// The second mongos registers in config.mongos through its own periodic
// ping; one authenticated command is enough to make it show up there.
db.getSiblingDB('admin').auth('svc_ai_ops_ro', process.env.LAB_PW);
sleep(1500);
print('mongos-b: ' + db.hello().msg);
