#!/usr/bin/env bash
set -euo pipefail

echo "Waiting for MongoDB services to start..."
for host in config-server:27019 shard1-server:27018 shard2-server:27018; do
  until mongosh --host "${host}" --quiet --eval "db.adminCommand('ping').ok" >/dev/null 2>&1; do
    sleep 2
  done
done

echo "Initializing Config Server Replica Set..."
mongosh --host config-server:27019 --quiet --eval '
  try {
    rs.status();
  } catch (e) {
    rs.initiate({
      _id: "configReplSet",
      configsvr: true,
      members: [{ _id: 0, host: "config-server:27019" }]
    });
  }
'

echo "Initializing Shard 1 Replica Set..."
mongosh --host shard1-server:27018 --quiet --eval '
  try {
    rs.status();
  } catch (e) {
    rs.initiate({
      _id: "shard1ReplSet",
      members: [{ _id: 0, host: "shard1-server:27018" }]
    });
  }
'

echo "Initializing Shard 2 Replica Set..."
mongosh --host shard2-server:27018 --quiet --eval '
  try {
    rs.status();
  } catch (e) {
    rs.initiate({
      _id: "shard2ReplSet",
      members: [{ _id: 0, host: "shard2-server:27018" }]
    });
  }
'

echo "Waiting for mongos to be ready..."
until mongosh --host mongos:27017 --quiet --eval "db.adminCommand('ping').ok" >/dev/null 2>&1; do
  sleep 2
done

echo "Adding shards to the cluster..."
mongosh --host mongos:27017 --quiet --eval '
  const existing = db.adminCommand({ listShards: 1 }).shards.map(s => s._id);
  if (!existing.includes("shard1ReplSet")) {
    sh.addShard("shard1ReplSet/shard1-server:27018");
  }
  if (!existing.includes("shard2ReplSet")) {
    sh.addShard("shard2ReplSet/shard2-server:27018");
  }
'

echo "MongoDB Sharded Cluster setup completed!"
