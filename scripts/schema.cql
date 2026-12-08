-- Full replication of data on all three nodes (Replication factor 3)
-- Uses SimpleStrategy replication, which is suitable for a setup with one datacenter
CREATE KEYSPACE IF NOT EXISTS lab
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};

-- Table used for speed tests (latency / throughput)
CREATE TABLE IF NOT EXISTS lab.kv (
  id int PRIMARY KEY,
  version bigint,
  payload text
);

-- Table used for stale reads tests
CREATE TABLE IF NOT EXISTS lab.stale (
  id int PRIMARY KEY,
  version bigint
);
