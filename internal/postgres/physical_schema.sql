CREATE TABLE IF NOT EXISTS physical_configuration (
 singleton boolean PRIMARY KEY CHECK(singleton), configuration bytea NOT NULL
);
CREATE TABLE IF NOT EXISTS inbox_acceptance (
 org text NOT NULL, run text NOT NULL, agent text NOT NULL, sequence bigint NOT NULL,
 accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(), deadline timestamptz NOT NULL,
 PRIMARY KEY(org,run,agent,sequence)
);
CREATE TABLE IF NOT EXISTS recovery_authority (
 singleton boolean PRIMARY KEY CHECK(singleton), epoch bigint NOT NULL CHECK(epoch>0)
);
INSERT INTO recovery_authority(singleton,epoch) VALUES(true,1) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS slim_schema (
 singleton boolean PRIMARY KEY CHECK(singleton)
);
ALTER TABLE runtime_attempts ADD COLUMN IF NOT EXISTS released boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS runtime_slots ON runtime_attempts(org) WHERE NOT released;
-- The idle pods of the runtime pools with start "pool". Each row holds a slot of the plane pod limit.
-- A claim deletes the row in the admission transaction of its attempt. A confirmed cleanup also deletes the row.
-- namespace is the admission namespace of the recovery authority at the insert. reason is the last error of the row.
CREATE TABLE IF NOT EXISTS pool_pods (
 id text PRIMARY KEY, pool text NOT NULL, placement bytea NOT NULL, object bytea,
 state text NOT NULL DEFAULT 'creating' CHECK(state IN ('creating','ready','retiring')),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 namespace text NOT NULL DEFAULT '', reason text NOT NULL DEFAULT ''
);
-- The refill of a pool pauses until after when failures (pods in a row that did not get ready) reaches 3.
CREATE TABLE IF NOT EXISTS pool_refill (
 pool text PRIMARY KEY, failures int NOT NULL DEFAULT 0, reason text NOT NULL DEFAULT '', after timestamptz
);
-- The warm pod of an agent of a run (a pool with start "warm"). The attempt decision holds the pod and its slot.
-- The next step of the agent can take the pod until until. A claim deletes the row in its admission transaction.
-- The first cleanup pass of the holder deletes the row before a request to the cluster.
CREATE TABLE IF NOT EXISTS warm_pods (
 org text NOT NULL, run text NOT NULL, agent text NOT NULL, pool text NOT NULL, pod text NOT NULL,
 decision text NOT NULL, until timestamptz NOT NULL, PRIMARY KEY(org,run,agent)
);
