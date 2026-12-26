CREATE TABLE IF NOT EXISTS experiments (
 org text NOT NULL, id text NOT NULL, revision bigint NOT NULL CHECK(revision>0), fenced boolean NOT NULL DEFAULT false,
 limit_tokens bigint NOT NULL CHECK(limit_tokens>=0), limit_micros bigint NOT NULL CHECK(limit_micros>=0),
 reserved_tokens bigint NOT NULL DEFAULT 0 CHECK(reserved_tokens>=0), reserved_micros bigint NOT NULL DEFAULT 0 CHECK(reserved_micros>=0),
 used_tokens bigint NOT NULL DEFAULT 0 CHECK(used_tokens>=0), used_micros bigint NOT NULL DEFAULT 0 CHECK(used_micros>=0),
 event_sequence bigint NOT NULL DEFAULT 0 CHECK(event_sequence>=0), cell_id text NOT NULL DEFAULT 'local', routing_generation bigint NOT NULL DEFAULT 1 CHECK(routing_generation>0),
 PRIMARY KEY(org,id), CHECK(reserved_tokens<=limit_tokens-used_tokens),CHECK(reserved_micros<=limit_micros-used_micros)
);
CREATE INDEX IF NOT EXISTS experiments_catalog ON experiments(org,id COLLATE "C");
CREATE TABLE IF NOT EXISTS commands (
 org text NOT NULL, run text NOT NULL, operation text NOT NULL, idempotency text NOT NULL,
 kind text NOT NULL CHECK(kind IN ('update','cancel','revoke')), expected bigint NOT NULL CHECK(expected>=0), payload bytea NOT NULL CHECK(octet_length(payload)<=65536),
 revision bigint NOT NULL CHECK(revision>0), state text NOT NULL CHECK(state IN ('accepted','applied','completed')),
 PRIMARY KEY(org,run,operation), UNIQUE(org,run,idempotency), FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
CREATE TABLE IF NOT EXISTS outbox (
 org text NOT NULL, run text NOT NULL, operation text NOT NULL, owner text NOT NULL DEFAULT '', generation bigint NOT NULL DEFAULT 0 CHECK(generation>=0),
 acquired_at timestamptz, ready_at timestamptz NOT NULL DEFAULT '-infinity',
 PRIMARY KEY(org,run,operation), FOREIGN KEY(org,run,operation) REFERENCES commands(org,run,operation)
);
CREATE INDEX IF NOT EXISTS outbox_ready ON outbox(ready_at,org,run,operation);
CREATE INDEX IF NOT EXISTS outbox_scope_ready ON outbox(org,run,ready_at,operation);
CREATE TABLE IF NOT EXISTS effects (
 org text NOT NULL, run text NOT NULL, operation text NOT NULL, expected bigint NOT NULL CHECK(expected>=0),
 maximum_tokens bigint NOT NULL CHECK(maximum_tokens>=0), maximum_micros bigint NOT NULL CHECK(maximum_micros>=0), payload bytea NOT NULL CHECK(octet_length(payload)<=65536),
 state text NOT NULL CHECK(state IN ('reserved','dispatched','unknown','succeeded','failed')), actual_tokens bigint NOT NULL DEFAULT 0 CHECK(actual_tokens>=0), actual_micros bigint NOT NULL DEFAULT 0 CHECK(actual_micros>=0),
 PRIMARY KEY(org,run,operation),FOREIGN KEY(org,run) REFERENCES experiments(org,id),CHECK(actual_tokens<=maximum_tokens),CHECK(actual_micros<=maximum_micros)
);
CREATE TABLE IF NOT EXISTS events (
 org text NOT NULL, run text NOT NULL, sequence bigint NOT NULL CHECK(sequence>0), kind text NOT NULL, operation text NOT NULL,
 PRIMARY KEY(org,run,sequence),FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
CREATE INDEX IF NOT EXISTS experiments_cell ON experiments(cell_id,routing_generation,org,id);
CREATE TABLE IF NOT EXISTS agent_states (
 org text NOT NULL, run text NOT NULL, agent text NOT NULL,
 program_digest text NOT NULL, program_version text NOT NULL,
 state bytea NOT NULL CHECK(octet_length(state)<=65536), state_version bigint NOT NULL DEFAULT 0 CHECK(state_version>=0),
 consumed_cursor bigint NOT NULL DEFAULT 0 CHECK(consumed_cursor>=0), activation_generation bigint NOT NULL DEFAULT 1 CHECK(activation_generation>0), cell_id text NOT NULL, routing_generation bigint NOT NULL CHECK(routing_generation>0),
 PRIMARY KEY(org,run,agent), FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
CREATE TABLE IF NOT EXISTS agent_decisions (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,decision text NOT NULL,
 input bytea NOT NULL CHECK(octet_length(input)<=262144),output bytea NOT NULL CHECK(octet_length(output)<=131072),
 cursor bigint NOT NULL CHECK(cursor>=0),policy_revision bigint NOT NULL CHECK(policy_revision>0),
 PRIMARY KEY(org,run,agent,decision), UNIQUE(org,run,agent,cursor),
 FOREIGN KEY(org,run,agent) REFERENCES agent_states(org,run,agent)
);
CREATE TABLE IF NOT EXISTS proposed_actions (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,decision text NOT NULL,action text NOT NULL,
 action_index integer NOT NULL CHECK(action_index>=0 AND action_index<32),payload bytea NOT NULL CHECK(octet_length(payload)<=131072),
 state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','delivered','fenced')),
 PRIMARY KEY(org,run,agent,action),UNIQUE(org,run,agent,decision,action_index),
 FOREIGN KEY(org,run,agent,decision) REFERENCES agent_decisions(org,run,agent,decision)
);
CREATE INDEX IF NOT EXISTS proposed_actions_pending ON proposed_actions(state,org,run,agent,decision,action_index);

-- DB-local scripted execution profile. Immutable per-agent limits imply finite
-- aggregate bounds without a run-wide write counter on each message or step.
ALTER TABLE experiments ADD COLUMN IF NOT EXISTS execution_limits bytea;
ALTER TABLE experiments ADD COLUMN IF NOT EXISTS registered_agents bigint NOT NULL DEFAULT 0;
ALTER TABLE experiments ADD COLUMN IF NOT EXISTS execution_created_at timestamptz NOT NULL DEFAULT clock_timestamp();
ALTER TABLE agent_states ADD COLUMN IF NOT EXISTS program bytea;
ALTER TABLE agent_states ADD COLUMN IF NOT EXISTS next_sequence bigint NOT NULL DEFAULT 0;
ALTER TABLE agent_states ADD COLUMN IF NOT EXISTS active_generation bigint;
ALTER TABLE agent_states ADD COLUMN IF NOT EXISTS activation_counter bigint NOT NULL DEFAULT 0;
ALTER TABLE agent_states ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'idle';
ALTER TABLE agent_states ADD COLUMN IF NOT EXISTS reason text NOT NULL DEFAULT '';
ALTER TABLE agent_states ADD COLUMN IF NOT EXISTS artifact_bytes bigint NOT NULL DEFAULT 0;
ALTER TABLE proposed_actions DROP CONSTRAINT IF EXISTS proposed_actions_state_check;
ALTER TABLE proposed_actions ADD CONSTRAINT proposed_actions_state_check CHECK(state IN ('pending','delivered','fenced','failed'));
ALTER TABLE proposed_actions ADD COLUMN IF NOT EXISTS reason text NOT NULL DEFAULT '';
CREATE TABLE IF NOT EXISTS execution_registrations (
 org text NOT NULL,run text NOT NULL,operation text NOT NULL,idempotency text NOT NULL,request bytea NOT NULL,receipt bytea NOT NULL,
 PRIMARY KEY(org,run,operation),UNIQUE(org,run,idempotency),FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
CREATE TABLE IF NOT EXISTS agent_inbox (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,event text NOT NULL,sequence bigint NOT NULL CHECK(sequence>=0),request bytea NOT NULL,receipt bytea NOT NULL,
 PRIMARY KEY(org,run,agent,event), UNIQUE(org,run,agent,sequence),FOREIGN KEY(org,run,agent) REFERENCES agent_states(org,run,agent)
);
CREATE TABLE IF NOT EXISTS agent_activations (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,generation bigint NOT NULL CHECK(generation>0),intent bytea NOT NULL,
 state text NOT NULL CHECK(state IN ('pending','active','closed','blocked')),reason text NOT NULL DEFAULT '',
 cell_id text NOT NULL,routing_generation bigint NOT NULL,check_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(org,run,agent,generation), FOREIGN KEY(org,run,agent) REFERENCES agent_states(org,run,agent)
);
CREATE INDEX IF NOT EXISTS agent_activations_check ON agent_activations(cell_id,routing_generation,check_at) WHERE state IN ('pending','active');
CREATE INDEX IF NOT EXISTS agent_activations_blocked_retry ON agent_activations(cell_id,routing_generation,check_at) WHERE state='blocked' AND reason='progression_failed' AND check_at<'infinity';
CREATE TABLE IF NOT EXISTS agent_wakeups (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,activation bigint NOT NULL,owner text NOT NULL DEFAULT '',claim_generation bigint NOT NULL DEFAULT 0,
 ready_at timestamptz NOT NULL DEFAULT '-infinity',cell_id text NOT NULL,routing_generation bigint NOT NULL,
 PRIMARY KEY(org,run,agent,activation), FOREIGN KEY(org,run,agent,activation) REFERENCES agent_activations(org,run,agent,generation)
);
CREATE INDEX IF NOT EXISTS agent_wakeups_ready ON agent_wakeups(cell_id,routing_generation,ready_at);
CREATE TABLE IF NOT EXISTS execution_artifacts (
 org text NOT NULL,run text NOT NULL,artifact text NOT NULL,agent text NOT NULL,action text NOT NULL,digest text NOT NULL,size bigint NOT NULL CHECK(size>=0 AND size<=65536),media_type text NOT NULL,content bytea NOT NULL CHECK(octet_length(content)<=65536),
 PRIMARY KEY(org,run,artifact), UNIQUE(org,run,agent,action),FOREIGN KEY(org,run,agent,action) REFERENCES proposed_actions(org,run,agent,action)
);
CREATE TABLE IF NOT EXISTS execution_retries (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,operation text NOT NULL,idempotency text NOT NULL,request bytea NOT NULL,receipt bytea NOT NULL,
 PRIMARY KEY(org,run,agent,operation),UNIQUE(org,run,agent,idempotency),FOREIGN KEY(org,run,agent) REFERENCES agent_states(org,run,agent)
);

-- Live policy: creation ceiling never changes; retained commands are immutable deltas.
ALTER TABLE experiments ADD COLUMN IF NOT EXISTS paused boolean NOT NULL DEFAULT false;
ALTER TABLE experiments ADD COLUMN IF NOT EXISTS execution_ceiling bytea;
-- NULL legacy limits meant these v1 defaults. Materialize that historical value
-- before freezing the ceiling, rather than letting a later live reduction become
-- the apparent creation ceiling on a subsequent migration. Keep this literal
-- frozen even if defaults for newly created runs change in a future version.
UPDATE experiments SET execution_limits=convert_to('{"version":1,"max_agents":32,"per_agent_steps":128,"per_agent_pending_events":32,"per_agent_artifact_bytes":1048576,"max_actions_per_step":8,"max_program_bytes":32768,"max_event_bytes":16384,"max_state_bytes":16384,"max_action_bytes":65536,"duration_seconds":600}', 'UTF8') WHERE execution_limits IS NULL;
UPDATE experiments SET execution_ceiling=execution_limits WHERE execution_ceiling IS NULL;
ALTER TABLE commands ADD COLUMN IF NOT EXISTS policy_effect text NOT NULL DEFAULT 'legacy/no-policy-effect';
ALTER TABLE agent_states ADD COLUMN IF NOT EXISTS action_policy jsonb NOT NULL DEFAULT '{"role":"worker","disabled":false,"recipients":null}';
ALTER TABLE agent_states ADD COLUMN IF NOT EXISTS observed_revision bigint NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS agent_step_grants (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,decision text NOT NULL,
 limits bytea NOT NULL,deadline timestamptz NOT NULL,
 PRIMARY KEY(org,run,agent,decision), FOREIGN KEY(org,run,agent) REFERENCES agent_states(org,run,agent)
);

-- Operator configured immutable catalog. No addresses or credentials exposed.
CREATE TABLE IF NOT EXISTS execution_pools (
 pool text PRIMARY KEY, configuration bytea NOT NULL
);
CREATE TABLE IF NOT EXISTS runtime_attempts (
 org text NOT NULL, run text NOT NULL, agent text NOT NULL,
 decision text NOT NULL, cursor bigint NOT NULL, attempt text NOT NULL UNIQUE,
 input bytea NOT NULL, placement bytea NOT NULL,
 state text NOT NULL DEFAULT 'intent', object bytea, result bytea,
 cleanup text NOT NULL DEFAULT 'pending', reason text NOT NULL DEFAULT '',
 PRIMARY KEY(org,run,agent,decision), UNIQUE(org,run,agent,cursor),
 FOREIGN KEY(org,run,agent) REFERENCES agent_states(org,run,agent)
);
ALTER TABLE agent_states ADD COLUMN IF NOT EXISTS gateway_uses bigint NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS gateway_attempts (
 org text NOT NULL, run text NOT NULL, agent text NOT NULL, action text NOT NULL,
 request bytea NOT NULL, result bytea, state text NOT NULL DEFAULT 'reserved',
 PRIMARY KEY(org,run,agent,action),
 FOREIGN KEY(org,run,agent) REFERENCES agent_states(org,run,agent)
);
CREATE TABLE IF NOT EXISTS execution_gateway_targets (
 target text PRIMARY KEY, configuration bytea NOT NULL
);
ALTER TABLE runtime_attempts ADD COLUMN IF NOT EXISTS cleanup_receipt bytea;

-- The removed S3 artifact store wrote this singleton. A database with a row is
-- refused: its artifact bytes are not in PostgreSQL. The publication rows of
-- that store stay as retained evidence.
CREATE TABLE IF NOT EXISTS artifact_storage_config (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton), configuration bytea NOT NULL
);
CREATE TABLE IF NOT EXISTS artifact_publications (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,action text NOT NULL,
 object_key text NOT NULL UNIQUE,version_id text NOT NULL DEFAULT '',
 digest text NOT NULL,size bigint NOT NULL CHECK(size>=0 AND size<=65536),
 content bytea NOT NULL CHECK(octet_length(content)<=65536),
 activation bytea NOT NULL,proposal_digest text NOT NULL,
 state text NOT NULL DEFAULT 'reserved' CHECK(state IN ('reserved','dispatched','verified','published','quarantined','cleaned')),
 dispatched boolean NOT NULL DEFAULT false,put_resolved boolean NOT NULL DEFAULT false,
 held boolean NOT NULL DEFAULT true,attempts integer NOT NULL DEFAULT 0,
 next_at timestamptz NOT NULL DEFAULT now(),busy_until timestamptz NOT NULL DEFAULT '-infinity',
 PRIMARY KEY(org,run,agent,action),
 FOREIGN KEY(org,run,agent,action) REFERENCES proposed_actions(org,run,agent,action)
);
ALTER TABLE execution_artifacts ADD COLUMN IF NOT EXISTS object_key text NOT NULL DEFAULT '';
ALTER TABLE execution_artifacts ADD COLUMN IF NOT EXISTS version_id text NOT NULL DEFAULT '';

-- Run identities are permanent. Retention removes content, never this authority.
ALTER TABLE experiments ADD COLUMN IF NOT EXISTS retention_phase text NOT NULL DEFAULT 'open';
ALTER TABLE commands DROP CONSTRAINT IF EXISTS commands_kind_check;
ALTER TABLE commands ADD CONSTRAINT commands_kind_check CHECK(kind IN ('update','cancel','revoke','close_for_retention','pin_evidence'));
CREATE TABLE IF NOT EXISTS retention_config (
 singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
 tenant_identities bigint NOT NULL, tenant_pins bigint NOT NULL, tenant_pin_bytes bigint NOT NULL
);
INSERT INTO retention_config VALUES(true,100000,100,1099511627776) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS retention_tenants (
 org text PRIMARY KEY, identities bigint NOT NULL DEFAULT 0,
 pins bigint NOT NULL DEFAULT 0 CHECK(pins>=0), pin_bytes bigint NOT NULL DEFAULT 0 CHECK(pin_bytes>=0)
);
CREATE TABLE IF NOT EXISTS run_retention (
 org text NOT NULL,run text NOT NULL,close_operation text NOT NULL,
 closed_at timestamptz,expires_at timestamptz,
 pin_state text NOT NULL DEFAULT 'none',pin_reason text NOT NULL DEFAULT '',pin_operation text NOT NULL DEFAULT '',
 replay_reason text NOT NULL DEFAULT 'checking',checked_at timestamptz,
 charge bigint NOT NULL DEFAULT 4096, table_index integer NOT NULL DEFAULT 0,cursor text[] NOT NULL DEFAULT '{}',
 verify_table integer NOT NULL DEFAULT 0,verify_cursor text[] NOT NULL DEFAULT '{}',
 next_at timestamptz NOT NULL DEFAULT '-infinity',busy_until timestamptz NOT NULL DEFAULT '-infinity',
 generation bigint NOT NULL DEFAULT 0,attempts integer NOT NULL DEFAULT 0,
 PRIMARY KEY(org,run), FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
-- One-time migration arms existing closed deadlines, without rearming a
-- consumed expiry wakeup on subsequent migrations/restarts.
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid='run_retention'::regclass AND attname='expiry_pending' AND NOT attisdropped) THEN
  ALTER TABLE run_retention ADD COLUMN expiry_pending boolean NOT NULL DEFAULT false;
  UPDATE run_retention r SET expiry_pending=true FROM experiments e WHERE e.org=r.org AND e.id=r.run AND e.retention_phase='closed';
 END IF;
END $$;
UPDATE run_retention SET next_at='infinity' WHERE attempts>=16 AND next_at!='infinity';
DROP INDEX IF EXISTS retention_due;
CREATE INDEX IF NOT EXISTS retention_active_due ON run_retention(next_at,org,run) WHERE attempts<16;
CREATE INDEX IF NOT EXISTS retention_expiry_due ON run_retention(expires_at,org,run) WHERE expiry_pending;
CREATE TABLE IF NOT EXISTS retention_manifest (
 org text NOT NULL,run text NOT NULL,table_index integer NOT NULL,row_key text[] NOT NULL,digest text NOT NULL,
 PRIMARY KEY(org,run,table_index,row_key),FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
-- The version ownership row survives action/decision payload removal.
ALTER TABLE artifact_publications DROP CONSTRAINT IF EXISTS artifact_publications_org_run_agent_action_fkey;
DO $$ BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid='artifact_publications'::regclass AND conname='artifact_publications_run_fkey') THEN
 ALTER TABLE artifact_publications ADD CONSTRAINT artifact_publications_run_fkey FOREIGN KEY(org,run) REFERENCES experiments(org,id);
 END IF;
END $$;
ALTER TABLE artifact_publications ADD COLUMN IF NOT EXISTS staged boolean NOT NULL DEFAULT true;
ALTER TABLE artifact_publications ADD COLUMN IF NOT EXISTS cleanup_generation bigint NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS retention_effect_block ON effects(org,run) WHERE state IN ('reserved','dispatched','unknown');
CREATE INDEX IF NOT EXISTS retention_runtime_block ON runtime_attempts(org,run) WHERE cleanup!='confirmed';
CREATE INDEX IF NOT EXISTS retention_gateway_block ON gateway_attempts(org,run) WHERE state!='result' OR result IS NULL;
CREATE INDEX IF NOT EXISTS commands_revision ON commands(org,run,revision);
CREATE INDEX IF NOT EXISTS retention_action_block ON proposed_actions(org,run) WHERE state='pending';
CREATE INDEX IF NOT EXISTS retention_agent_block ON agent_states(org,run) WHERE active_generation IS NOT NULL;
CREATE INDEX IF NOT EXISTS retention_command_block ON commands(org,run) WHERE state!='completed' AND kind NOT IN ('close_for_retention','pin_evidence');
CREATE INDEX IF NOT EXISTS retention_activation_block ON agent_activations(org,run) WHERE state IN ('pending','active');
CREATE INDEX IF NOT EXISTS retention_publication_block ON artifact_publications(org,run) WHERE state NOT IN ('published','cleaned');

-- Derived bounded cleanup scheduling only; authority remains runtime_attempts.
-- No covered evidence row shape changes. Cascades when retained parent expires.
CREATE TABLE IF NOT EXISTS runtime_cleanup_schedule (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,decision text NOT NULL,
 attempts integer NOT NULL DEFAULT 0,next_at timestamptz NOT NULL,
 PRIMARY KEY(org,run,agent,decision),
 FOREIGN KEY(org,run,agent,decision) REFERENCES runtime_attempts(org,run,agent,decision) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS runtime_cleanup_due ON runtime_cleanup_schedule(next_at) WHERE attempts<16;

CREATE TABLE IF NOT EXISTS admission_configuration (singleton boolean PRIMARY KEY CHECK(singleton), max_agents bigint NOT NULL CHECK(max_agents BETWEEN 1 AND 10000));

-- Version progress as well as successful verification. Every pre-versioned
-- cursor may have skipped the decision-byte check, regardless of its reason.
-- Only mutable authority changes; no retained evidence row or manifest changes.
ALTER TABLE run_retention ADD COLUMN IF NOT EXISTS verification_version integer NOT NULL DEFAULT 0;
UPDATE run_retention r SET verification_version=1,verify_table=0,verify_cursor='{}',
 generation=generation+1,busy_until='-infinity',
 replay_reason=CASE WHEN e.retention_phase='closed' THEN 'checking' ELSE r.replay_reason END,
 checked_at=CASE WHEN e.retention_phase='closed' THEN NULL ELSE r.checked_at END,
 next_at=CASE WHEN e.retention_phase='closed' THEN clock_timestamp() ELSE r.next_at END,
 attempts=CASE WHEN e.retention_phase='closed' THEN 0 ELSE r.attempts END
 FROM experiments e WHERE e.org=r.org AND e.id=r.run AND r.verification_version=0;
-- New closures start current. Repeated migration neither resets their cursor
-- nor rearms their exhausted retries; old claims lost their generation above.
ALTER TABLE run_retention ALTER COLUMN verification_version SET DEFAULT 1;

-- Private model integration ledger. No old manifest-covered row changes.
CREATE TABLE IF NOT EXISTS model_run_usage (
 org text NOT NULL, run text NOT NULL, limits bytea NOT NULL,
 calls bigint NOT NULL DEFAULT 0, held_input bigint NOT NULL DEFAULT 0,
 held_output bigint NOT NULL DEFAULT 0, used_input bigint NOT NULL DEFAULT 0,
 used_output bigint NOT NULL DEFAULT 0, held_micros bigint NOT NULL DEFAULT 0,
 used_micros bigint NOT NULL DEFAULT 0,
 PRIMARY KEY(org,run), FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
CREATE TABLE IF NOT EXISTS model_operations (
 org text NOT NULL, run text NOT NULL, operation text NOT NULL,
 request bytea NOT NULL, config_digest text NOT NULL,
 configuration bytea NOT NULL CHECK(octet_length(configuration)>0 AND octet_length(configuration)<=16384),
 state text NOT NULL CHECK(state IN ('counting','dispatched','terminal')),
 provider_id text NOT NULL DEFAULT '', count_allowance bigint NOT NULL,
 input_reserved bigint NOT NULL DEFAULT 0, output_reserved bigint NOT NULL DEFAULT 0,
 money_reserved bigint NOT NULL DEFAULT 0, terminal bytea,
 PRIMARY KEY(org,run,operation), FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
CREATE TABLE IF NOT EXISTS model_reconcile_schedule (
 org text NOT NULL,run text NOT NULL,operation text NOT NULL,
 attempts int NOT NULL DEFAULT 0 CHECK(attempts>=0 AND attempts<=16),
 next_at timestamptz NOT NULL, PRIMARY KEY(org,run,operation),
 FOREIGN KEY(org,run,operation) REFERENCES model_operations(org,run,operation) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS model_reconcile_due ON model_reconcile_schedule(next_at) WHERE attempts<16;
CREATE INDEX IF NOT EXISTS model_retention_block ON model_operations(org,run) WHERE state!='terminal';

-- Inputs have genuine authenticated provenance, never a synthetic producer.
CREATE TABLE IF NOT EXISTS input_ingests (
 org text NOT NULL,run text NOT NULL,operation text NOT NULL,idempotency text NOT NULL,
 artifact text NOT NULL,uploader text NOT NULL,request bytea NOT NULL CHECK(octet_length(request)<=131072),receipt bytea NOT NULL CHECK(octet_length(receipt)<=2048),
 digest text NOT NULL,size bigint NOT NULL CHECK(size BETWEEN 0 AND 65536),media_type text NOT NULL,
 object_key text NOT NULL DEFAULT '',version_id text NOT NULL DEFAULT '',
 state text NOT NULL CHECK(state IN ('reserved','dispatched','verified','ready','quarantined','cleaned')),
 staged boolean NOT NULL DEFAULT true,held boolean NOT NULL DEFAULT false,
 attempts integer NOT NULL DEFAULT 0,next_at timestamptz NOT NULL DEFAULT now(),busy_until timestamptz NOT NULL DEFAULT '-infinity',
 PRIMARY KEY(org,run,operation),UNIQUE(org,run,idempotency),UNIQUE(org,run,artifact),
 FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
CREATE TABLE IF NOT EXISTS input_artifacts (
 org text NOT NULL,run text NOT NULL,artifact text NOT NULL,operation text NOT NULL,
 uploader text NOT NULL,digest text NOT NULL,size bigint NOT NULL,media_type text NOT NULL,
 content bytea NOT NULL,object_key text NOT NULL DEFAULT '',version_id text NOT NULL DEFAULT '',
 PRIMARY KEY(org,run,artifact),FOREIGN KEY(org,run,operation) REFERENCES input_ingests(org,run,operation)
);
CREATE TABLE IF NOT EXISTS artifact_quota_lock(singleton boolean PRIMARY KEY CHECK(singleton));
ALTER TABLE artifact_quota_lock ADD COLUMN IF NOT EXISTS limits bytea;
INSERT INTO artifact_quota_lock(singleton) VALUES(true) ON CONFLICT DO NOTHING;
-- No agent/action FK: old evidence indices must remain child-first on expiry.
CREATE TABLE IF NOT EXISTS artifact_read_grants (
 org text NOT NULL,run text NOT NULL,operation text NOT NULL,idempotency text NOT NULL,
 sequence bigserial NOT NULL,agent text NOT NULL,artifact text NOT NULL,
 ref bytea NOT NULL,allow boolean NOT NULL,actor text NOT NULL,request bytea NOT NULL,
 receipt bytea NOT NULL,PRIMARY KEY(org,run,operation),UNIQUE(org,run,idempotency),
 FOREIGN KEY(org,run) REFERENCES experiments(org,id),
 CHECK(octet_length(request)<=4096),CHECK(octet_length(ref)<=1024)
);
CREATE INDEX IF NOT EXISTS artifact_read_grant_lookup ON artifact_read_grants(org,run,agent,artifact,sequence DESC);
-- Local output journals also reserve storage before publication. This append-only
-- ownership table avoids changing any manifest-covered output/decision row.
CREATE TABLE IF NOT EXISTS local_artifact_owners (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,action text NOT NULL,
 size bigint NOT NULL CHECK(size BETWEEN 0 AND 65536),
 PRIMARY KEY(org,run,agent,action),FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);

-- V2 extends private envelopes only; historical rows/column shapes are unchanged.
-- Bounds derive from runtimewire MaxJournalInputV2/MaxJournalOutputV2. V1 keeps
-- its original encoded ceilings even after migration.
ALTER TABLE agent_decisions DROP CONSTRAINT IF EXISTS agent_decisions_input_check;
ALTER TABLE agent_decisions ADD CONSTRAINT agent_decisions_input_check CHECK(
 octet_length(input)<=262144 OR (octet_length(input)<=263176 AND COALESCE(convert_from(input,'UTF8')::jsonb#>>'{Value,Input,Version}'='2',false)));
ALTER TABLE agent_decisions DROP CONSTRAINT IF EXISTS agent_decisions_output_check;
ALTER TABLE agent_decisions ADD CONSTRAINT agent_decisions_output_check CHECK(
 octet_length(output)<=131072 OR (octet_length(output)<=354652 AND COALESCE(convert_from(output,'UTF8')::jsonb#>>'{Value,Output,Version}'='2',false)));

-- Publication fact, event provenance, and terminal delivery disposition are
-- immutable evidence. Mutable delivery timing/retries live only in the schedule.
CREATE TABLE IF NOT EXISTS artifact_publication_receipts (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,action text NOT NULL,
 receipt bytea NOT NULL CHECK(octet_length(receipt)<=8192),
 PRIMARY KEY(org,run,agent,action),FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
CREATE TABLE IF NOT EXISTS artifact_event_origins (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,event text NOT NULL,action text NOT NULL,
 PRIMARY KEY(org,run,agent,event),FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
CREATE TABLE IF NOT EXISTS artifact_publication_deliveries (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,action text NOT NULL,
 state text NOT NULL CHECK(state IN ('delivered','undeliverable')),reason text NOT NULL,
 PRIMARY KEY(org,run,agent,action),FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
CREATE TABLE IF NOT EXISTS artifact_receipt_schedule (
 org text NOT NULL,run text NOT NULL,agent text NOT NULL,action text NOT NULL,
 attempts integer NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 16),
 next_at timestamptz NOT NULL,deadline timestamptz NOT NULL,
 PRIMARY KEY(org,run,agent,action),
 FOREIGN KEY(org,run,agent,action) REFERENCES artifact_publication_receipts(org,run,agent,action) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS artifact_receipt_due ON artifact_receipt_schedule(next_at,org,run);

-- Immutable accepted queue contract. No backfill: absence denotes retained mixed queues.
-- Experiment FK permits append-only retention table order after historical commands.
CREATE TABLE IF NOT EXISTS command_scheduling (
 org text NOT NULL,run text NOT NULL,operation text NOT NULL,version integer NOT NULL CHECK(version=1),
 PRIMARY KEY(org,run,operation),FOREIGN KEY(org,run) REFERENCES experiments(org,id)
);
CREATE INDEX IF NOT EXISTS outbox_tenant_ready ON outbox(org,ready_at,run,operation);
CREATE INDEX IF NOT EXISTS wakeup_tenant_ready ON agent_wakeups(cell_id,routing_generation,org,ready_at);
-- Deployment configuration is not tenant evidence. Independent roles must bind
-- the same declared maxima, including legacy and combined overlap.
CREATE TABLE IF NOT EXISTS capacity_configuration (
 singleton boolean PRIMARY KEY CHECK(singleton),configuration bytea NOT NULL
);

-- Original native calibration grant: paired, bounded and immutable through all
-- policy revisions and restarts. Conflicting CREATE is never adoption.
ALTER TABLE experiments ADD COLUMN IF NOT EXISTS calibration_unit bytea;
ALTER TABLE experiments ADD COLUMN IF NOT EXISTS calibration_deadline timestamptz;
DO $$ BEGIN
 IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='experiments'::regclass AND conname='experiments_calibration_pair') THEN
 ALTER TABLE experiments ADD CONSTRAINT experiments_calibration_pair CHECK ((calibration_unit IS NULL AND calibration_deadline IS NULL) OR (calibration_unit IS NOT NULL AND calibration_deadline IS NOT NULL AND octet_length(calibration_unit) BETWEEN 1 AND 16384));
 END IF;
END $$;
CREATE OR REPLACE FUNCTION immutable_calibration_unit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
 IF NEW.calibration_unit IS DISTINCT FROM OLD.calibration_unit OR NEW.calibration_deadline IS DISTINCT FROM OLD.calibration_deadline THEN RAISE EXCEPTION 'original calibration unit is immutable'; END IF;
 RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS experiments_calibration_immutable ON experiments;
CREATE TRIGGER experiments_calibration_immutable BEFORE UPDATE OF calibration_unit,calibration_deadline ON experiments FOR EACH ROW EXECUTE FUNCTION immutable_calibration_unit();
