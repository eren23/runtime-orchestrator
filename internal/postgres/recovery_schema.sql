ALTER TABLE recovery_authority ADD COLUMN IF NOT EXISTS generation bigint NOT NULL DEFAULT 1 CHECK(generation>0);
-- Recovery authority has one epoch shared with physical connector membership.
ALTER TABLE recovery_authority ADD COLUMN IF NOT EXISTS held boolean NOT NULL DEFAULT true;
ALTER TABLE recovery_authority ADD COLUMN IF NOT EXISTS deployment text NOT NULL DEFAULT '';
ALTER TABLE recovery_authority ADD COLUMN IF NOT EXISTS admission_namespace text NOT NULL DEFAULT '';
ALTER TABLE recovery_authority ADD COLUMN IF NOT EXISTS reason text NOT NULL DEFAULT 'activation required';
ALTER TABLE recovery_authority ADD COLUMN IF NOT EXISTS virgin boolean NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS recovery_scopes (
 org text NOT NULL, run text NOT NULL, namespace text NOT NULL, epoch bigint NOT NULL,
 PRIMARY KEY(org,run)
);
CREATE TABLE IF NOT EXISTS recovery_commands (
 operation text PRIMARY KEY, idempotency text NOT NULL UNIQUE, request bytea NOT NULL,
 receipt bytea NOT NULL, evidence bytea NOT NULL, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS recovery_allowances (
 org text NOT NULL, run text NOT NULL, kind text NOT NULL, identity text NOT NULL,
 granted integer NOT NULL DEFAULT 0 CHECK(granted BETWEEN 0 AND 16),
 PRIMARY KEY(org,run,kind,identity)
);
ALTER TABLE runtime_cleanup_schedule ADD COLUMN IF NOT EXISTS manual_allowance integer NOT NULL DEFAULT 0 CHECK(manual_allowance BETWEEN 0 AND 16);
ALTER TABLE model_reconcile_schedule ADD COLUMN IF NOT EXISTS manual_allowance integer NOT NULL DEFAULT 0 CHECK(manual_allowance BETWEEN 0 AND 16);
-- Mutable metadata is outside historical manifest-covered row shapes.
CREATE TABLE IF NOT EXISTS inspection_projection (
 org text NOT NULL, run text NOT NULL, agent text NOT NULL, kind text NOT NULL, identity text NOT NULL,
 source_digest text NOT NULL, auxiliary_digest text NOT NULL, metadata bytea NOT NULL, metadata_digest text NOT NULL,
 PRIMARY KEY(org,run,agent,kind,identity)
);
CREATE INDEX IF NOT EXISTS action_metadata_sequence ON proposed_actions(org,run,agent,decision,action_index);

-- Side authority facts preserve every historical request/manifest byte. Missing
-- legacy facts deny useful work; they never derive fresh authority on retry.
CREATE TABLE IF NOT EXISTS recovery_admissions (
 org text NOT NULL, run text NOT NULL, kind text NOT NULL, agent text NOT NULL,
 identity text NOT NULL, generation bigint NOT NULL CHECK(generation>0),
 PRIMARY KEY(org,run,kind,agent,identity)
);
-- Automatic attempts retain their old ceiling; audited manual allowance extends
-- this schedule only, without resetting its lifetime counter.
ALTER TABLE model_reconcile_schedule DROP CONSTRAINT IF EXISTS model_reconcile_schedule_attempts_check;
ALTER TABLE model_reconcile_schedule ADD CONSTRAINT model_reconcile_schedule_attempts_check CHECK(attempts BETWEEN 0 AND 16+manual_allowance);
CREATE INDEX IF NOT EXISTS runtime_cleanup_due_recovery ON runtime_cleanup_schedule(next_at) WHERE attempts<16+manual_allowance;
CREATE INDEX IF NOT EXISTS model_reconcile_due_recovery ON model_reconcile_schedule(next_at) WHERE attempts<16+manual_allowance;
