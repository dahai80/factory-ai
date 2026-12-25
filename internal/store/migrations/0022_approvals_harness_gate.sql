-- Migration 0022 (P3 settlement, issue #21 leg P3 / fusion-harness#474):
-- the harness gates CAS becomes the decision-concurrency authority for
-- human approvals. Each approval row carries its harness gate id and the
-- CAS decide token (returned exactly once at gates.create, never
-- queryable). NULL columns = legacy rows and the unwired mode, which keep
-- the pre-cutover local-only decide path.
ALTER TABLE approvals ADD COLUMN harness_gate_id TEXT;
ALTER TABLE approvals ADD COLUMN harness_cas_token TEXT;
