-- Contract 05: approval rows bind the approver and the presented verdict.
ALTER TABLE compliance_approval ADD COLUMN actor TEXT NOT NULL DEFAULT '';
ALTER TABLE compliance_approval ADD COLUMN decision TEXT NOT NULL DEFAULT '';
