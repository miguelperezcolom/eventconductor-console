-- The subject is an identifier of the identity provider; this is how the person was called when they asked.
ALTER TABLE operation ADD COLUMN person varchar(80);
-- For console.keep-ended-for.
CREATE INDEX idx_process_finished ON process (finished) WHERE finished IS NOT NULL;
