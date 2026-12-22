-- The remote-owner capability: only a token that has it may answer a remote session's
-- permission prompts (the Cockpit's token). Existing tokens do not get it.
ALTER TABLE account_tokens ADD COLUMN remote_owner INTEGER NOT NULL DEFAULT 0;
