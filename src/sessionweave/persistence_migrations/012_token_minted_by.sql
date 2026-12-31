-- The ordinary token that made this one, when one did: revoking it revokes what it
-- made. NULL for a token made by the administrator, by a device login or by a
-- remote_owner token, and for every token that existed before.
ALTER TABLE account_tokens ADD COLUMN minted_by TEXT;
CREATE INDEX account_tokens_minted_by ON account_tokens (minted_by);
