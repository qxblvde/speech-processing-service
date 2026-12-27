ALTER TABLE users ADD COLUMN avatar_png bytea CHECK (octet_length(avatar_png) <= 524288);
