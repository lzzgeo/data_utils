-- REVIEW/EXECUTE MANUALLY AS THE LAB MYSQL ADMINISTRATOR.
-- Choose an EMPTY database and an existing TLS-enabled account.
-- Replace LAB_CLIENT_HOST with the exact host of that existing account.
-- No password, global parameter, DROP or cleanup is included.
CREATE DATABASE migrator_lab_001 CHARACTER SET utf8mb4 COLLATE utf8mb4_bin;
GRANT SELECT, INSERT, UPDATE, CREATE, ALTER, INDEX, REFERENCES
ON migrator_lab_001.* TO 'migrator_writer'@'LAB_CLIENT_HOST';
-- Configure the account/network/server TLS policy separately with the DBA.
-- The client requires the CA, verifies identity and rejects an empty Ssl_cipher.
