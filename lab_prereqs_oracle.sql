-- REVIEW/EXECUTE MANUALLY AS A DBA INSIDE THE LAB PDB.
-- MIGRATOR_SRC must already exist. Adjust owner and tablespace BEFORE running.
-- No user creation, password, database-wide parameter or cleanup is included.
WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
GRANT CREATE SESSION, CREATE TABLE TO MIGRATOR_SRC;
GRANT SELECT ON SYS.V_$VERSION TO MIGRATOR_SRC;
GRANT SELECT ON SYS.V_$DATABASE TO MIGRATOR_SRC;
ALTER USER MIGRATOR_SRC QUOTA 100M ON USERS;
-- Connect as MIGRATOR_SRC and execute lab_fixture_oracle.sql afterwards.
-- The owner queries its own tables. A separate reader requires SELECT/FLASHBACK
-- grants on each fixture table, after creation; do not grant SYSDBA.
