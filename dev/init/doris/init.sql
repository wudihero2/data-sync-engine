-- Doris initialization SQL for doris-sync-engine local dev/test environment.
-- Executed by dev/init/doris/init.sh (which substitutes ${DB_PREFIX}, ${DORIS_USER}, ${DORIS_PASSWORD}).
-- Default databases: log, raw, raw_v, dse_meta, dse_test; user: dse.

CREATE DATABASE IF NOT EXISTS `__DB_PREFIX__log`;
CREATE DATABASE IF NOT EXISTS `__DB_PREFIX__raw`;
CREATE DATABASE IF NOT EXISTS `__DB_PREFIX__raw_v`;
CREATE DATABASE IF NOT EXISTS `__DB_PREFIX__dse_meta`;
CREATE DATABASE IF NOT EXISTS `__DB_PREFIX__dse_test`;

CREATE USER IF NOT EXISTS '__DORIS_USER__'@'%' IDENTIFIED BY '__DORIS_PASSWORD__';

GRANT ALL ON `__DB_PREFIX__log`.*      TO '__DORIS_USER__'@'%';
GRANT ALL ON `__DB_PREFIX__raw`.*      TO '__DORIS_USER__'@'%';
GRANT ALL ON `__DB_PREFIX__raw_v`.*    TO '__DORIS_USER__'@'%';
GRANT ALL ON `__DB_PREFIX__dse_meta`.* TO '__DORIS_USER__'@'%';
GRANT ALL ON `__DB_PREFIX__dse_test`.* TO '__DORIS_USER__'@'%';
