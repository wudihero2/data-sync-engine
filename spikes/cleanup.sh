#!/usr/bin/env bash
# Drop temporary Doris database `dse_spike` and any Oracle `DSE_SPIKE%` users, then verify both are gone.
set -euo pipefail

echo "=== Dropping Doris database dse_spike ==="
docker exec doris-fe mysql -h 127.0.0.1 -P 9030 -u root -e "
DROP DATABASE IF EXISTS dse_spike FORCE;
SHOW DATABASES LIKE 'dse_spike';
"

echo "=== Dropping Oracle DSE_SPIKE% users (if any remain) ==="
docker exec -i oracle sqlplus -s sys/oracle@//localhost:1521/FREEPDB1 as sysdba <<'EOF'
SET SERVEROUTPUT ON
BEGIN
    FOR u IN (SELECT username FROM dba_users WHERE username LIKE 'DSE_SPIKE%') LOOP
        EXECUTE IMMEDIATE 'DROP USER ' || u.username || ' CASCADE';
        DBMS_OUTPUT.PUT_LINE('Dropped user: ' || u.username);
    END LOOP;
END;
/
SELECT COUNT(*) AS remaining_dse_spike_users FROM dba_users WHERE username LIKE 'DSE_SPIKE%';
EXIT;
EOF
