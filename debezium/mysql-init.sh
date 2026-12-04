#!/bin/bash
# Runs once, when the MySQL container initialises an empty data directory.
# Creates the account Debezium reads the binlog with. It can read rows of this one database (the
# connector captures only outbox_event) and follow the binlog; it cannot write anything.
set -euo pipefail
mysql -uroot -p"${MYSQL_ROOT_PASSWORD}" <<SQL
CREATE USER IF NOT EXISTS 'debezium'@'%' IDENTIFIED WITH mysql_native_password BY '${DEBEZIUM_DB_PASSWORD}';
GRANT SELECT ON \`${MYSQL_DATABASE}\`.* TO 'debezium'@'%';
GRANT RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'debezium'@'%';
FLUSH PRIVILEGES;
SQL
