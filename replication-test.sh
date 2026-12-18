#!/usr/bin/env bash
# Replication / binlog strategy experiments for the MySQL StatefulSet from mysql.yaml
# (mysql-0 = primary, mysql-1 = GTID replica).
#
# Everything happens in a throw-away database `repl_test`. The binlog format is switched per
# session (SET SESSION binlog_format / binlog_row_image), so the server config is not touched.
#
# For every case it reports, measured on the primary and the replica:
#   - binlog bytes written by the transaction and the events it produced
#   - replica lag  (original commit on primary -> end of apply on replica)
#   - apply time   (time the replica applier spent on the transaction)
#   - whether the table is identical on both servers (CHECKSUM TABLE)
#
# usage: ./replication-test.sh [setup|bulk|nondet|tx|isolation|nopk|all|cleanup]...
#        (no argument = all)
# env:   CTX=minikube NS=dev PRIMARY=mysql-0 REPLICA=mysql-1 ROWS=20000
set -euo pipefail

CTX=${CTX:-minikube}
NS=${NS:-dev}
PRIMARY=${PRIMARY:-mysql-0}
REPLICA=${REPLICA:-mysql-1}
ROWS=${ROWS:-20000}
FORMATS=(STATEMENT MIXED ROW:FULL ROW:MINIMAL)
SUMMARY=()

k() { kubectl --context "$CTX" --request-timeout=60s -n "$NS" "$@"; }

# sql POD [mysql args] < script   -- runs as root, tab separated output without headers
sql() {
  local pod=$1; shift
  k exec -i "$pod" -- sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot -N -B "$@"' sh "$@"
}
q() { local pod=$1; shift; sql "$pod" -e "$*"; }

hr()  { printf '\n\033[1m== %s\033[0m\n' "$*"; }
say() { printf '   %s\n' "$*"; }

# "STATEMENT" | "MIXED" | "ROW:FULL" | "ROW:MINIMAL" -> session settings
session_format() {
  local fmt=${1%%:*} image=${1#*:}
  [ "$image" = "$1" ] && image=FULL
  echo "SET SESSION binlog_format='$fmt'; SET SESSION binlog_row_image='$image';"
}

gtid_executed() { q "$1" "SELECT REPLACE(@@global.gtid_executed, '\n', '')"; }

wait_replica() {
  local gtids
  gtids=$(gtid_executed "$PRIMARY")
  if [ "$(q "$REPLICA" "SELECT WAIT_FOR_EXECUTED_GTID_SET('$gtids', 120)")" != "0" ]; then
    say "!! replica did not catch up within 120s"
    q "$REPLICA" "SHOW REPLICA STATUS\G" | grep -E 'Running:|Last_.*Error:' || true
    return 1
  fi
}

checksum_status() {
  local a b
  a=$(q "$PRIMARY" "CHECKSUM TABLE repl_test.$1" | cut -f2)
  b=$(q "$REPLICA" "CHECKSUM TABLE repl_test.$1" | cut -f2)
  if [ "$a" = "$b" ]; then echo "same"; else echo "DIVERGED"; fi
}

# run_case FORMAT SQL_BODY
# runs the body in one session on the primary and sets:
#   R_OUT (mysql output incl. warnings/errors), R_FILE/R_POS (binlog start), R_BYTES,
#   R_GTID (last transaction written), R_LAG / R_APPLY (ms, measured on the replica)
run_case() {
  local format=$1 body=$2 file1 pos1 g0 new
  read -r R_FILE R_POS _ < <(q "$PRIMARY" "SHOW BINARY LOG STATUS")
  g0=$(gtid_executed "$PRIMARY")

  R_OUT=$(sql "$PRIMARY" --show-warnings <<<"$(session_format "$format") $body" 2>&1 \
          | grep -v 'Code 1287' || true)   # drop "binlog_format is deprecated" noise

  read -r file1 pos1 _ < <(q "$PRIMARY" "SHOW BINARY LOG STATUS")
  if [ "$file1" = "$R_FILE" ]; then R_BYTES=$((pos1 - R_POS)); else R_BYTES="rotated"; fi

  new=$(q "$PRIMARY" "SELECT GTID_SUBTRACT('$(gtid_executed "$PRIMARY")', '$g0')")
  R_GTID="" R_LAG="-" R_APPLY="-"
  [ -z "$new" ] && return 0
  R_GTID="${new%%:*}:${new##*[-:]}"   # last transaction of the new set

  wait_replica || return 0
  local stats
  stats=$(q "$REPLICA" "
    SELECT ROUND(TIMESTAMPDIFF(MICROSECOND, LAST_APPLIED_TRANSACTION_ORIGINAL_COMMIT_TIMESTAMP,
                                            LAST_APPLIED_TRANSACTION_END_APPLY_TIMESTAMP) / 1000, 1),
           ROUND(TIMESTAMPDIFF(MICROSECOND, LAST_APPLIED_TRANSACTION_START_APPLY_TIMESTAMP,
                                            LAST_APPLIED_TRANSACTION_END_APPLY_TIMESTAMP) / 1000, 1)
    FROM performance_schema.replication_applier_status_by_worker
    WHERE LAST_APPLIED_TRANSACTION = '$R_GTID'")
  [ -n "$stats" ] && read -r R_LAG R_APPLY <<<"$stats"
  return 0
}

# show_events [max lines] -- events written by the last run_case
show_events() {
  q "$PRIMARY" "SHOW BINLOG EVENTS IN '$R_FILE' FROM $R_POS" | awk -F'\t' -v lim="${1:-12}" '
    { c[$3]++; if (NR <= lim) printf "     %-15s %s\n", $3, substr($6, 1, 110) }
    END {
      if (NR == 0) { print "     (nothing written to the binlog)"; exit }
      if (NR > lim) printf "     ... %d more events\n", NR - lim
      printf "     counts:"; for (t in c) printf " %s=%d", t, c[t]; print ""
    }'
}

show_messages() {
  [ -n "$R_OUT" ] && printf '%s\n' "$R_OUT" | sed 's/^/     > /' | cut -c1-200
  return 0
}

report() { # scenario format consistency
  say "binlog: ${R_BYTES} bytes   replica lag: ${R_LAG} ms   apply: ${R_APPLY} ms   data: $3"
  SUMMARY+=("$(printf '%-10s %-12s %10s %10s %10s  %s' "$1" "$2" "$R_BYTES" "$R_LAG" "$R_APPLY" "$3")")
}

# ---------------------------------------------------------------------------------------------

scenario_setup() {
  hr "setup: database repl_test with $ROWS rows"
  sql "$PRIMARY" <<SQL
SET SESSION cte_max_recursion_depth = $((ROWS + 1));
CREATE DATABASE IF NOT EXISTS repl_test;
DROP TABLE IF EXISTS repl_test.items, repl_test.items_nopk, repl_test.events;
CREATE TABLE repl_test.items (
  id       INT AUTO_INCREMENT PRIMARY KEY,
  category INT NOT NULL,
  qty      INT NOT NULL,
  note     VARCHAR(200) NOT NULL,
  KEY (category)
) ENGINE=InnoDB;
INSERT INTO repl_test.items (category, qty, note)
  WITH RECURSIVE seq(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM seq WHERE n < $ROWS)
  SELECT n % 10, 0, REPEAT('x', 150) FROM seq;
CREATE TABLE repl_test.items_nopk ENGINE=InnoDB AS SELECT category, qty, note FROM repl_test.items;
CREATE TABLE repl_test.events (
  id     INT AUTO_INCREMENT PRIMARY KEY,
  token  CHAR(36),
  sys_ts DATETIME(6),
  now_ts DATETIME(6),
  r      DOUBLE
) ENGINE=InnoDB;
SQL
  wait_replica
  say "primary rows: $(q "$PRIMARY" "SELECT COUNT(*) FROM repl_test.items")," \
      "replica rows: $(q "$REPLICA" "SELECT COUNT(*) FROM repl_test.items")"
}

# one UPDATE touching half of the table: STATEMENT logs one small query event, ROW logs every
# changed row (FULL = before+after image of all columns, MINIMAL = PK + changed columns)
scenario_bulk() {
  local f
  for f in "${FORMATS[@]}"; do
    hr "bulk update of $((ROWS / 2)) rows -- $f"
    run_case "$f" "UPDATE repl_test.items SET qty = qty + 1 WHERE category < 5;"
    show_messages; show_events 6
    report bulk "$f" "$(checksum_status items)"
  done
}

# UUID() and SYSDATE() are unsafe for statement based replication: the replica re-evaluates them.
# NOW() and RAND() are safe: the timestamp and the RAND seed are written to the binlog.
scenario_nondet() {
  local f
  for f in STATEMENT MIXED ROW:FULL; do
    hr "non-deterministic functions -- $f"
    q "$PRIMARY" "TRUNCATE repl_test.events"
    run_case "$f" "INSERT INTO repl_test.events (token, sys_ts, now_ts, r) VALUES
      (UUID(), SYSDATE(6), NOW(6), RAND()), (UUID(), SYSDATE(6), NOW(6), RAND());"
    show_messages; show_events 8
    say "primary:"; q "$PRIMARY" "SELECT * FROM repl_test.events ORDER BY id" | sed 's/^/       /'
    say "replica:"; q "$REPLICA" "SELECT * FROM repl_test.events ORDER BY id" | sed 's/^/       /'
    report nondet "$f" "$(checksum_status events)"
  done
}

# what a multi statement transaction looks like in the binlog, and that a rollback writes nothing
scenario_tx() {
  local f
  for f in STATEMENT ROW:FULL; do
    hr "multi statement transaction -- $f"
    run_case "$f" "START TRANSACTION;
      INSERT INTO repl_test.items (category, qty, note) VALUES (99, 1, 'tx');
      UPDATE repl_test.items SET qty = qty + 10 WHERE id = 1;
      DELETE FROM repl_test.items WHERE category = 99;
      COMMIT;"
    show_messages; show_events 20
    report tx "$f" "$(checksum_status items)"
  done

  hr "rolled back transaction -- ROW:FULL"
  run_case ROW:FULL "START TRANSACTION; UPDATE repl_test.items SET qty = qty + 1; ROLLBACK;"
  show_messages; show_events
  say "new gtid: ${R_GTID:-none}"
  report rollback ROW:FULL "$(checksum_status items)"
}

# InnoDB refuses statement logging under READ COMMITTED (gap locks are off, so re-running the
# statement on the replica could match different rows); MIXED silently switches to row events
scenario_isolation() {
  local f
  for f in STATEMENT MIXED; do
    hr "READ COMMITTED isolation -- $f"
    run_case "$f" "SET SESSION transaction_isolation = 'READ-COMMITTED';
      UPDATE repl_test.items SET qty = qty + 1 WHERE category = 7;"
    show_messages; show_events 4
    report "rc" "$f" "$(checksum_status items)"
  done
}

# the same bulk update on a table without a primary key: with ROW events the replica has to find
# every row without an index, with STATEMENT it simply re-runs the UPDATE
scenario_nopk() {
  local f
  for f in STATEMENT ROW:FULL ROW:MINIMAL; do
    hr "bulk update, table without primary key -- $f"
    run_case "$f" "UPDATE repl_test.items_nopk SET qty = qty + 1 WHERE category < 5;"
    show_messages; show_events 4
    report nopk "$f" "$(checksum_status items_nopk)"
  done
}

scenario_cleanup() {
  hr "cleanup"
  q "$PRIMARY" "DROP DATABASE IF EXISTS repl_test"
  wait_replica && say "repl_test dropped on primary and replica"
}

print_summary() {
  [ ${#SUMMARY[@]} -eq 0 ] && return
  hr "summary"
  printf '   %-10s %-12s %10s %10s %10s  %s\n' scenario format "binlog B" "lag ms" "apply ms" data
  printf '   %s\n' "${SUMMARY[@]}"
}

[ $# -eq 0 ] && set -- all
for s in "$@"; do
  case $s in
    all) scenario_setup; scenario_bulk; scenario_nondet; scenario_tx; scenario_isolation; scenario_nopk ;;
    setup|bulk|nondet|tx|isolation|nopk|cleanup) "scenario_$s" ;;
    *) echo "unknown scenario: $s" >&2; exit 1 ;;
  esac
done
print_summary
