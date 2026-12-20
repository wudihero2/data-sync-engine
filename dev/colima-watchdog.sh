#!/bin/sh
# Dev only. Example: COLIMA_PROFILE=qemu nohup dev/colima-watchdog.sh >/tmp/colima-watchdog.log 2>&1 &
COLIMA_PROFILE=${COLIMA_PROFILE:-default}
case "$COLIMA_PROFILE" in
  default) instance=colima ;;
  *[!A-Za-z0-9_.-]*) echo "Invalid Colima profile" >&2; exit 2 ;;
  *) instance="colima-$COLIMA_PROFILE" ;;
esac
lima="$HOME/.colima/_lima/$instance"
# Never start services in a different VM if the interactive context changes.
export DOCKER_CONTEXT="$instance"
SERVICES="dse-postgres dse-s3 doris-fe doris-be oracle"
stamp() { date '+%m-%d %H:%M:%S'; }

while true; do
  # Lima records the exact qemu pid for this instance. A global process
  # search could mistake a different, still-running VM for this one.
  pid=$(cat "$lima/qemu.pid" 2>/dev/null)
  case "$pid" in
    ''|*[!0-9]*) pid= ;;
  esac
  if [ -n "$pid" ] && ps -p "$pid" -o comm= | grep -q 'qemu-system-aarch64$'; then
    echo "$(stamp) up profile=$COLIMA_PROFILE qemu_pid=$pid rss_kib=$(ps -p "$pid" -o rss= | tr -d ' ')"
    sleep 30
    continue
  fi
  if colima status -p "$COLIMA_PROFILE" >/dev/null 2>&1; then
    pid=$(pgrep -f '[V]irtualization.VirtualMachine' | head -1)
    vz=
    if [ -n "$pid" ]; then
      vz=$(footprint -p "$pid" 2>/dev/null | awk '/phys_footprint:/{print $2$3}')
    fi
    echo "$(stamp) up profile=$COLIMA_PROFILE vz=${vz:-unknown}"
    sleep 30
    continue
  fi
  log="/tmp/colima-ha-$COLIMA_PROFILE-$(date +%m%d-%H%M%S).log"
  echo "$(stamp) DOWN profile=$COLIMA_PROFILE log=$log"
  tail -c 4000 "$lima/ha.stderr.log" >"$log" 2>/dev/null
  colima start -p "$COLIMA_PROFILE" >/dev/null 2>&1 || { sleep 60; continue; }
  docker start $SERVICES >/dev/null 2>&1
  for i in 1 2 3 4; do
    sleep 60
    docker exec doris-fe mysql -h127.0.0.1 -P9030 -uroot -e 'show backends\G' 2>/dev/null | grep -q 'Alive: true' && break
    docker start doris-be >/dev/null 2>&1
  done
  echo "$(stamp) restarted profile=$COLIMA_PROFILE: $(docker ps --format '{{.Names}}' | tr '\n' ' ')"
done
