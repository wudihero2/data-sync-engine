#!/bin/sh
# Dev-only: log the VM footprint every 30 s and restart Colima plus the dev services
# when the VM disappears. Start with: nohup dev/colima-watchdog.sh >/tmp/colima-watchdog.log 2>&1 &
SERVICES="dse-postgres dse-s3 doris-fe doris-be oracle"
while true; do
  p=$(pgrep -f Virtualization.VirtualMachine | head -1)
  if [ -n "$p" ]; then
    echo "$(date '+%m-%d %H:%M:%S') up vz=$(footprint -p "$p" 2>/dev/null | awk '/phys_footprint:/{print $2$3}')"
    sleep 30
    continue
  fi
  echo "$(date '+%m-%d %H:%M:%S') DOWN; restarting"
  tail -c 4000 "$HOME/.colima/_lima/colima/ha.stderr.log" > "/tmp/colima-ha-$(date +%m%d-%H%M%S).log" 2>/dev/null
  colima start >/dev/null 2>&1 || { sleep 60; continue; }
  docker start $SERVICES >/dev/null 2>&1
  for i in 1 2 3 4; do
    sleep 60
    docker exec doris-fe mysql -h127.0.0.1 -P9030 -uroot -e 'show backends\G' 2>/dev/null | grep -q 'Alive: true' && break
    docker start doris-be >/dev/null 2>&1
  done
  echo "$(date '+%m-%d %H:%M:%S') restarted: $(docker ps --format '{{.Names}}' | tr '\n' ' ')"
done
