#!/bin/bash
KIND=$1; DELAY=$2; DUR=$3; DBIP=$4; LOG=$5
ev() { echo "{\"ts\":$(date +%s.%N),\"fault\":\"$KIND\",\"event\":\"$1\",\"host\":\"$(hostname)\"}" >> $LOG; }
sleep $DELAY
case $KIND in
  pgb_restart)  ev inject_start; docker restart argus-pgbouncer >/dev/null; ev inject_end ;;
  pg_kill)      ev inject_start; kill -9 $(docker inspect -f '{{.State.Pid}}' argus-postgres); ev killed
                sleep 10; if [ "$(docker inspect -f '{{.State.Running}}' argus-postgres)" != "true" ]; then docker start argus-postgres >/dev/null; ev manual_start; fi
                for i in $(seq 1 120); do docker exec argus-postgres pg_isready -U argus -d argus_forge >/dev/null 2>&1 && break; sleep 1; done; ev inject_end ;;
  pg_pause)     ev inject_start; docker pause argus-postgres; sleep $DUR; docker unpause argus-postgres; ev inject_end ;;
  net_delay|net_loss)
                IF=$(ip route get $DBIP | awk '{for(i=1;i<=NF;i++) if($i=="dev") print $(i+1)}')
                trap 'tc qdisc del dev $IF root 2>/dev/null' EXIT
                tc qdisc add dev $IF root handle 1: prio bands 3 priomap 2 2 2 2 2 2 2 2 2 2 2 2 2 2 2 2
                if [ $KIND = net_delay ]; then tc qdisc add dev $IF parent 1:1 handle 10: netem delay 50ms 10ms distribution normal
                else tc qdisc add dev $IF parent 1:1 handle 10: netem loss 5%; fi
                tc filter add dev $IF protocol ip parent 1:0 prio 1 u32 match ip dst $DBIP/32 flowid 1:1
                ev inject_start; sleep $DUR; tc qdisc del dev $IF root; ev inject_end ;;
  smtp_stop)    ev inject_start; docker stop argus-mailpit >/dev/null; sleep $DUR; docker start argus-mailpit >/dev/null; ev inject_end ;;
  go_kill)      ev inject_start; kill -9 $(docker inspect -f '{{.State.Pid}}' argus-go)
                for i in $(seq 1 120); do curl -fsS -m 1 http://127.0.0.1:9001/healthz >/dev/null 2>&1 && break; sleep 0.5; done; ev healthy; ev inject_end ;;
  go_restart)   ev inject_start; docker restart argus-go >/dev/null
                for i in $(seq 1 120); do curl -fsS -m 1 http://127.0.0.1:9001/healthz >/dev/null 2>&1 && break; sleep 0.5; done; ev healthy; ev inject_end ;;
  disk)         ev inject_start; fio --name=noise --filename=/opt/argus/fio.dat --size=2G --rw=randwrite --bs=4k --iodepth=32 --ioengine=libaio --direct=1 --time_based --runtime=$DUR --numjobs=1 >/var/log/argus/fio_$(date +%s).log 2>&1; ev inject_end ;;
  cpu)          ev inject_start; timeout $DUR bash -c 'while :; do :; done'; ev inject_end ;;
esac
