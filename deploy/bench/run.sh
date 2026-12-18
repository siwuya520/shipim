#!/bin/bash
# The five infrastructure services run in separate containers.
# Keep the client and four server processes in a shared network and PID namespace
# so the client can verify the connIDs registered with each gateway's epoll.
set -eu
export SHIPIM_TOKEN_SECRET="$(cat /proc/sys/kernel/random/uuid)"
mkdir -p /tmp/bin
cp /bench/{worker,state,gateway,load} /tmp/bin/
cd /tmp/bin
chmod +x worker state gateway load
wait_port() {
  for attempt in {1..120}; do
    if (echo >/dev/tcp/127.0.0.1/"$1") 2>/dev/null; then return; fi
    if ! kill -0 "$2" 2>/dev/null; then return 1; fi
    sleep .5
  done
  return 1
}
# Kafka sometimes needs several seconds after the container starts.
for attempt in {1..5}; do
  ./worker -dev -role all -gateways gw-1=127.0.0.1:9101,gw-2=127.0.0.1:9102 &
  worker=$!
  if wait_port 9300 "$worker"; then break; fi
  if kill -0 "$worker" 2>/dev/null; then echo 'Worker startup timeout'; exit 1; fi
  if [ "$attempt" = 5 ]; then exit 1; fi
  sleep 4
done
./state -dev -redis redis:6379 -etcd etcd:2379 -gateways gw-1=127.0.0.1:9101,gw-2=127.0.0.1:9102 &
state=$!
wait_port 9200 "$state"
./gateway -dev -epoll=true -svc-id gw-1 -node-id 2 -tcp 127.0.0.1:9001 -grpc 127.0.0.1:9101 -etcd etcd:2379 &
export GW_PID_1=$!
./gateway -dev -epoll=true -svc-id gw-2 -node-id 3 -tcp 127.0.0.1:9002 -grpc 127.0.0.1:9102 -etcd etcd:2379 &
export GW_PID_2=$!
wait_port 9001 "$GW_PID_1"
wait_port 9002 "$GW_PID_2"
sleep 3
kill -0 "$worker" "$state" "$GW_PID_1" "$GW_PID_2"
exec ./load ${BENCH_ARGS:--n 100000 -a 10000 -s 60}

