#!/usr/bin/env bash
set -euo pipefail

docker compose exec -T client python client.py status
docker compose exec -T client python client.py benchmark

echo "--- tc netem on chunk2 (100ms delay, 10% loss) ---"
docker compose exec -T chunk2 tc qdisc replace dev eth0 root netem delay 100ms loss 10%
docker compose exec -T client python client.py benchmark 4
docker compose exec -T chunk2 tc qdisc del dev eth0 root

echo "--- kill chunk2 & measure recovery ---"
t0=$(date +%s.%N)
docker compose stop chunk2
while true; do
  st=$(docker compose exec -T client python client.py status)
  if docker compose exec -T client python -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if not d["nodes"]["chunk2"]["alive"] and d["under_replicated"]==0 else 1)' <<< "$st"; then
    break
  fi
  sleep 1
done
t1=$(date +%s.%N)
docker compose exec -T client python -c "print(f'recovered in {$t1 - $t0:.2f}s')"
docker compose exec -T client python client.py status

docker compose start chunk2
sleep 3
docker compose exec -T client python client.py status
