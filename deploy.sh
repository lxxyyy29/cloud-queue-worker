#!/bin/bash
# ops-pilot cloud test type6: deploy cloud-queue-worker (message queue consumer)
# on VM, replace type5 on 8080. Run on VM from the cloned repo dir.
# Token generated on VM, never printed. Old types stopped, kept for rollback.
set -e
SRC_DIR="$(cd "$(dirname "$0")" && pwd)"
sudo mkdir -p /opt/cloud-queue-worker
sudo cp "$SRC_DIR/app.py" /opt/cloud-queue-worker/app.py
sudo cp "$SRC_DIR/README.md" /opt/cloud-queue-worker/README.md
if [ ! -s /opt/cloud-queue-worker/token.env ]; then
  TOKEN=$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')
  printf 'TEST_TOKEN=%s\n' "$TOKEN" | sudo tee /opt/cloud-queue-worker/token.env >/dev/null
  unset TOKEN
fi
sudo chmod 600 /opt/cloud-queue-worker/token.env
sudo tee /etc/systemd/system/cloud-queue-worker.service >/dev/null <<'EOF_UNIT'
[Unit]
Description=cloud-queue-worker (ops-pilot cloud test type6, message queue consumer)
After=network.target

[Service]
EnvironmentFile=/opt/cloud-queue-worker/token.env
Environment=PORT=8080
Environment=QUEUE_DB=/opt/cloud-queue-worker/queue.db
ExecStart=/usr/bin/python3 /opt/cloud-queue-worker/app.py
Restart=on-failure
RestartSec=2

[Install]
WantedBy=multi-user.target
EOF_UNIT
# stop previous types (keep files/units/images for rollback)
sudo docker stop cloud-go-api 2>/dev/null || true
for svc in cloud-php-api cloud-node-api cloud-java-api cloud-py-api; do
  sudo systemctl stop "$svc" 2>/dev/null || true
  sudo systemctl disable "$svc" 2>/dev/null || true
done
sudo systemctl daemon-reload
sudo systemctl enable --now cloud-queue-worker
sleep 3
systemctl is-active cloud-queue-worker
TOKEN=$(sudo sed -n 's/^TEST_TOKEN=//p' /opt/cloud-queue-worker/token.env)
echo "-- health"; curl -s -w ' %{http_code}\n' http://127.0.0.1:8080/health
echo "-- queue"; curl -s http://127.0.0.1:8080/api/queue; echo
echo "-- orders"; curl -s http://127.0.0.1:8080/api/orders; echo
echo "-- metrics"; curl -s http://127.0.0.1:8080/metrics
echo "-- logs no token"; curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/logs
echo "-- fault no token"; curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/fault/on
echo "-- enqueue poison (token)"; curl -s -X POST -H "X-Test-Token: $TOKEN" -H 'Content-Type: application/json' -d '{"kind":"order.created","payload":{"item":"poison-order","poison":true}}' http://127.0.0.1:8080/api/jobs; echo
echo "-- fault on (token)"; curl -s -H "X-Test-Token: $TOKEN" http://127.0.0.1:8080/fault/on; echo
sleep 8
echo "-- health in fault"; curl -s -w ' %{http_code}\n' http://127.0.0.1:8080/health
echo "-- queue in fault"; curl -s http://127.0.0.1:8080/api/queue; echo
echo "-- metrics fault/queue"; curl -s http://127.0.0.1:8080/metrics | grep -E 'fault_enabled|queue_depth|consumer_lag|dlq_depth|jobs_retried'
echo "-- logs worker stack (token)"; curl -s -H "X-Test-Token: $TOKEN" http://127.0.0.1:8080/logs | grep -A 6 "consumer traceback" | head -8
echo "-- fault off (token)"; curl -s -H "X-Test-Token: $TOKEN" http://127.0.0.1:8080/fault/off; echo
echo "-- dlq replay (token)"; curl -s -X POST -H "X-Test-Token: $TOKEN" http://127.0.0.1:8080/api/dlq/replay; echo
sleep 5
echo "-- health recovered"; curl -s -w ' %{http_code}\n' http://127.0.0.1:8080/health
echo "-- queue after replay"; curl -s http://127.0.0.1:8080/api/queue; echo
echo "-- restart self-heal"; sudo systemctl restart cloud-queue-worker; sleep 3; curl -s -w ' %{http_code}\n' http://127.0.0.1:8080/health
unset TOKEN
echo "DEPLOY_OK cloud-queue-worker"
