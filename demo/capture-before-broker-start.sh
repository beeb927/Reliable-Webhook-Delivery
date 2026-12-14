status=0
node demo/capture-grafana.cjs /tmp/webhook-grafana/outage.png || status=$?
docker compose start rabbitmq || exit "$?"
exit "$status"
