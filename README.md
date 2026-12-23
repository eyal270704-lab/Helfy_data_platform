# Helfy_data_platform
end-to-end data platform. It includes a MySQL database whose changes are captured with Debezium and streamed into Kafka. A Node.js service consumes those events, and the setup is rounded off with logging (Elasticsearch), metrics (Prometheus) and Grafana dashboards.
