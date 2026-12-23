## Helfy_data_platform
end-to-end data platform. It includes a MySQL database whose changes are captured with Debezium and streamed into Kafka. A Node.js service consumes those events, and the setup is rounded off with logging (Elasticsearch), metrics (Prometheus) and Grafana dashboards.

```
MySQL → Debezium → Kafka → Node consumer → Fluent Bit → Elasticsearch → Grafana
                                                consumer → Prometheus → Grafana
```

## deploy steps
1. clone the repo - 
   - ssh: git@github.com:eyal270704-lab/Helfy_data_platform.git
   - HTTPS: https://github.com/eyal270704-lab/Helfy_data_platform.git

Prerequisites: Docker with Docker Compose

2. cd Helfy_data_platform && docker compose up -d --build

wait about 2 minutes after the deployment. connect-init should show Exited (0).
all it does is to register the Debezium connector and stops.

## Test it

connect to the DB , the password: `Aa123456`

```
docker compose exec mysql mysql -u user -p cdc_db
```

make some changes:

```sql
INSERT INTO orders (user_id, amount, status) VALUES (2, 35, 'pending');
UPDATE orders SET amount = amount + 1 WHERE user_id = 2;
DELETE FROM orders WHERE user_id = 3;
```

then open grafana: http://localhost:3001/ (admin / admin) 
enter dashboards and you will see cdc-dashboard

the rows that existed before the connector started are logged as `snapshot`
and are not counted in the pie chart.

## Addresses

- grafana: localhost:3001
- prometheus: localhost:9090
- consumer metrics: localhost:3000/metrics
- elasticsearch: localhost:9200

the passwords are for a local demo only.
