# Odoo POS → RabbitMQ → PostgreSQL proof of concept

The `custom_pos_rabbitmq` Odoo addon publishes each non-draft POS order to the durable `pos_queue` queue after Odoo processes it. The `pos-consumer` deployment stores each event in the `pos_order_events` table in the `odoo_master` PostgreSQL database. Duplicate deliveries are safe; invalid messages are routed to `pos_dead_letter_queue`.

## Build and deploy to kind

Create demo-only RabbitMQ credentials (do not reuse production credentials):

```powershell
kubectl create secret generic pos-rabbitmq-credentials `
  --from-literal=username=pos_publisher `
  --from-literal=password=pos_publisher_dev `
  --dry-run=client -o yaml | kubectl apply -f -
```

Build both images and load them into the kind cluster:

```powershell
docker build -t odoo-rabbitmq:17.0 .
docker build -t pos-rabbitmq-consumer:17.0 .\consumer
kind load docker-image odoo-rabbitmq:17.0 pos-rabbitmq-consumer:17.0 --name k8s-odoo-poc
```

Apply the deployments:

```powershell
kubectl apply -f .\postgres-deployment.yaml
kubectl apply -f .\rabbitmq-deployment.yaml
kubectl apply -f .\odoo-proxy-config.yaml
kubectl apply -f .\odoo-deployment.yaml
kubectl apply -f .\pos-consumer-deployment.yaml
```

Wait for PostgreSQL and RabbitMQ to become ready, then open Odoo locally:

```powershell
kubectl rollout status deployment/postgres
kubectl rollout status deployment/rabbitmq
kubectl rollout status deployment/odoo-pos
kubectl port-forward service/odoo-service 18069:8069
```

Browse to `http://localhost:18069` and create an Odoo database named `odoo_master` (the default local master password is `admin`). The PostgreSQL bootstrap database is deliberately named `postgres` so it does not collide with this Odoo database. After database creation, update the Apps list and install **Custom POS RabbitMQ Integration**. The addon must be installed in the database; copying it into the image alone does not activate the `pos.order` override. Odoo runs with a gevent worker, and the `odoo-proxy-config` sidecar forwards `/websocket` to it so the POS stays connected. One Odoo replica is sufficient for testing multiple POS configurations.

```powershell
kubectl rollout restart deployment/odoo-pos
kubectl rollout status deployment/odoo-pos
kubectl rollout status deployment/pos-consumer
```

In Odoo, create/configure at least two POS configurations (for example, two branches) and complete an order in each. The order publisher uses the same durable queue for every POS configuration. The RabbitMQ username/password must match the Kubernetes Secret. All passwords in these manifests and the default local master password are for local testing only; replace them before any non-local use.

Check the consumer and stored events:

```powershell
kubectl logs deploy/pos-consumer
kubectl exec deploy/postgres -- psql -U odoo -d odoo_master -c "SELECT pos_reference, amount_total, received_at FROM pos_order_events ORDER BY received_at DESC;"
```
