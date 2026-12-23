# Monitoring and Observability

## Overview
The project uses Prometheus, Grafana, Loki and Grafana Alloy
to monitor Kubernetes microservices and collect application logs.

## Architecture
- Kubernetes: Runs User, Product and Order microservices.
- Prometheus: Collects application and Kubernetes metrics.
- Grafana: Visualizes metrics and logs.
- Loki: Stores and queries application logs.
- Grafana Alloy: Collects container logs and forwards them to Loki.
- Gmail: Receives Grafana alert notifications.

## Microservices

| Service | Kubernetes Deployment |
|---|---|
| User Service | user-service |
| Product Service | product-service |
| Order Service | order-service |

## Health Monitoring
Grafana dashboard: Microservices Health Monitoring

- Healthy Microservices
- Product Service Health
- Order Service Health
- User Service Health

Deployment availability is monitored using kube-state-metrics.

## Logging
Grafana dashboard: Logs

Kubernetes Pods -> Grafana Alloy -> Loki -> Grafana Explore

Dashboard panels:
- User Service Logs
- Product Service Logs
- Order Service Logs
- Microservices Log Volume
- Microservices Error Count

## Alerting
Grafana-managed alert rule: Microservice Down Alert

The alert detects unavailable microservices and sends email
notifications through the configured Gmail contact point.

## Failure Testing
The monitoring setup was tested by scaling a microservice
deployment to zero replicas.

Example:
kubectl scale deployment order-service --replicas=0

Restore:
kubectl scale deployment order-service --replicas=1

## Verification
kubectl get pods
kubectl get deployments
kubectl get pods -n monitoring

## Cost
The monitoring stack uses open-source tools and runs locally.
No paid cloud monitoring service is required.
