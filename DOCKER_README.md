# Running bankingSystem with Docker

This project now includes a `Dockerfile` in each service folder and one
combined `docker-compose.yaml` at the root that runs everything together:
MySQL, Redis, Kafka + Zookeeper, and all 6 Spring Boot services.

## 1. Set up your secrets

Copy the example env file and fill in your real values:

```
cp .env.example .env
```

Edit `.env` and set your real Razorpay keys/webhook secret and MySQL password.
**Never commit the real `.env` file** — add it to `.gitignore`.

## 2. Build and start everything

From the project root (same folder as `docker-compose.yaml`):

```
docker compose up --build
```

First run will take a while — each service's Dockerfile downloads its own
Maven dependencies inside the build stage. Subsequent runs are much faster
thanks to Docker's layer caching (as long as you don't change `pom.xml`).

## 3. What's running where

| Service | Container name | Port on your machine |
|---|---|---|
| API Gateway | api-gateway | 8080 |
| Account-Service | account-service | 8081 |
| Transaction-Service | transaction-service | 8082 |
| Payment-Service | payment-service | 8083 |
| Fraud-Detection-Service | fraud-detection-service | 8084 |
| Notification-Service | notification-service | 8085 |
| MySQL | mysql | 3306 |
| Redis | redis | 6379 |
| Kafka | kafka | 9092 / 29092 |

All requests should go through the gateway on port 8080, e.g.:
```
POST http://localhost:8080/api/v1/accounts
```

## 4. What changed from running locally

- Services now talk to each other using **container names** (`mysql`, `kafka`,
  `redis`, `account-service`, etc.) instead of `localhost`, since each
  container has its own network namespace. This is handled via environment
  variables in `docker-compose.yaml` — you don't need to edit any
  `application.properties` files.
- Payment-Service now uses its own `payment_db` database instead of sharing
  `account_db` with Account-Service.
- `docker compose` waits for MySQL, Kafka, and Redis to report healthy before
  starting the services that depend on them.

## 5. Useful commands

Stop everything:
```
docker compose down
```

Stop everything AND delete the database/redis data volumes (fresh start):
```
docker compose down -v
```

Rebuild just one service after a code change:
```
docker compose up --build account-service
```

View logs for one service:
```
docker compose logs -f payment-service
```

## 6. Webhooks (Razorpay) with Docker

If you were using ngrok to expose Payment-Service directly on your machine
(port 8083), you can now point ngrok at the API Gateway instead, since
everything runs behind it:

```
ngrok http --url=concerned-juice-basket.ngrok-free.dev 8080
```

Then set your Razorpay webhook URL to:
```
https://concerned-juice-basket.ngrok-free.dev/api/v1/payments/webhook
```
