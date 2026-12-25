# Order Saga Orchestrator — MSOA E-commerce

Microservice qui coordonne le passage d'une commande entre plusieurs microservices (pattern Saga, variante orchestrée). Chaque étape est une transaction locale d'un service ; en cas d'échec, les étapes déjà validées sont annulées par des transactions de compensation, dans l'ordre inverse.

## Technologies

- Python 3.13 / FastAPI / Uvicorn
- httpx (appels REST aux participants)
- PostgreSQL 16 (journal des sagas)
- Kafka (publication des résultats sur `order-saga-events`)
- Docker

## Place dans l'architecture

```
Client --JWT--> Saga --> AUTH      (VERIFY_USER)
                     --> Orders    (CREATE_ORDER     / compensation : cancel)
                     --> Payments  (PROCESS_PAYMENT  / compensation : refund)
                     --> Shipping  (CREATE_SHIPMENT  / compensation : CANCELLED)
                     --> Kafka     OrderSagaCompleted / OrderSagaFailed
```

## Endpoints

| Méthode | Endpoint | Description |
|---|---|---|
| POST | `/api/sagas/place-order` | Lance la saga (en-tête `Authorization: Bearer <JWT>`) |
| GET | `/api/sagas/{id}` | État d'une saga et détail de ses étapes |
| GET | `/api/sagas` | Liste des sagas |
| GET | `/` | État du service |

Corps de `POST /api/sagas/place-order` :

```json
{
  "customer": {"name": "Hiba", "address": "Bd Driss El Harti", "city": "Casablanca"},
  "items": [{"productId": 1, "quantity": 2}],
  "paymentMethod": "CARD"
}
```

Réponses : `201` (`COMPLETED`), `401` (token refusé par AUTH), `402` (paiement refusé, compensé), `409` (commande refusée, par exemple stock insuffisant), `503` (participant indisponible, compensé).

## Configuration

| Variable | Rôle | Valeur par défaut |
|---|---|---|
| `DATABASE_URL` | base PostgreSQL du journal | `postgresql://saga:saga_pwd@localhost:5432/saga_db` |
| `AUTH_URL` | microservice AUTH | `http://localhost:8081` |
| `ORDERS_URL` | microservice Orders | `http://localhost:8084` |
| `PAYMENTS_URL` | microservice Payments | `http://localhost:8085` |
| `SHIPPING_URL` | microservice Shipping | `http://localhost:8086` |
| `KAFKA_BOOTSTRAP_SERVERS` | broker Kafka | `localhost:9092` |
| `SAGA_TOPIC` | topic des résultats | `order-saga-events` |
| `HTTP_TIMEOUT` | délai d'un appel (s) | `10` |
| `COMPENSATION_RETRIES` | tentatives par compensation | `3` |

## Lancement

Avec Docker Compose (service, base et Kafka ; adresses des autres microservices dans `.env`, voir `.env.example`) :

```bash
docker compose up -d --build
```

Avec l'image publiée :

```bash
docker pull hibahypen1/order-saga-orchestrator:1.0
```

En local :

```bash
python -m venv .venv
.venv/Scripts/python.exe -m pip install -r requirements.txt
.venv/Scripts/python.exe -m uvicorn main:app --port 8090
```

## Conception (LAB 8, Problème 2)

**9. Passage d'une commande**
- a. **Microservices concernés :** Auth (identité du client), Catalog (prix), Orders, Inventory (stock), Payments et Shipping.
- b. **Transactions locales :**
  - Orders insère la commande en `PENDING_PAYMENT`, et Inventory décrémente le stock réservé (appel gRPC depuis Orders) ;
  - Payments insère le paiement `SUCCESS`, et Orders passe la commande en `PAID` ;
  - Shipping insère l'expédition `PREPARING`.

  Auth et Catalog sont seulement lus.
- c. **Ce qui se passe en cas d'échec après des commits :** chaque base est indépendante, donc rien n'annule automatiquement ce qui a déjà été validé. Si Shipping échoue après le paiement, le client est débité, le stock reste bloqué et la commande est `PAID`, mais elle ne sera jamais expédiée. La plateforme reste dans cet état incohérent tant que personne n'intervient.
- d. **Transactions de compensation :**

| Transaction locale | Compensation |
|---|---|
| Shipping : création de l'expédition | `PATCH /api/shipments/{id}/status` → `CANCELLED` |
| Payments : paiement accepté | `POST /api/payments/order/{orderId}/refund` → `REFUNDED` |
| Orders + Inventory : commande et réservation | `POST /api/orders/{orderId}/cancel` → `CANCELLED`, puis Orders libère le stock dans Inventory |

**10. Choix : orchestration.**
- **Un processus strictement ordonné :** quatre participants, et les compensations doivent s'exécuter dans l'ordre inverse. Un orchestrateur porte cette logique à un seul endroit.
- **Un état consultable :** le journal `saga_db` donne l'état de chaque saga, ce qui facilite le suivi, la gestion des délais d'attente, les nouvelles tentatives et le débogage.
- **L'indépendance des services :** l'orchestrateur appelle les commandes REST que les services de l'équipe exposent déjà (`cancel`, `refund`, changement de statut), sans modifier leur code.

En chorégraphie, chaque service devrait écouter les événements des autres et savoir quoi compenser. La logique serait dispersée, l'état global d'une commande ne serait visible nulle part, et des dépendances en boucle apparaîtraient entre services.

Le compromis : l'orchestrateur est un composant de plus. Son état est persisté dans PostgreSQL pour qu'il puisse être relancé ou répliqué.

**11. Implémentation** (`main.py`) : `POST /api/sagas/place-order`, avec le JWT du client.
- Étapes : `VERIFY_USER` (Auth), `CREATE_ORDER` (Orders), `PROCESS_PAYMENT` (Payments), `CREATE_SHIPMENT` (Shipping).
- En cas d'échec, les étapes déjà validées sont compensées dans l'ordre inverse, avec 3 tentatives par compensation.
- Chaque exécution et chaque compensation sont enregistrées dans `saga_db`.
- Un événement `OrderSagaCompleted` ou `OrderSagaFailed` est publié sur Kafka.
- Consultation : `GET /api/sagas/{id}` et `GET /api/sagas`.

Les adresses des participants viennent de l'environnement (`ORDERS_URL`, `PAYMENTS_URL`, `SHIPPING_URL`). Pour les tests du LAB 8, ces variables pointaient vers des participants qui reproduisent les contrats REST d'Orders, Payments et Shipping (branche `lab8-data-management` du dépôt AUTH_micro). En déploiement d'équipe, elles pointent vers les vrais services.

Résultats (`tests/03_saga.log`) :

| Scénario | Réponse | État final | Compensations | Stock produit 1 |
|---|---|---|---|---|
| Commande normale | 201 | `COMPLETED` | aucune | 5 → 3 |
| Stock insuffisant | 409 | `FAILED` à `CREATE_ORDER` | rien à compenser | inchangé |
| Paiement refusé | 402 | `COMPENSATED` | commande annulée, stock libéré | inchangé |
| Shipping indisponible après paiement | 503 | `COMPENSATED` | remboursement, puis annulation de la commande | inchangé |
| Token invalide | 401 | `FAILED` à `VERIFY_USER` | rien à compenser | inchangé |

## Dépôts liés

| Composant | GitHub | Docker Hub |
|---|---|---|
| Authentication (AUTH) | [hibahypen/AUTH_micro](https://github.com/hibahypen/AUTH_micro) | [hibahypen1/auth-service](https://hub.docker.com/r/hibahypen1/auth-service) |
| Saga de commande | [hibahypen/order-saga-orchestrator](https://github.com/hibahypen/order-saga-orchestrator) | [hibahypen1/order-saga-orchestrator](https://hub.docker.com/r/hibahypen1/order-saga-orchestrator) |
| Tableau de bord CQRS | [hibahypen/dashboard-service](https://github.com/hibahypen/dashboard-service) | [hibahypen1/dashboard-service](https://hub.docker.com/r/hibahypen1/dashboard-service) |
| Gateway, configurations et déploiement de l'équipe | [ayamoujoud/msoa-ecommerce-backend](https://github.com/ayamoujoud/msoa-ecommerce-backend) | — |
