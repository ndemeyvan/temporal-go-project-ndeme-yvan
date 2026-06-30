# Payment Processing — Temporal + Go

Application backend en Go utilisant [Temporal](https://temporal.io/) pour orchestrer un workflow de paiement simulé.

## Architecture

```
┌──────────────┐     ┌──────────────────┐     ┌──────────────┐
│  API HTTP    │────▶│  Temporal Server │────▶│   Worker     │
│  :8081       │     │  :7233           │     │              │
│              │     │                  │     │ Validate     │
│ POST /payments│     │  Persiste l'état │     │ Authorize    │
│ GET  /payments│     │  dans Postgres   │     │ Capture      │
│ GET  /payments│     │                  │     │ Cancel       │
│      /{id}   │     │                  │     │              │
│ POST /{id}   │     │                  │     │              │
│      /retry  │     │                  │     │              │
└──────────────┘     └────────┬─────────┘     └──────────────┘
                              │
                     ┌────────▼────────┐
                     │  Temporal-UI    │
                     │  localhost:8080 │
                     └─────────────────┘
```

---

## Prérequis

- [Go](https://go.dev/dl/) 1.23+
- [Docker Desktop](https://www.docker.com/products/docker-desktop/)

---

## Lancement

### 1. Démarrer l'infrastructure Temporal

```bash
docker compose up -d
```

| Service | Port (hôte:conteneur) | Rôle |
|---------|----------------------|------|
| `postgres` | `5433:5432` | Base de données de persistance Temporal |
| `temporal` | `7233:7233` | Serveur Temporal (gRPC) |
| `temporal-ui` | `8080:8080` | Dashboard web Temporal |

### 2. Démarrer le Worker

```bash
make run-worker
# ou
go run ./worker
```

Le Worker écoute la task queue `PAYMENT_TASK_QUEUE` et exécute les activités du workflow.

### 3. Démarrer l'API HTTP

```bash
make run-api
# ou
go run ./api
```

L'API écoute sur `http://localhost:8081`.

### 4. Lancer les tests

```bash
make test
# ou
go test ./... -v
```

### Makefile complet

| Commande | Action |
|----------|--------|
| `make up` | `docker compose up -d` |
| `make down` | `docker compose down` |
| `make run-worker` | Lance le Worker |
| `make run-api` | Lance l'API |
| `make test` | Exécute les tests |

---

## Le Workflow : `ProcessPayment`

Le workflow `ProcessPayment` orchestre 4 activités exécutées séquentiellement.

### Diagramme

```
POST /payments  ──▶  ┌────────────────┐
                      │  VALIDATING    │─── échec ───▶ FAILED (non-retryable)
                      │  ValidatePayment│
                      └───────┬────────┘
                              │ succès
                              ▼
                      ┌────────────────┐
                      │  AUTHORIZING   │─── échec ───▶ FAILED
                      │  AuthorizePayment│           (retry 3× si temporaire,
                      └───────┬────────┘           non-retryable si déclin)
                              │ succès
                              ▼
                      ┌────────────────┐
                      │  CAPTURING     │─── échec ───▶  ┌────────────────┐
                      │  CapturePayment│               │  COMPENSATING  │
                      └───────┬────────┘               │  CancelPayment │
                              │ succès                 │  (retry 10×)   │
                              ▼                        └───────┬────────┘
                      ┌────────────────┐                        │
                      │  COMPLETED     │                  ┌─────┴─────┐
                      └────────────────┘                  │           │
                                                    SUCCÈS       ÉCHEC
                                                       ▼           ▼
                                                 CANCELLED     FAILED
                                                (compensé)   (critique)
```

### Barème des retries

| Étape | Erreur non-retryable | Erreur retryable | Max retry | Intervalle |
|-------|---------------------|------------------|-----------|------------|
| `ValidatePayment` | `PaymentID` vide, `CustomerID` vide, `Amount <= 0`, devise invalide | Aucune | 0 | — |
| `AuthorizePayment` | `PaymentDeclinedError` (montant > 1M) | `TransientFailureError` | 3 | 1s → 2s → 4s |
| `CapturePayment` | Aucune | `TransientFailureError` | 3 | 1s → 2s → 4s |
| `CancelPayment` | Aucune | `TransientFailureError` | 10 | 1s (constant) |

### Simulation de latence

Chaque activité simule un délai réaliste de **3 à 5 secondes** avant de répondre. Un workflow complet prend environ **10 à 15 secondes**.

---

## Les Activités

### `ValidatePayment`

Vérifie la validité des données d'entrée.

- `PaymentID` : ne doit pas être vide
- `CustomerID` : ne doit pas être vide
- `Amount` : doit être > 0
- `Currency` : doit être XAF, EUR ou USD
- **Non-retryable** : si la validation échoue, le workflow passe directement en FAILED

### `AuthorizePayment`

Simule un appel au prestataire de paiement pour autoriser la transaction.

- Si `Amount > 1 000 000` : retourne `PaymentDeclinedError` (non-retryable, refus définitif)
- Si aléatoire < 30% : retourne `TransientFailureError` (retryable, problème réseau simulé)
- **Non-retryable** : `PaymentDeclinedError`
- **Retryable** : `TransientFailureError` (3 tentatives avec backoff exponentiel)

### `CapturePayment`

Confirme le paiement après autorisation.

- Si aléatoire < 20% : retourne `TransientFailureError` (retryable)
- **Retryable** : `TransientFailureError` (3 tentatives)
- Si échec après retries : déclenche la compensation via `CancelPayment`

### `CancelPayment`

Activité de compensation (pattern Saga) : annule la transaction si la capture échoue.

- Toujours réussit dans la simulation normale (sauf scénario `"compensation"`)
- **Retryable** : `TransientFailureError` (10 tentatives, intervalle constant 1s)
- Si la compensation échoue → FAILED critique (erreur nécessitant intervention manuelle)

---

## Scénarios d'échec simulés

Le champ `FailureScenario` (optionnel) dans `POST /payments` permet de forcer un échec à une étape spécifique.

| `FailureScenario` | Étape d'échec | Erreur | Retry ? | Résultat final |
|---|---|---|---|---|
| `""` (par défaut) | Aléatoire ou selon montant | — | — | Normal |
| `"validation"` | `ValidatePayment` | `ValidationError` | Non | FAILED |
| `"declined"` | `AuthorizePayment` | `PaymentDeclinedError` | Non | FAILED |
| `"authorization"` | `AuthorizePayment` | `TransientFailureError` | Oui (3×) | FAILED |
| `"capture"` | `CapturePayment` | `TransientFailureError` | Oui (3×) | CANCELLED (compensé) |
| `"compensation"` | `CapturePayment` + `CancelPayment` | `TransientFailureError` | Oui (3× + 10×) | FAILED (critique) |

```bash
# Validation
curl -X POST http://localhost:8081/payments \
  -H "Content-Type: application/json" \
  -d '{"PaymentID":"pay_val_fail","Amount":5000,"Currency":"XAF","CustomerID":"cus_err","FailureScenario":"validation"}'

# Décliné
curl -X POST http://localhost:8081/payments \
  -H "Content-Type: application/json" \
  -d '{"PaymentID":"pay_dec_fail","Amount":5000,"Currency":"EUR","CustomerID":"cus_err","FailureScenario":"declined"}'

# Échec temporaire (retry 3× puis fail)
curl -X POST http://localhost:8081/payments \
  -H "Content-Type: application/json" \
  -d '{"PaymentID":"pay_auth_retry","Amount":5000,"Currency":"USD","CustomerID":"cus_err","FailureScenario":"authorization"}'

# Capture échouée → compensation → CANCELLED
curl -X POST http://localhost:8081/payments \
  -H "Content-Type: application/json" \
  -d '{"PaymentID":"pay_cap_comp","Amount":5000,"Currency":"EUR","CustomerID":"cus_err","FailureScenario":"capture"}'

# Compensation échouée → FAILED critique
curl -X POST http://localhost:8081/payments \
  -H "Content-Type: application/json" \
  -d '{"PaymentID":"pay_comp_fail","Amount":5000,"Currency":"XAF","CustomerID":"cus_err","FailureScenario":"compensation"}'

# Vérifier le statut
curl http://localhost:8081/payments/pay_comp_fail
```

---

## API — Référence complète

### `POST /payments` — Créer un paiement

Démarre un workflow `ProcessPayment`.

**Body :**

```json
{
  "PaymentID": "pay_123",
  "Amount": 12500,
  "Currency": "XAF",
  "CustomerID": "cus_456",
  "FailureScenario": ""
}
```

| Champ | Type | Requis | Description |
|-------|------|--------|-------------|
| `PaymentID` | `string` | Oui | Identifiant unique du paiement (sert de Workflow ID Temporal) |
| `Amount` | `int` | Oui | Montant en plus petite unité (12500 = 125.00 XAF) |
| `Currency` | `string` | Oui | Devise : `XAF`, `EUR` ou `USD` |
| `CustomerID` | `string` | Oui | Identifiant du client |
| `FailureScenario` | `string` | Non | Scénario d'échec simulé (voir tableau ci-dessus) |

**Réponse 201 :**
```json
{
  "workflow_id": "pay_123"
}
```

**Erreurs possibles :**

| Statut | Condition |
|--------|-----------|
| 400 | JSON invalide, type incorrect, champ manquant |
| 409 | `PaymentID` déjà existant |
| 500 | Erreur serveur Temporal |

```bash
# Paiement normal
curl -X POST http://localhost:8081/payments \
  -H "Content-Type: application/json" \
  -d '{"PaymentID":"pay_normal","Amount":12500,"Currency":"XAF","CustomerID":"cus_456"}'

# Paiement avec scénario d'erreur
curl -X POST http://localhost:8081/payments \
  -H "Content-Type: application/json" \
  -d '{"PaymentID":"pay_fail","Amount":5000,"Currency":"EUR","CustomerID":"cus_err","FailureScenario":"capture"}'
```

### `GET /payments` — Lister les paiements

Retourne la liste des workflows de paiement.

**Paramètres :**

| Paramètre | Type | Défaut | Description |
|-----------|------|--------|-------------|
| `limit` | `int` | 20 | Nombre max de résultats (1-100) |

**Réponse 200 :**
```json
[
  {
    "workflow_id": "pay_123",
    "status": "COMPLETED",
    "start_time": "2026-06-30T14:00:00Z"
  }
]
```

```bash
curl http://localhost:8081/payments
curl "http://localhost:8081/payments?limit=5"
```

### `GET /payments/{workflowID}` — Consulter le statut

Interroge le workflow via Temporal Query pour obtenir le statut détaillé.

**Réponse 200 :**
```json
{
  "status": "COMPLETED",
  "details": "Payment processed successfully"
}
```

**Statuts possibles :**

| Statut | Signification |
|--------|---------------|
| `PENDING` | Workflow démarré |
| `VALIDATING` | Validation en cours |
| `AUTHORIZING` | Autorisation en cours |
| `CAPTURING` | Capture en cours |
| `COMPENSATING` | Compensation en cours |
| `COMPLETED` | Paiement réussi |
| `FAILED` | Paiement échoué |
| `CANCELLED` | Paiement annulé (compensé) |

```bash
curl http://localhost:8081/payments/pay_123
```

### `POST /payments/{workflowID}/retry` — Relancer un workflow

Reset le workflow dans Temporal et le ré-exécute depuis le début.

**Réponse 200 :**
```json
{
  "message": "Workflow 'pay_123' retried, re-execution started",
  "new_run_id": "abc123..."
}
```

```bash
# Créer un paiement qui va échouer
curl -X POST http://localhost:8081/payments \
  -H "Content-Type: application/json" \
  -d '{"PaymentID":"pay_retry","Amount":5000,"Currency":"EUR","CustomerID":"cus_err","FailureScenario":"authorization"}'

# Après échec (~15s), relancer manuellement
curl -X POST http://localhost:8081/payments/pay_retry/retry
```

---

## Validation des entrées (API)

L'API valide chaque requête `POST /payments` à plusieurs niveaux.

### Types incorrects

Si un champ n'a pas le bon type Go, l'erreur indique le champ, le type attendu et la valeur reçue.

```bash
curl -X POST http://localhost:8081/payments \
  -H "Content-Type: application/json" \
  -d '{"PaymentID":"pay_1","Amount":"abc","Currency":"XAF","CustomerID":"cus_123"}'
```

**Réponse :**
```json
{
  "error": "invalid type for field 'Amount': expected int64, got string"
}
```

### Champs inconnus

Les champs supplémentaires non définis dans `PaymentInput` sont rejetés.

```json
{
  "error": "invalid request: json: unknown field \"SomeField\""
}
```

### Validation métier

| Champ | Règle | Message d'erreur |
|-------|-------|-------------------|
| `PaymentID` | Chaîne non vide | `PaymentID is required and must be a non-empty string` |
| `Amount` | Entier positif | `Amount must be a positive integer` |
| `Currency` | XAF, EUR ou USD | `Currency 'GBP' is not supported (supported: XAF, EUR, USD)` |
| `CustomerID` | Chaîne non vide | `CustomerID is required and must be a non-empty string` |

**Réponse avec erreurs multiples :**
```json
{
  "error": "validation failed",
  "fields": [
    "Amount must be a positive integer",
    "Currency 'GBP' is not supported (supported: XAF, EUR, USD)"
  ]
}
```

### Doublon PaymentID

```bash
curl -X POST http://localhost:8081/payments \
  -H "Content-Type: application/json" \
  -d '{"PaymentID":"pay_doublon","Amount":1000,"Currency":"XAF","CustomerID":"cus_1"}'

curl -X POST http://localhost:8081/payments \
  -H "Content-Type: application/json" \
  -d '{"PaymentID":"pay_doublon","Amount":2000,"Currency":"EUR","CustomerID":"cus_2"}'
```

**Réponse 409 :**
```json
{
  "error": "a payment with PaymentID 'pay_doublon' already exists"
}
```

---

## Tests

```bash
make test
# ou
go test ./... -v
```

11 scénarios de test couverts avec le framework de test Temporal (`testsuite.WorkflowTestSuite`) :

| Test | Scénario |
|------|----------|
| `Test_SuccessfulPayment` | Parcours nominal : validate → authorize → capture → COMPLETED |
| `Test_EmptyPaymentID` | Échec validation : `PaymentID` vide → FAILED |
| `Test_InvalidCurrency` | Échec validation : devise inconnue → FAILED |
| `Test_AuthorizeTransientFailure` | Échec authorization : `TransientFailureError` → retry 3× → FAILED |
| `Test_CaptureFailsWithCompensation` | Échec capture + CancelPayment réussi → CANCELLED |
| `Test_CaptureFailsAndCompensationFails` | Échec capture + CancelPayment échoue → FAILED critique |
| `Test_FailureScenarioValidation` | `FailureScenario: "validation"` |
| `Test_FailureScenarioDeclined` | `FailureScenario: "declined"` |
| `Test_FailureScenarioAuthorization` | `FailureScenario: "authorization"` |
| `Test_FailureScenarioCapture` | `FailureScenario: "capture"` |
| `Test_FailureScenarioCompensation` | `FailureScenario: "compensation"` |

---

## Fichiers du projet

| Fichier | Rôle |
|---------|------|
| `shared.go` | Types partagés : `PaymentInput`, `PaymentStatus`, `PaymentState`, `ValidationError` |
| `payment-provider.go` | Mock du prestataire de paiement : `Authorize`, `Capture`, `Cancel` + erreurs simulées |
| `activity.go` | 4 activités : `ValidatePayment`, `AuthorizePayment`, `CapturePayment`, `CancelPayment` |
| `workflow.go` | Workflow `ProcessPayment` avec retry policies, compensation (Saga), et query handler `get_status` |
| `api/main.go` | Serveur HTTP : 4 endpoints pour l'API REST |
| `worker/main.go` | Worker Temporal : enregistre le workflow + les 4 activités |
| `workflow_test.go` | Tests unitaires avec le framework Temporal |
| `docker-compose.yml` | Infrastructure : Postgres + Temporal Server + Temporal UI |
| `Makefile` | Commandes : up, down, run-worker, run-api, test |
| `.env.example` | Variables d'environnement : `TEMPORAL_HOST`, `HTTP_PORT` |

---

## Usage de l'IA

Ce projet a été réalisé avec l'assistance de l'IA.

### Outils utilisés

- **Open Code et DeepSeek v4 Flash** — assistant principal pour la génération de code, l'analyse du projet, la révision et le débogage.

### Parties où l'IA a été utilisée

1. **Analyse du projet existant** : exploration de la structure du template MoneyTransfer initial
2. **Conception de l'architecture** : planification du passage du template existant à la solution demandée
3. **Écriture du code** : génération de l'ensemble des fichiers (shared.go, payment-provider.go, activity.go, workflow.go, api/main.go, worker/main.go, workflow_test.go)
4. **Tests** : génération des 11 scénarios de test avec le framework Temporal
5. **Documentation** : rédaction du README, diagrammes, exemples curl

### Exemples de prompts utilisés

- *"Analyse ce projet et ce fichier exercice, puis propose un plan de modification"*
- *"Écris le workflow ProcessPayment avec query handler, retry policy et compensation"*
- *"Génère les tests unitaires avec le framework Temporal test suite"*
- *"Ajoute un champ FailureScenario optionnel à PaymentInput pour permettre de simuler manuellement chaque étape d'échec"*
- *"Ajoute un endpoint GET /payments qui liste les workflows via ListWorkflow de Temporal"*

### Ce qui a été accepté tel quel

- La génération des types partagés (PaymentInput, PaymentStatus)
- Les activités (ValidatePayment, AuthorizePayment, CapturePayment, CancelPayment)
- Le workflow ProcessPayment
- La structure de l'API HTTP
- Les tests unitaires

### Ce qui a été corrigé ou adapté

- Le port PostgreSQL a été changé de 5432 à 5433 pour éviter les conflits avec d'autres instances
- Les imports Go ont été ajustés pour correspondre au module path existant (`money-transfer-project-template-go/app`)
- La gestion de la compensation a été améliorée pour distinguer "cancelled" (compensé) de "failed" (non compensé)
- L'option `WorkflowExecutionErrorWhenAlreadyStarted` a été activée pour détecter les doublons PaymentID
- La boucle de retry de `CancelPayment` a été simplifiée en utilisant `TemporalFailureError` uniformément

### Ce qui reste à approfondir

- Sérialisation des statuts pour l'API JSON (conversion camelCase vs PascalCase)
- Tests d'intégration avec un serveur Temporal réel
- Rate limiting et authentification sur l'API
- Gestion plus réaliste du prestataire de paiement (état partagé entre Authorize et Capture)

---

## Limites et améliorations possibles

- **Simulation du prestataire** : le `PaymentProvider` actuel ne maintient pas d'état entre Authorize et Capture. En production, il faudrait un identifiant de transaction partagé.
- **Monitoring** : pas de métriques Prometheus ni de tracing. Temporal fournit des métriques, mais l'API n'en expose pas.
- **Idempotence** : l'API ne gère pas la double soumission (aucun check d'idempotence sur POST /payments).
- **Configuration** : seules les variables d'environnement `TEMPORAL_HOST` et `HTTP_PORT` sont utilisées. On pourrait ajouter le namespace Temporal, le taux de défaillance du provider, etc.
- **Tests d'intégration** : les tests utilisent le Test Framework Temporal (mocké). Un test d'intégration avec un serveur Temporal réel via [temporalite](https://github.com/DataDog/temporalite) compléterait la couverture.
- **Compensation** : en cas d'échec de compensation (scénario critique), la solution retourne une erreur mais ne prévoit pas de mécanisme de rattrapage automatique.
