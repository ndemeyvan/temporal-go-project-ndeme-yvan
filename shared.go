// Package app contient la logique métier du traitement de paiement :
// types partagés, workflow Temporal et activités.
package app

// PaymentTaskQueueName est le nom de la file d'attente Temporal utilisée
// par le starter et le worker pour communiquer.
const PaymentTaskQueueName = "PAYMENT_TASK_QUEUE"

// Devises supportées par l'API.
const (
	CurrencyXAF = "XAF" // Franc CFA (Afrique Centrale)
	CurrencyEUR = "EUR" // Euro
	CurrencyUSD = "USD" // Dollar américain
)

// ValidCurrencies est un ensemble des devises acceptées pour validation rapide.
var ValidCurrencies = map[string]bool{
	CurrencyXAF: true,
	CurrencyEUR: true,
	CurrencyUSD: true,
}

// Scénarios d'échec simulés, activés via le champ FailureScenario du payload.
// Chaque valeur force un échec à une étape spécifique du workflow.
const (
	FailureScenarioValidation    = "validation"    // Échoue pendant ValidatePayment
	FailureScenarioDeclined      = "declined"      // Échoue avec PaymentDeclinedError
	FailureScenarioAuthorization = "authorization" // Échoue temporairement (retry 3×)
	FailureScenarioCapture       = "capture"       // Échoue à la capture, déclenche la compensation
	FailureScenarioCompensation  = "compensation"  // Échoue à la capture ET à la compensation
)

// PaymentInput est la structure de données envoyée par le client pour créer un paiement.
type PaymentInput struct {
	PaymentID       string // Identifiant unique du paiement (sert de WorkflowID Temporal)
	Amount          int64  // Montant en plus petite unité (ex: 12500 = 125.00 XAF)
	Currency        string // Devise (XAF, EUR, USD)
	CustomerID      string // Identifiant du client chez le marchand
	FailureScenario string // Optionnel : scénario d'échec simulé
}

// PaymentStatus représente le statut courant d'un paiement dans le workflow.
type PaymentStatus string

// Statuts possibles du workflow, exposés via la query handler "get_status".
const (
	StatusPending      PaymentStatus = "PENDING"      // Workflow démarré
	StatusValidating   PaymentStatus = "VALIDATING"   // Validation en cours
	StatusAuthorizing  PaymentStatus = "AUTHORIZING"  // Autorisation en cours
	StatusCapturing    PaymentStatus = "CAPTURING"    // Capture en cours
	StatusCompensating PaymentStatus = "COMPENSATING" // Compensation en cours (remboursement)
	StatusCompleted    PaymentStatus = "COMPLETED"    // Paiement réussi
	StatusFailed       PaymentStatus = "FAILED"       // Paiement échoué définitivement
	StatusCancelled    PaymentStatus = "CANCELLED"    // Paiement annulé après compensation
)

// PaymentState est retourné par la query handler pour exposer le statut courant.
type PaymentState struct {
	Status  PaymentStatus // Statut actuel du workflow
	Details string        // Message détaillé (erreur ou confirmation)
}

// ValidationError est retournée par ValidatePayment quand les données sont invalides.
// Cette erreur est non-retryable : Temporal ne réessaye pas.
type ValidationError struct {
	Message string // Description de l'erreur de validation
}

func (e *ValidationError) Error() string {
	return e.Message
}
