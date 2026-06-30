// Package app contient la logique métier du traitement de paiement :
// types partagés, workflow Temporal et activités.
package app

import "math/rand"

// TransientFailureError simule une panne temporaire du prestataire (timeout, indisponibilité).
// Cette erreur est retryable : Temporal réessaie avec backoff exponentiel.
type TransientFailureError struct{}

func (e *TransientFailureError) Error() string {
	return "TransientFailureError"
}

// PaymentDeclinedError indique que le prestataire a refusé le paiement
// (ex : fonds insuffisants, plafond dépassé). Cette erreur est non-retryable.
type PaymentDeclinedError struct{}

func (e *PaymentDeclinedError) Error() string {
	return "PaymentDeclinedError"
}

// PaymentProvider simule un prestataire de paiement externe (ex : Stripe, PayPal).
// Chaque méthode expose un comportement non-déterministe (échec aléatoire) pour tester
// la robustesse du workflow Temporal.
type PaymentProvider struct {
	Hostname string // Hôte du prestataire simulé
}

// NewPaymentProvider crée une nouvelle instance de PaymentProvider.
func NewPaymentProvider() PaymentProvider {
	return PaymentProvider{Hostname: "provider.example.com"}
}

// Authorize simule l'autorisation d'un paiement auprès du prestataire.
// Déclenche une erreur TransientFailure avec 30% de chance.
// Si le montant dépasse 1 000 000, retourne PaymentDeclinedError.
func (p PaymentProvider) Authorize(amount int64) error {
	if amount > 1_000_000 {
		return &PaymentDeclinedError{}
	}
	if rand.Float64() < 0.3 {
		return &TransientFailureError{}
	}
	return nil
}

// Capture simule la capture (débit effectif) d'un paiement autorisé.
// Déclenche une erreur TransientFailure avec 20% de chance.
func (p PaymentProvider) Capture() error {
	if rand.Float64() < 0.2 {
		return &TransientFailureError{}
	}
	return nil
}

// Cancel simule l'annulation/remboursement d'un paiement accepté.
// Ne déclenche jamais d'erreur aléatoire (fiable dans ce mock).
func (p PaymentProvider) Cancel() error {
	return nil
}
