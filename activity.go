// Package app contient la logique métier du traitement de paiement :
// types partagés, workflow Temporal et activités.
package app

import (
	"context"
	"log"
	"math/rand"
	"time"
)

// simulateDelay ajoute une latence aléatoire de 3 à 5 secondes pour simuler
// le temps de réponse d'un prestataire externe.
func simulateDelay() {
	delay := time.Duration(3000+rand.Intn(2001)) * time.Millisecond
	time.Sleep(delay)
}

// ValidatePayment vérifie la validité des données d'entrée.
// Simule un délai de 3 à 5 secondes (latence métier).
// En cas de scénario "validation", retourne une ValidationError.
func ValidatePayment(ctx context.Context, input PaymentInput) (string, error) {
	log.Printf("Validating payment %s (amount=%d %s, customer=%s)",
		input.PaymentID, input.Amount, input.Currency, input.CustomerID)

	simulateDelay()

	if input.FailureScenario == FailureScenarioValidation {
		return "", &ValidationError{Message: "simulated validation failure"}
	}
	if input.PaymentID == "" {
		return "", &ValidationError{Message: "payment_id is required"}
	}
	if input.CustomerID == "" {
		return "", &ValidationError{Message: "customer_id is required"}
	}
	if input.Amount <= 0 {
		return "", &ValidationError{Message: "amount must be positive"}
	}
	if !ValidCurrencies[input.Currency] {
		return "", &ValidationError{Message: "invalid currency: " + input.Currency}
	}

	log.Printf("Payment %s validated successfully", input.PaymentID)
	return "validated", nil
}

// AuthorizePayment demande l'autorisation du paiement au prestataire.
// Simule un délai de 3 à 5 secondes.
// En cas de scénario "authorization", échoue avec une panne transitoire retryable.
// En cas de scénario "declined", refuse le paiement définitivement.
func AuthorizePayment(ctx context.Context, input PaymentInput) (string, error) {
	log.Printf("Authorizing payment %s of %d %s", input.PaymentID, input.Amount, input.Currency)

	simulateDelay()

	switch input.FailureScenario {
	case FailureScenarioDeclined:
		return "", &PaymentDeclinedError{}
	case FailureScenarioAuthorization:
		return "", &TransientFailureError{}
	}

	provider := NewPaymentProvider()
	err := provider.Authorize(input.Amount)
	if err != nil {
		log.Printf("Authorization failed for payment %s: %v", input.PaymentID, err)
		return "", err
	}

	log.Printf("Payment %s authorized successfully", input.PaymentID)
	return "authorized", nil
}

// CapturePayment exécute le débit effectif du paiement autorisé.
// Simule un délai de 3 à 5 secondes.
// En cas de scénario "capture" ou "compensation", provoque une panne transitoire
// qui déclenchera la compensation (appel à CancelPayment).
func CapturePayment(ctx context.Context, input PaymentInput) (string, error) {
	log.Printf("Capturing payment %s of %d %s", input.PaymentID, input.Amount, input.Currency)

	simulateDelay()

	if input.FailureScenario == FailureScenarioCapture || input.FailureScenario == FailureScenarioCompensation {
		return "", &TransientFailureError{}
	}

	provider := NewPaymentProvider()
	err := provider.Capture()
	if err != nil {
		log.Printf("Capture failed for payment %s: %v", input.PaymentID, err)
		return "", err
	}

	log.Printf("Payment %s captured successfully", input.PaymentID)
	return "captured", nil
}

// CancelPayment annule / rembourse un paiement précédemment autorisé.
// Simule un délai de 3 à 5 secondes.
// En cas de scénario "compensation", échoue pour tester la robustesse
// du mécanisme de compensation (retry 10× max).
func CancelPayment(ctx context.Context, input PaymentInput) (string, error) {
	log.Printf("Cancelling payment %s of %d %s", input.PaymentID, input.Amount, input.Currency)

	simulateDelay()

	if input.FailureScenario == FailureScenarioCompensation {
		return "", &TransientFailureError{}
	}

	provider := NewPaymentProvider()
	err := provider.Cancel()
	if err != nil {
		log.Printf("Cancellation failed for payment %s: %v", input.PaymentID, err)
		return "", err
	}

	log.Printf("Payment %s cancelled successfully", input.PaymentID)
	return "cancelled", nil
}
