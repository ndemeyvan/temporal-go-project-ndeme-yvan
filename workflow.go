// Package app contient la logique métier du traitement de paiement :
// types partagés, workflow Temporal et activités.
package app

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// ProcessPayment est le workflow Temporal principal qui orchestre le cycle de vie d'un paiement :
// validation → autorisation → capture (ou compensation en cas d'échec).
// Expose un query handler "get_status" pour interroger l'état courant.
func ProcessPayment(ctx workflow.Context, input PaymentInput) error {
	logger := workflow.GetLogger(ctx)

	state := PaymentState{
		Status:  StatusPending,
		Details: "Payment workflow started",
	}

	err := workflow.SetQueryHandler(ctx, "get_status", func() (PaymentState, error) {
		return state, nil
	})
	if err != nil {
		return err
	}

	state.Status = StatusValidating
	state.Details = "Validating payment data"

	validateOpts := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			MaximumAttempts: 1,
		},
	}
	validateCtx := workflow.WithActivityOptions(ctx, validateOpts)

	var result string
	err = workflow.ExecuteActivity(validateCtx, ValidatePayment, input).Get(ctx, &result)
	if err != nil {
		state.Status = StatusFailed
		state.Details = "Validation failed: " + err.Error()
		logger.Error("Payment validation failed", "error", err)
		return err
	}
	logger.Info("Payment validated", "result", result)

	state.Status = StatusAuthorizing
	state.Details = "Authorizing payment with provider"

	authOpts := workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:        time.Second,
			BackoffCoefficient:     2.0,
			MaximumInterval:        10 * time.Second,
			MaximumAttempts:        3,
			NonRetryableErrorTypes: []string{"PaymentDeclinedError"},
		},
	}
	authCtx := workflow.WithActivityOptions(ctx, authOpts)

	err = workflow.ExecuteActivity(authCtx, AuthorizePayment, input).Get(ctx, &result)
	if err != nil {
		state.Status = StatusFailed
		state.Details = "Authorization failed: " + err.Error()
		logger.Error("Payment authorization failed", "error", err)
		return err
	}
	logger.Info("Payment authorized", "result", result)

	state.Status = StatusCapturing
	state.Details = "Capturing payment"

	captureOpts := workflow.ActivityOptions{
		StartToCloseTimeout: 30 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{
			InitialInterval:    time.Second,
			BackoffCoefficient: 2.0,
			MaximumInterval:    10 * time.Second,
			MaximumAttempts:    3,
		},
	}
	captureCtx := workflow.WithActivityOptions(ctx, captureOpts)

	err = workflow.ExecuteActivity(captureCtx, CapturePayment, input).Get(ctx, &result)
	if err != nil {
		state.Status = StatusCompensating
		state.Details = "Capture failed, initiating compensation"
		logger.Error("Payment capture failed, initiating compensation", "error", err)

		cancelOpts := workflow.ActivityOptions{
			StartToCloseTimeout: 30 * time.Second,
			RetryPolicy: &temporal.RetryPolicy{
				InitialInterval:    time.Second,
				BackoffCoefficient: 1.0,
				MaximumAttempts:    10,
			},
		}
		cancelCtx := workflow.WithActivityOptions(ctx, cancelOpts)

		cancelErr := workflow.ExecuteActivity(cancelCtx, CancelPayment, input).Get(ctx, &result)
		if cancelErr != nil {
			state.Status = StatusFailed
			state.Details = "Critical: capture failed and compensation also failed"
			logger.Error("Compensation failed after capture failure", "captureError", err, "cancelError", cancelErr)
			return temporal.NewApplicationError(
				"Payment failed and compensation also failed",
				"CriticalCompensationError",
				cancelErr,
			)
		}

		state.Status = StatusCancelled
		state.Details = "Payment cancelled after capture failure"
		logger.Info("Payment cancelled after compensation")
		return temporal.NewApplicationError(
			"Payment capture failed, compensation completed",
			"PaymentFailedWithCompensation",
			err,
		)
	}
	logger.Info("Payment captured", "result", result)

	state.Status = StatusCompleted
	state.Details = "Payment processed successfully"
	logger.Info("Payment completed successfully")
	return nil
}
