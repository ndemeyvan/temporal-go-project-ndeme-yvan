package app

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

func Test_SuccessfulPayment(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	input := PaymentInput{
		PaymentID:  "pay_123",
		Amount:     12500,
		Currency:   CurrencyXAF,
		CustomerID: "cus_456",
	}

	env.OnActivity(ValidatePayment, mock.Anything, input).Return("validated", nil)
	env.OnActivity(AuthorizePayment, mock.Anything, input).Return("authorized", nil)
	env.OnActivity(CapturePayment, mock.Anything, input).Return("captured", nil)

	env.ExecuteWorkflow(ProcessPayment, input)

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())
}

func Test_EmptyPaymentID(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	input := PaymentInput{
		PaymentID:  "",
		Amount:     12500,
		Currency:   CurrencyXAF,
		CustomerID: "cus_456",
	}

	env.OnActivity(ValidatePayment, mock.Anything, input).Return("", &ValidationError{Message: "payment_id is required"})

	env.ExecuteWorkflow(ProcessPayment, input)

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
}

func Test_InvalidCurrency(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	input := PaymentInput{
		PaymentID:  "pay_456",
		Amount:     5000,
		Currency:   "INVALID",
		CustomerID: "cus_789",
	}

	env.OnActivity(ValidatePayment, mock.Anything, input).Return("", &ValidationError{Message: "invalid currency: INVALID"})

	env.ExecuteWorkflow(ProcessPayment, input)

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
}

func Test_AuthorizeTransientFailure(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	input := PaymentInput{
		PaymentID:  "pay_789",
		Amount:     5000,
		Currency:   CurrencyEUR,
		CustomerID: "cus_101",
	}

	env.OnActivity(ValidatePayment, mock.Anything, input).Return("validated", nil)
	env.OnActivity(AuthorizePayment, mock.Anything, input).Return("", &TransientFailureError{})

	env.ExecuteWorkflow(ProcessPayment, input)

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
}

func Test_CaptureFailsWithCompensation(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	input := PaymentInput{
		PaymentID:  "pay_999",
		Amount:     20000,
		Currency:   CurrencyUSD,
		CustomerID: "cus_202",
	}

	env.OnActivity(ValidatePayment, mock.Anything, input).Return("validated", nil)
	env.OnActivity(AuthorizePayment, mock.Anything, input).Return("authorized", nil)
	env.OnActivity(CapturePayment, mock.Anything, input).Return("", errors.New("capture failed"))
	env.OnActivity(CancelPayment, mock.Anything, input).Return("cancelled", nil)

	env.ExecuteWorkflow(ProcessPayment, input)

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
}

func Test_CaptureFailsAndCompensationFails(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	input := PaymentInput{
		PaymentID:  "pay_111",
		Amount:     30000,
		Currency:   CurrencyXAF,
		CustomerID: "cus_303",
	}

	env.OnActivity(ValidatePayment, mock.Anything, input).Return("validated", nil)
	env.OnActivity(AuthorizePayment, mock.Anything, input).Return("authorized", nil)
	env.OnActivity(CapturePayment, mock.Anything, input).Return("", errors.New("capture failed"))
	env.OnActivity(CancelPayment, mock.Anything, input).Return("", errors.New("cancel failed"))

	env.ExecuteWorkflow(ProcessPayment, input)

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
}

func Test_FailureScenarioValidation(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	input := PaymentInput{
		PaymentID:       "pay_scenario_val",
		Amount:          1000,
		Currency:        CurrencyEUR,
		CustomerID:      "cus_scenario",
		FailureScenario: FailureScenarioValidation,
	}

	env.OnActivity(ValidatePayment, mock.Anything, input).Return("", &ValidationError{Message: "simulated validation failure"})

	env.ExecuteWorkflow(ProcessPayment, input)

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
}

func Test_FailureScenarioDeclined(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	input := PaymentInput{
		PaymentID:       "pay_scenario_dec",
		Amount:          1000,
		Currency:        CurrencyEUR,
		CustomerID:      "cus_scenario",
		FailureScenario: FailureScenarioDeclined,
	}

	env.OnActivity(ValidatePayment, mock.Anything, input).Return("validated", nil)
	env.OnActivity(AuthorizePayment, mock.Anything, input).Return("", &PaymentDeclinedError{})

	env.ExecuteWorkflow(ProcessPayment, input)

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
}

func Test_FailureScenarioAuthorization(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	input := PaymentInput{
		PaymentID:       "pay_scenario_auth",
		Amount:          1000,
		Currency:        CurrencyEUR,
		CustomerID:      "cus_scenario",
		FailureScenario: FailureScenarioAuthorization,
	}

	env.OnActivity(ValidatePayment, mock.Anything, input).Return("validated", nil)
	env.OnActivity(AuthorizePayment, mock.Anything, input).Return("", &TransientFailureError{})

	env.ExecuteWorkflow(ProcessPayment, input)

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
}

func Test_FailureScenarioCapture(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	input := PaymentInput{
		PaymentID:       "pay_scenario_cap",
		Amount:          1000,
		Currency:        CurrencyEUR,
		CustomerID:      "cus_scenario",
		FailureScenario: FailureScenarioCapture,
	}

	env.OnActivity(ValidatePayment, mock.Anything, input).Return("validated", nil)
	env.OnActivity(AuthorizePayment, mock.Anything, input).Return("authorized", nil)
	env.OnActivity(CapturePayment, mock.Anything, input).Return("", &TransientFailureError{})
	env.OnActivity(CancelPayment, mock.Anything, input).Return("cancelled", nil)

	env.ExecuteWorkflow(ProcessPayment, input)

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
}

func Test_FailureScenarioCompensation(t *testing.T) {
	testSuite := &testsuite.WorkflowTestSuite{}
	env := testSuite.NewTestWorkflowEnvironment()

	input := PaymentInput{
		PaymentID:       "pay_scenario_comp",
		Amount:          1000,
		Currency:        CurrencyEUR,
		CustomerID:      "cus_scenario",
		FailureScenario: FailureScenarioCompensation,
	}

	env.OnActivity(ValidatePayment, mock.Anything, input).Return("validated", nil)
	env.OnActivity(AuthorizePayment, mock.Anything, input).Return("authorized", nil)
	env.OnActivity(CapturePayment, mock.Anything, input).Return("", &TransientFailureError{})
	env.OnActivity(CancelPayment, mock.Anything, input).Return("", &TransientFailureError{})

	env.ExecuteWorkflow(ProcessPayment, input)

	require.True(t, env.IsWorkflowCompleted())
	require.Error(t, env.GetWorkflowError())
}
