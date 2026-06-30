// Package main implémente le serveur HTTP de l'API Payments.
// Expose les endpoints REST pour créer, lister, consulter et relancer des paiements.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"

	"money-transfer-project-template-go/app"
)

// loadEnvFile lit un fichier .env et définit les variables d'environnement
// si elles ne sont pas déjà définies. Évite d'ajouter une dépendance externe.
func loadEnvFile(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.SplitN(line, "=", 2)
		if len(parts) != 2 {
			continue
		}
		key := strings.TrimSpace(parts[0])
		value := strings.TrimSpace(parts[1])
		if os.Getenv(key) == "" {
			os.Setenv(key, value)
		}
	}
}

// main initialise le client Temporal, configure les routes HTTP et démarre le serveur.
// Gère l'arrêt gracieux via SIGINT/SIGTERM.
func main() {
	loadEnvFile(".env")

	temporalHost := os.Getenv("TEMPORAL_HOST")
	if temporalHost == "" {
		temporalHost = "localhost:7233"
	}
	httpPort := os.Getenv("HTTP_PORT")
	if httpPort == "" {
		httpPort = "8081"
	}

	c, err := client.Dial(client.Options{
		HostPort: temporalHost,
	})
	if err != nil {
		log.Fatalln("Unable to create Temporal client:", err)
	}
	defer c.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		writeJSON(w, http.StatusOK, map[string]interface{}{
			"service": "Payment Processing API",
			"description": "Temporal-based payment workflow orchestration",
			"usage": "Utilisez les endpoints ci-dessous pour interagir avec l'API",
			"endpoints": []map[string]string{
				{"POST /payments": "Créer un paiement. Body: {\"PaymentID\":\"...\",\"Amount\":12500,\"Currency\":\"XAF\",\"CustomerID\":\"...\"}"},
				{"POST /payments (avec échec)": "Body: {\"PaymentID\":\"...\",\"Amount\":5000,\"Currency\":\"EUR\",\"CustomerID\":\"...\",\"FailureScenario\":\"capture\"}"},
				{"GET /payments": "Lister tous les paiements"},
				{"GET /payments/{workflowID}": "Consulter le statut d'un paiement"},
				{"POST /payments/{workflowID}/retry": "Relancer manuellement un workflow échoué"},
			},
			"failure_scenarios": []map[string]string{
				{"\"validation\"": "Échoue à la validation (non-retryable)"},
				{"\"declined\"": "Échoue au refus du prestataire (non-retryable)"},
				{"\"authorization\"": "Échoue temporairement à l'autorisation (retry 3x puis fail)"},
				{"\"capture\"": "Échoue à la capture → compensation → CANCELLED"},
				{"\"compensation\"": "Échoue capture + compensation → FAILED critique"},
			},
		})
	})
	mux.HandleFunc("GET /payments", func(w http.ResponseWriter, r *http.Request) {
		handleListPayments(w, r, c)
	})
	mux.HandleFunc("POST /payments", func(w http.ResponseWriter, r *http.Request) {
		handleCreatePayment(w, r, c)
	})
	mux.HandleFunc("GET /payments/{workflowID}", func(w http.ResponseWriter, r *http.Request) {
		handleGetPayment(w, r, c)
	})
	mux.HandleFunc("POST /payments/{workflowID}/retry", func(w http.ResponseWriter, r *http.Request) {
		handleRetryPayment(w, r, c)
	})

	server := &http.Server{
		Addr:    ":" + httpPort,
		Handler: mux,
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigCh
		log.Println("Shutting down server...")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		server.Shutdown(ctx)
	}()

	log.Printf("Payment API server listening on :%s", httpPort)
	log.Printf("Temporal server: %s", temporalHost)
	if err := server.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatalln("Server error:", err)
	}
}

// handleCreatePayment gère POST /payments.
// Décode le JSON, valide les champs, démarre le workflow Temporal.
// Retourne 201 Created avec le workflow_id, ou 400/409/500 en cas d'erreur.
func handleCreatePayment(w http.ResponseWriter, r *http.Request, c client.Client) {
	var input app.PaymentInput

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&input); err != nil {
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": fmt.Sprintf("invalid type for field '%s': expected %s, got %s",
					typeErr.Field, typeErr.Type, typeErr.Value),
			})
			return
		}
		var syntaxErr *json.SyntaxError
		if errors.As(err, &syntaxErr) {
			writeJSON(w, http.StatusBadRequest, map[string]string{
				"error": "invalid JSON syntax",
			})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": fmt.Sprintf("invalid request: %s", err.Error()),
		})
		return
	}

	if errs := validatePaymentInput(input); len(errs) > 0 {
		writeJSON(w, http.StatusBadRequest, map[string]interface{}{
			"error":  "validation failed",
			"fields": errs,
		})
		return
	}

	options := client.StartWorkflowOptions{
		ID:                                      input.PaymentID,
		TaskQueue:                               app.PaymentTaskQueueName,
		WorkflowExecutionErrorWhenAlreadyStarted: true,
	}

	we, err := c.ExecuteWorkflow(
		context.Background(),
		options,
		app.ProcessPayment,
		input,
	)
	if err != nil {
		var alreadyStarted *serviceerror.WorkflowExecutionAlreadyStarted
		if errors.As(err, &alreadyStarted) {
			writeJSON(w, http.StatusConflict, map[string]string{
				"error": fmt.Sprintf("a payment with PaymentID '%s' already exists", input.PaymentID),
			})
			return
		}
		log.Printf("Failed to start workflow: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to start workflow"})
		return
	}

	log.Printf("Started workflow %s for payment %s (amount=%d %s)",
		we.GetID(), input.PaymentID, input.Amount, input.Currency)

	writeJSON(w, http.StatusCreated, map[string]string{
		"workflow_id": we.GetID(),
	})
}

// validatePaymentInput vérifie les champs obligatoires et la devise.
// Retourne une liste de messages d'erreur (vide si tout est valide).
func validatePaymentInput(input app.PaymentInput) []string {
	var errs []string

	if input.PaymentID == "" {
		errs = append(errs, "PaymentID is required and must be a non-empty string")
	}
	if input.Amount <= 0 {
		errs = append(errs, "Amount must be a positive integer")
	}
	if input.Currency == "" {
		errs = append(errs, "Currency is required")
	} else if !app.ValidCurrencies[input.Currency] {
		errs = append(errs, fmt.Sprintf("Currency '%s' is not supported (supported: XAF, EUR, USD)", input.Currency))
	}
	if input.CustomerID == "" {
		errs = append(errs, "CustomerID is required and must be a non-empty string")
	}

	return errs
}

// handleGetPayment gère GET /payments/{workflowID}.
// Interroge le workflow Temporal via la query "get_status".
func handleGetPayment(w http.ResponseWriter, r *http.Request, c client.Client) {
	workflowID := r.PathValue("workflowID")
	if workflowID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "workflow_id is required"})
		return
	}

	resp, err := c.QueryWorkflow(context.Background(), workflowID, "", "get_status")
	if err != nil {
		log.Printf("Failed to query workflow %s: %v", workflowID, err)
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "workflow not found"})
		return
	}

	var state app.PaymentState
	if err := resp.Get(&state); err != nil {
		log.Printf("Failed to decode status for workflow %s: %v", workflowID, err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to decode status"})
		return
	}

	log.Printf("Queried workflow %s: status=%s", workflowID, state.Status)

	writeJSON(w, http.StatusOK, state)
}

// handleRetryPayment gère POST /payments/{workflowID}/retry.
// Réinitialise le workflow Temporal (ResetWorkflowExecution) pour relancer le paiement.
func handleRetryPayment(w http.ResponseWriter, r *http.Request, c client.Client) {
	workflowID := r.PathValue("workflowID")

	iter := c.GetWorkflowHistory(r.Context(), workflowID, "", false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)

	var firstTaskCompletedEventID int64
	for iter.HasNext() {
		event, err := iter.Next()
		if err != nil {
			break
		}
		if event.EventType == enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
			firstTaskCompletedEventID = event.EventId
			break
		}
	}

	if firstTaskCompletedEventID == 0 {
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": fmt.Sprintf("workflow '%s' not found", workflowID),
		})
		return
	}

	resp, err := c.ResetWorkflowExecution(r.Context(), &workflowservice.ResetWorkflowExecutionRequest{
		Namespace: "default",
		WorkflowExecution: &commonpb.WorkflowExecution{
			WorkflowId: workflowID,
		},
		Reason:                  "manual retry via API",
		WorkflowTaskFinishEventId: firstTaskCompletedEventID,
		RequestId:               workflowID + "-retry",
	})
	if err != nil {
		log.Printf("Failed to retry workflow %s: %v", workflowID, err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": fmt.Sprintf("failed to retry workflow: %s", err.Error()),
		})
		return
	}

	log.Printf("Workflow %s retried: new run ID = %s", workflowID, resp.RunId)

	writeJSON(w, http.StatusOK, map[string]interface{}{
		"message":    fmt.Sprintf("Workflow '%s' retried, re-execution started", workflowID),
		"new_run_id": resp.RunId,
	})
}

// handleListPayments gère GET /payments.
// Liste toutes les exécutions de workflow avec leur statut et date de début.
// Supporte le paramètre optionnel ?limit (max 100, défaut 20).
func handleListPayments(w http.ResponseWriter, r *http.Request, c client.Client) {
	limit := 20
	if l := r.URL.Query().Get("limit"); l != "" {
		if parsed, err := strconv.Atoi(l); err == nil && parsed > 0 && parsed <= 100 {
			limit = parsed
		}
	}

	request := &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: "default",
		Query:     fmt.Sprintf("TaskQueue = '%s'", app.PaymentTaskQueueName),
		PageSize:  int32(limit),
	}

	resp, err := c.ListWorkflow(context.Background(), request)
	if err != nil {
		log.Printf("Failed to list workflows: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "failed to list workflows"})
		return
	}

	type workflowItem struct {
		WorkflowID string `json:"workflow_id"`
		Status     string `json:"status"`
		StartTime  string `json:"start_time"`
	}

	items := make([]workflowItem, 0, len(resp.Executions))
	for _, exec := range resp.Executions {
		statusStr := enums.WorkflowExecutionStatus_name[int32(exec.Status)]
		// Strip the common prefix for readability
		shortStatus := statusStr
		if len(shortStatus) > 26 {
			shortStatus = shortStatus[26:]
		}

		startTime := ""
		if exec.StartTime != nil {
			startTime = exec.StartTime.AsTime().Format(time.RFC3339)
		}

		items = append(items, workflowItem{
			WorkflowID: exec.Execution.WorkflowId,
			Status:     shortStatus,
			StartTime:  startTime,
		})
	}

	writeJSON(w, http.StatusOK, items)
}

// writeJSON est une fonction utilitaire qui écrit une réponse HTTP au format JSON
// avec le Content-Type approprié.
func writeJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(data)
}
