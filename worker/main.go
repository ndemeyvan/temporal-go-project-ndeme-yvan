// Package main implémente le Worker Temporal qui exécute les activités
// et le workflow ProcessPayment sur la file PAYMENT_TASK_QUEUE.
package main

import (
	"log"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"

	"money-transfer-project-template-go/app"
)

// main initialise un client Temporal, crée un worker sur PAYMENT_TASK_QUEUE,
// enregistre le workflow et les activités, puis écoute jusqu'à interruption.
func main() {
	c, err := client.Dial(client.Options{})
	if err != nil {
		log.Fatalln("Unable to create Temporal client.", err)
	}
	defer c.Close()

	w := worker.New(c, app.PaymentTaskQueueName, worker.Options{})

	w.RegisterWorkflow(app.ProcessPayment)
	w.RegisterActivity(app.ValidatePayment)
	w.RegisterActivity(app.AuthorizePayment)
	w.RegisterActivity(app.CapturePayment)
	w.RegisterActivity(app.CancelPayment)

	log.Println("Worker started, listening on task queue:", app.PaymentTaskQueueName)
	err = w.Run(worker.InterruptCh())
	if err != nil {
		log.Fatalln("unable to start Worker", err)
	}
}
