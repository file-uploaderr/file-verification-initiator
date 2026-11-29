package main

import (
	"fmt"

	"github.com/file-uploaderr/file-verification-initiator/internal/hash"
	"github.com/file-uploaderr/file-verification-initiator/internal/verification"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

func main() {
	c, err := client.Dial(client.Options{})
	if err != nil {
		fmt.Printf("Unable to create client:%v\n", err)
	}

	defer c.Close()

	w := worker.New(c, "my-task-queue", worker.Options{})
	w.RegisterWorkflow(verification.FileWorkflow)
	w.RegisterActivity(hash.Verify)

	err = w.Run(worker.InterruptCh())
	if err != nil {
		fmt.Printf("Unable to start worker:%v\n", err)
	}
}
