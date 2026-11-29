package main

import (
	"context"
	"fmt"
	"os"

	"github.com/file-uploaderr/file-verification-initiator/internal/verification"
	"go.temporal.io/sdk/client"
)

func main() {
	c, err := client.Dial(client.Options{})
	if err != nil {
		fmt.Printf("Unable to create client:%v\n", err)
	}

	defer c.Close()

	options := client.StartWorkflowOptions{
		ID:        "test workflow",
		TaskQueue: "my-task-queue",
	}

	we, err := c.ExecuteWorkflow(context.Background(), options, verification.FileWorkflow, os.Args[1])
	if err != nil {
		fmt.Printf("Unable to execute workflow:%v", err)
	}

	fmt.Println("Started workflow", "workflowID", we.GetID(), "RunID", we.GetRunID())

	var result string

	err = we.Get(context.Background(), &result)
	if err != nil {
		fmt.Printf("Unable to get workflow result:%v\n", err)
	}

	fmt.Println("Workflow Result", result)
}
