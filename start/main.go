// package main

// import (
// 	"context"
// 	"fmt"

// 	"go.temporal.io/sdk/client"
// )

// func main() {
// 	c, err := client.Dial(client.Options{})
// 	if err != nil {
// 		fmt.Printf("Unable to create client:%v\n", err)
// 	}

// 	defer c.Close()

// 	options := client.StartWorkflowOptions{
// 		ID:        "test workflow",
// 		TaskQueue: "my-task-queue",
// 	}

// 	we, err := c.ExecuteWorkflow(context.Background(), options, "FileWorkflow", "testing workflow code")
// 	if err != nil {
// 		fmt.Printf("Unable to execute workflow:%v", err)
// 	}

// 	fmt.Println("Started workflow", "workflowID", we.GetID(), "RunID", we.GetRunID())

// 	var result string

// 	err = we.Get(context.Background(), &result)
// 	if err != nil {
// 		fmt.Printf("Unable to get workflow result:%v\n", err)
// 	}

// 	fmt.Println("Workflow Result", result)
// }
