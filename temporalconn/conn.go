package temporalconn

import (
	"github.com/file-uploaderr/file-verification-initiator/errmsg"
	"go.temporal.io/sdk/client"
)

type temporalConn struct {
	Client           client.Client
	WorkflowOptionFn func(workflowID string) client.StartWorkflowOptions
}

func SetupTemporalConnection() (temporalConn, error) {
	c, err := client.Dial(client.Options{})
	if err != nil {
		return temporalConn{}, errmsg.ErrMsg{
			Err:     err,
			Message: "unable to create connection to temporal: %v",
		}
	}

	optionsFn := func(workflowID string) client.StartWorkflowOptions {
		return client.StartWorkflowOptions{
			ID:        workflowID,
			TaskQueue: "my-task-queue",
		}
	}

	return temporalConn{
		Client:           c,
		WorkflowOptionFn: optionsFn,
	}, nil
}
