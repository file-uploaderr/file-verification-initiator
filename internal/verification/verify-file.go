package verification

import (
	"time"

	"github.com/file-uploaderr/file-verification-initiator/internal/hash"
	"go.temporal.io/sdk/workflow"
)

func FileWorkflow(ctx workflow.Context, name string) (string, error) {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: time.Second * 10,
	}

	ctx = workflow.WithActivityOptions(ctx, ao)

	var result string
	err := workflow.ExecuteActivity(ctx, hash.Verify, name).Get(ctx, &result)
	if err != nil {
		return "", err
	}
	return result, nil
}
