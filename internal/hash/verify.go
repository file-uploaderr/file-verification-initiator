package hash

import (
	"context"
	"fmt"
)

func Verify(ctx context.Context, name string) (string, error) {
	return fmt.Sprintf("Verifying sha256...%s", name), nil
}
