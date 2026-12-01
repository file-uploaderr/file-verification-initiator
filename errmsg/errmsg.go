package errmsg

type ErrMsg struct {
	Err     error
	Message string
}

func (errorMessage ErrMsg) Error() string {
	return errorMessage.Message
}

func (errorMessage ErrMsg) Unwrap() error {
	return errorMessage.Err
}
