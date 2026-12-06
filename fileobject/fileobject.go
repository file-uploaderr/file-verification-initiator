package fileobject

import "encoding/hex"

type FileObject struct {
	ObjectKey string
	ID        int64
	SHA256    string
}

func NewFileObject(objectKey string, id int64, sha256 []byte) FileObject {
	return FileObject{
		ObjectKey: objectKey,
		ID:        id,
		SHA256:    hex.EncodeToString(sha256),
	}
}
