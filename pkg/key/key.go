package key

import (
	"github.com/iyear/tdl/core/storage/keygen"
)

func App() string {
	return keygen.New("app")
}

func Account() string {
	return keygen.New("account")
}

func Resume(fingerprint string) string {
	return keygen.New("resume", fingerprint)
}
