package scheduler

import (
	"crypto/rand"
	"encoding/hex"
)

func defaultID() string {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return hex.EncodeToString([]byte("scheduler-fallback"))
	}
	return hex.EncodeToString(buf[:])
}
