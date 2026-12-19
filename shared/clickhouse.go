package shared

import "strconv"

// ChunkGrant contains exact immutable submission paths. A redelivery cannot
// spend the same budget on a different chunk or the next attempt.
type ChunkGrant map[string]bool

type BackgroundLoad struct {
	Counts           []int
	MaxChunksPerPass int
}

func Submission(key string, n int) string {
	if n == 1 {
		return key + ".submitted"
	}
	return key + ".submitted-" + strconv.Itoa(n)
}

// Recovered authorizes a fresh claim only for the reconciled attempt.
func Recovered(key string, n int) string {
	return key + ".recovered-" + strconv.Itoa(n)
}
