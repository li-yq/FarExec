// Package jobid generates public job identifiers, never credentials.
package jobid

import (
	"crypto/rand"
	"strings"
)

// Suffix returns 8 lowercase base32 characters (40 random bits).
func Suffix() string {
	return strings.ToLower(rand.Text()[:8])
}
