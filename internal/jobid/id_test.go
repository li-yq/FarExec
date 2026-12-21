package jobid

import (
	"regexp"
	"testing"
)

func TestSuffix(t *testing.T) {
	valid := regexp.MustCompile("^[a-z2-7]{8}$")
	for range 100 {
		if id := Suffix(); !valid.MatchString(id) {
			t.Fatalf("invalid job suffix %q", id)
		}
	}
}
