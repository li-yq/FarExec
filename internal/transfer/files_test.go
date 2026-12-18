package transfer

import "testing"

func TestValidateFiles(t *testing.T) {
	valid := []string{".", "-C", "--overwrite", "*.csv", "some dir/a #1%.txt", "line\nbreak", "x/%2e%2e", "./x//y/", ".../z", `dir/..\file`}
	if err := ValidateFiles(valid); err != nil {
		t.Fatalf("literal paths rejected: %v", err)
	}
	for _, files := range [][]string{
		nil, {}, {""}, {"/"}, {"/file"}, {"//file"}, {"a\x00b"},
		{".."}, {"../file"}, {"file/.."}, {"a//../b"}, {"ok", "a/../b"},
	} {
		if err := ValidateFiles(files); err == nil {
			t.Errorf("ValidateFiles(%q) succeeded", files)
		}
	}
}
