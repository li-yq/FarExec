package resource

import "testing"

func TestParseAndString(t *testing.T) {
	tests := []struct {
		raw       string
		want      URI
		canonical string
	}{
		{raw: "remote://alpha", want: URI{Remote: "alpha"}},
		{raw: "remote://a.1_b-c", want: URI{Remote: "a.1_b-c"}},
		{raw: "remote://Prep.A_b-0@alpha", want: URI{Remote: "alpha", Instance: "Prep.A_b-0"}},
		{raw: "remote://prep@alpha/", want: URI{Remote: "alpha", Instance: "prep", Path: "/"}},
		{raw: "remote://prep@alpha/workspace/src/main.py", want: URI{Remote: "alpha", Instance: "prep", Path: "/workspace/src/main.py"}},
		{raw: "remote://prep@alpha/dir//file/", want: URI{Remote: "alpha", Instance: "prep", Path: "/dir//file/"}},
		{raw: "file:///", want: URI{Path: "/"}},
		{raw: "file:///path/to/project", want: URI{Path: "/path/to/project"}},
		{
			raw:       "remote://Prep@alpha/目录/a b%3f%23%25+@",
			want:      URI{Remote: "alpha", Instance: "Prep", Path: "/目录/a b?#%+@"},
			canonical: "remote://Prep@alpha/%E7%9B%AE%E5%BD%95/a%20b%3F%23%25+@",
		},
		{raw: "file:///tmp/%E6%96%87%20%252F%252e%252e", want: URI{Path: "/tmp/文 %2F%2e%2e"}},
		{raw: "file:///tmp/a%5Cb%0Ac", want: URI{Path: "/tmp/a\\b\nc"}},
	}
	for _, tt := range tests {
		t.Run(tt.raw, func(t *testing.T) {
			got, err := Parse(tt.raw)
			if err != nil || got != tt.want {
				t.Fatalf("Parse(%q) = %#v, %v, want %#v", tt.raw, got, err, tt.want)
			}
			want := tt.canonical
			if want == "" {
				want = tt.raw
			}
			if formatted := tt.want.String(); formatted != want {
				t.Fatalf("String() = %q, want %q", formatted, want)
			}
			if roundTrip, err := Parse(got.String()); err != nil || roundTrip != got {
				t.Fatalf("round trip = %#v, %v, want %#v", roundTrip, err, got)
			}
		})
	}
}

func TestParseInvalid(t *testing.T) {
	for _, raw := range []string{
		"", "job://prep@alpha/id", "remote:/alpha", "remote://", "remote:///",
		"remote://Alpha", "remote://Prep@ALPHA", "remote://é", "remote://-alpha", "remote://%61lpha",
		"remote://@alpha", "remote://prep@", "remote://_prep@alpha", "remote://预备@alpha", "remote://Pr%65p@alpha",
		"remote://prep:password@alpha", "remote://prep@alpha:22", "remote://prep@foo@alpha",
		"remote://alpha/", "remote://alpha/file", "remote://alpha?", "remote://prep@alpha/path#",
		"file:/tmp", "file://tmp", "file://localhost/tmp", "file://", "file:///tmp?query", "file:///tmp#frag",
		"remote://prep@alpha/../x", "remote://prep@alpha/a/../x", "remote://prep@alpha/./x",
		"remote://prep@alpha/a/%2e./x", "file:///%2E%2E/x", "file:///a%2Fb", "remote://prep@alpha/a%2fb",
		"file:///a\x00b", "file:///a%00b", "file:///a\nb", "file:///a\xffb", "file:///%FF", "file:///%E6%96",
		"file:///a%", "file:///a%0", "file:///a%GG",
	} {
		t.Run(raw, func(t *testing.T) {
			if got, err := Parse(raw); err == nil || got != (URI{}) {
				t.Fatalf("Parse(%q) = %#v, %v, want zero URI and error", raw, got, err)
			}
		})
	}
}
