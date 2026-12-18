package consistency

import (
	"strings"
	"testing"

	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
)

func TestRepairKeyEvidence(t *testing.T) {
	for _, test := range []struct {
		name  string
		value string
		want  bool
	}{
		{"short key", strings.Repeat("a", 252), true},
		{"legacy prefix before multibyte rune", strings.Repeat("a", 253), false},
		{"legacy prefix at boundary", strings.Repeat("a", 256), false},
		{"complete multibyte key at boundary", strings.Repeat("界", 85) + "a", false},
		{"overlength key", strings.Repeat("a", 257), false},
	} {
		t.Run(test.name, func(t *testing.T) {
			values := []string{"tenant", test.value}
			keys := []*runtime.KeyTuple{{Values: values}}
			if got := repairKeys([]string{"tenant", "id"}, keys); (len(got) > 0) != test.want {
				t.Fatalf("repair allowed = %v, want %v", len(got) > 0, test.want)
			}
		})
	}
}
