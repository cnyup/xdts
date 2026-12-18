package engine

import (
	"strings"
	"testing"

	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	value "xdts.io/mysql/proto/value/v1alpha1"
)

func TestVerifyKeyIdentity(t *testing.T) {
	for _, tc := range []struct {
		name string
		text string
		safe bool
	}{
		{"boundary", strings.Repeat("a", 256), true},
		{"ascii overflow", strings.Repeat("a", 257), false},
		{"utf8 overflow", strings.Repeat("界", 86), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := verifyHasher{shape: verifyShape{families: []string{runtime.VerifyFamilyText, runtime.VerifyFamilyText}, keys: []int{0, 1}}, canon: make([]string, 2)}
			text := func(s string) *value.SQLValue {
				return &value.SQLValue{Value: &value.SQLValue_StringValue{StringValue: s}}
			}
			values := []*value.SQLValue{text("tenant"), text(tc.text)}
			image := h.image(values, true)
			if image.rowHash != h.image(values, false).rowHash {
				t.Fatal("key display altered digest")
			}
			rows := []*runtime.VerifyRow{{Key: image.key, KeyHash: image.keyHash, RowHash: image.rowHash}}
			for _, result := range []verifyClassification{classifyVerifyRows(rows, nil, 1), classifyVerifyRows(nil, rows, 1)} {
				keys := append(result.sourceOnlyKeys, result.targetOnlyKeys...)
				if result.sourceOnly+result.targetOnly != 1 || (len(keys) != 0) != tc.safe {
					t.Fatalf("unexpected classification: %+v", result)
				}
				if tc.safe && keys[0].Values[1] != tc.text {
					t.Fatal("key changed")
				}
			}
		})
	}
}
