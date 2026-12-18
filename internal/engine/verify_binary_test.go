package engine

import (
	"bytes"
	"testing"

	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	value "xdts.io/mysql/proto/value/v1alpha1"
)

func TestVerifyBinaryDigestCompatibility(t *testing.T) {
	shape := verifyShape{columns: []string{"id"}, keys: []int{0}, families: []string{runtime.VerifyFamilyBinary}}
	h := newVerifyHasher(shape)
	for _, raw := range [][]byte{nil, {}, {0, 255}, bytes.Repeat([]byte{0, 127, 255}, 500000)} {
		var v *value.SQLValue
		if raw != nil {
			v = &value.SQLValue{Value: &value.SQLValue_BytesValue{BytesValue: raw}}
		}
		legacy := canonicalValue(runtime.VerifyFamilyBinary, v)
		got := h.image([]*value.SQLValue{v}, false)
		if got.keyHash != hashPrefix([]byte(legacy)) || got.rowHash != hashPrefix([]byte(legacy+"\x00"+legacy)) {
			t.Fatalf("digest changed for %d bytes", len(raw))
		}
		if cap(h.buffer) > 1<<20 {
			t.Fatalf("retained %d bytes", cap(h.buffer))
		}
	}
}

func BenchmarkVerifyBinary(b *testing.B) {
	h := newVerifyHasher(verifyShape{columns: []string{"blob"}, families: []string{runtime.VerifyFamilyBinary}})
	values := []*value.SQLValue{{Value: &value.SQLValue_BytesValue{BytesValue: make([]byte, 256<<10)}}}
	b.ReportAllocs()
	for b.Loop() {
		h.image(values, false)
	}
}
