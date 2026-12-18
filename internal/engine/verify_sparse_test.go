package engine

import (
	"reflect"
	"testing"

	runtime "xdts.io/mysql/proto/runtime/v1alpha1"
	value "xdts.io/mysql/proto/value/v1alpha1"
)

func sparseFixture() (verifyShape, [][]*value.SQLValue) {
	shape := verifyShape{columns: []string{"body", "id", "tenant"}, keys: []int{2, 1}, families: []string{runtime.VerifyFamilyBinary, runtime.VerifyFamilyNumber, runtime.VerifyFamilyText}}
	blob := &value.SQLValue{Value: &value.SQLValue_BytesValue{BytesValue: make([]byte, 32<<10)}}
	var rows [][]*value.SQLValue
	for i := range 128 {
		rows = append(rows, []*value.SQLValue{blob, {Value: &value.SQLValue_SignedValue{SignedValue: int64(i)}}, {Value: &value.SQLValue_StringValue{StringValue: "租户"}}})
	}
	return shape, rows
}

func TestSparseDetailMatchesFullScan(t *testing.T) {
	shape, rows := sparseFixture()
	for _, tc := range []struct {
		name string
		keys []int
	}{
		{"composite", []int{2, 1}},
		{"binary", []int{0}},
		{"keyless", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shape.keys = tc.keys
			full, sparse := newVerifyHasher(shape), newVerifyHasher(shape)
			first := full.image(rows[0], true)
			filter := detailBuckets(16, []uint32{uint32(first.bucket & 15)})
			var matches int
			for _, row := range rows {
				want := full.image(row, true)
				got, ok := sparse.selectedImage(row, true, filter)
				if ok != (want.bucket&15 == first.bucket&15) || ok && !reflect.DeepEqual(got, want) {
					t.Fatalf("bucket %d: selected=%t, got %+v want %+v", want.bucket, ok, got, want)
				}
				if ok {
					matches++
				}
			}
			if matches == 0 || tc.name == "composite" && matches == len(rows) {
				t.Fatalf("unexpected match count %d", matches)
			}
		})
	}
}

func TestExcludedBucketSkipsPayload(t *testing.T) {
	shape, rows := sparseFixture()
	h := newVerifyHasher(shape)
	bucket := newVerifyHasher(shape).image(rows[0], false).bucket
	if _, ok := h.selectedImage(rows[0], true, detailBuckets(1024, []uint32{uint32(bucket ^ 1)})); ok || cap(h.buffer) >= 32<<10 {
		t.Fatalf("nonmatching payload processed: accepted=%t cap=%d", ok, cap(h.buffer))
	}
}

func BenchmarkSparseDetail(b *testing.B) {
	shape, rows := sparseFixture()
	for _, mode := range []string{"late", "early"} {
		b.Run(mode, func(b *testing.B) {
			h := newVerifyHasher(shape)
			filter := detailBuckets(16, []uint32{0})
			b.ReportAllocs()
			var sum uint64
			for b.Loop() {
				for _, row := range rows {
					if mode == "late" {
						image := h.image(row, true)
						if image.bucket&15 == 0 {
							sum += image.rowHash
						}
					} else if image, ok := h.selectedImage(row, true, filter); ok {
						sum += image.rowHash
					}
				}
			}
			if sum == 0 {
				b.Fatal("no matching rows")
			}
		})
	}
}
