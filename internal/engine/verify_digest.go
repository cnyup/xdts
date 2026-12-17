package engine

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"

	runtimev1alpha1 "xdts.io/mysql/proto/runtime/v1alpha1"
)

// verifyDigest sums up the rows of a table into runtimev1alpha1.MaxVerifyBuckets buckets, each holding the number
// of its rows and the sum and the xor of their hashes. All three are the same whatever the order the rows are
// added in, so the two sides of a check need no order of rows, and need not agree on a collation to sort by.
type verifyDigest struct {
	count [runtimev1alpha1.MaxVerifyBuckets]uint32
	sum   [runtimev1alpha1.MaxVerifyBuckets]uint64
	xor   [runtimev1alpha1.MaxVerifyBuckets]uint64
	rows  uint64
}

// add counts one row of the given hash into the bucket.
func (d *verifyDigest) add(bucket int, hash uint64) {
	d.count[bucket]++
	d.sum[bucket] += hash
	d.xor[bucket] ^= hash
	d.rows++
}

// encode folds the digest to the given number of buckets, a power of two, by adding the buckets whose numbers
// agree in their low bits, and returns the bytes that travel: for each bucket the number of rows as 4 bytes, the
// sum as 8 and the xor as 8, in network order.
func (d *verifyDigest) encode(buckets uint32) []byte {
	folded := make([]digestBucket, buckets)
	mask := int(buckets) - 1
	for bucket := range d.count {
		into := &folded[bucket&mask]
		into.count += d.count[bucket]
		into.sum += d.sum[bucket]
		into.xor ^= d.xor[bucket]
	}
	data := make([]byte, 0, int(buckets)*runtimev1alpha1.VerifyBucketBytes)
	for _, bucket := range folded {
		data = binary.BigEndian.AppendUint32(data, bucket.count)
		data = binary.BigEndian.AppendUint64(data, bucket.sum)
		data = binary.BigEndian.AppendUint64(data, bucket.xor)
	}
	return data
}

// digestBucket is one bucket of a digest that was folded.
type digestBucket struct {
	count    uint32
	sum, xor uint64
}

// decodeDigest reads the buckets that encode wrote.
func decodeDigest(data []byte, buckets uint32) ([]digestBucket, error) {
	if !runtimev1alpha1.ValidBucketCount(buckets) || len(data) != int(buckets)*runtimev1alpha1.VerifyBucketBytes {
		return nil, errors.New("digest does not fit its number of buckets")
	}
	folded := make([]digestBucket, buckets)
	for index := range folded {
		chunk := data[index*runtimev1alpha1.VerifyBucketBytes:]
		folded[index] = digestBucket{count: binary.BigEndian.Uint32(chunk), sum: binary.BigEndian.Uint64(chunk[4:]), xor: binary.BigEndian.Uint64(chunk[12:])}
	}
	return folded, nil
}

// differingBuckets names the buckets in which two digests of the same number of buckets differ, and a
// fingerprint of the differences: a hash of those buckets as both sides hold them. The fingerprint changes when a
// row that differs is changed again, because it moves the bucket's sum, so two checks that find the same
// fingerprint saw the same differences. It is empty when nothing differs.
func differingBuckets(source, target []byte, buckets uint32) (different []uint32, fingerprint string, err error) {
	left, err := decodeDigest(source, buckets)
	if err != nil {
		return nil, "", err
	}
	right, err := decodeDigest(target, buckets)
	if err != nil {
		return nil, "", err
	}
	h := sha256.New()
	for index := range left {
		if left[index] == right[index] {
			continue
		}
		different = append(different, uint32(index))
		h.Write(binary.BigEndian.AppendUint32(nil, uint32(index)))
		h.Write(source[index*runtimev1alpha1.VerifyBucketBytes : (index+1)*runtimev1alpha1.VerifyBucketBytes])
		h.Write(target[index*runtimev1alpha1.VerifyBucketBytes : (index+1)*runtimev1alpha1.VerifyBucketBytes])
	}
	if len(different) == 0 {
		return nil, "", nil
	}
	return different, hex.EncodeToString(h.Sum(nil)[:8]), nil
}

// verifyBuckets is the number of buckets that a digest of the given number of rows is folded to: about one for
// every 64 rows, a power of two, at least 1 and at most 1024. A table of a few rows is a few bytes of digest,
// and a table of millions is no more than 20 KiB.
func verifyBuckets(rows uint64) uint32 {
	want := (rows + 63) / 64
	buckets := uint32(1)
	for uint64(buckets) < want && buckets < runtimev1alpha1.MaxVerifyBuckets {
		buckets <<= 1
	}
	return buckets
}
