package data

import (
	"encoding/binary"

	"github.com/TheGoodDevil00/argus-forge/go/core"
	"golang.org/x/crypto/blake2b"
)

// KeyRange represents a half-open integer interval [Start, End).
type KeyRange struct {
	Start int64
	End   int64
}

func (r KeyRange) Size() int64 {
	return r.End - r.Start
}

// PartitionIntRange splits [start, end) into at most numPartitions balanced half-open KeyRanges.
func PartitionIntRange(start, end int64, numPartitions int) ([]KeyRange, error) {
	if numPartitions < 1 {
		return nil, core.ConfigurationError("num_partitions must be >= 1", map[string]any{"num_partitions": numPartitions})
	}
	if end < start {
		return nil, core.ConfigurationError("end must be >= start", map[string]any{"start": start, "end": end})
	}
	total := end - start
	if total == 0 {
		return nil, nil
	}
	actual := int64(numPartitions)
	if total < actual {
		actual = total
	}
	base := total / actual
	rem := total % actual
	ranges := make([]KeyRange, 0, actual)
	cursor := start
	for i := int64(0); i < actual; i++ {
		step := base
		if i < rem {
			step++
		}
		ranges = append(ranges, KeyRange{Start: cursor, End: cursor + step})
		cursor += step
	}
	return ranges, nil
}

// HashPartition maps key deterministically to [0, numPartitions) using blake2b (cross-process & Python-compatible).
func HashPartition(key string, numPartitions int) (int, error) {
	if numPartitions < 1 {
		return 0, core.ConfigurationError("num_partitions must be >= 1", map[string]any{"num_partitions": numPartitions})
	}
	if key == "" {
		return 0, core.ConfigurationError("Partition key must be non-empty", nil)
	}
	h, err := blake2b.New(8, nil)
	if err != nil {
		return 0, err
	}
	_, _ = h.Write([]byte(key))
	digest := h.Sum(nil)
	val := binary.BigEndian.Uint64(digest)
	return int(val % uint64(numPartitions)), nil
}

// GroupByPartition groups items into deterministic hash-partitioned buckets.
func GroupByPartition[T any](items []T, keyFn func(T) string, numPartitions int) (map[int][]T, error) {
	buckets := make(map[int][]T)
	for _, item := range items {
		pid, err := HashPartition(keyFn(item), numPartitions)
		if err != nil {
			return nil, err
		}
		buckets[pid] = append(buckets[pid], item)
	}
	return buckets, nil
}
