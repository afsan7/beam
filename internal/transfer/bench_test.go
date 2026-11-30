package transfer

import (
	"fmt"
	"testing"
)

// BenchmarkTransfer measures end-to-end loopback throughput, including
// connection setup, hashing, and writing to disk. Run with -benchtime=1x.
func BenchmarkTransfer(b *testing.B) {
	cases := []struct {
		name  string
		count int
		size  int
	}{
		{"1GiB", 1, 1 << 30},
		{"200x4KiB", 200, 4 << 10},
		{"1000x4KiB", 1000, 4 << 10},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			contents := make(map[string][]byte, tc.count)
			for i := range tc.count {
				contents[fmt.Sprintf("f%04d", i)] = randomBytes(tc.size, uint64(i))
			}
			plan, err := PlanFiles(writeFiles(b, b.TempDir(), contents))
			if err != nil {
				b.Fatal(err)
			}
			contents = nil
			b.SetBytes(plan.Manifest.Total)
			b.ResetTimer()
			for range b.N {
				b.StopTimer()
				out := b.TempDir()
				b.StartTimer()
				res := runPair(b, plan, out, pairConfig{})
				if res.sendErr != nil || res.recvErr != nil {
					b.Fatalf("sender: %v, receiver: %v", res.sendErr, res.recvErr)
				}
			}
		})
	}
}
