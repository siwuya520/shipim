package conv

import (
	"testing"

	"github.com/shipim/shipim/internal/domain"
)

func TestPushShardAdjacentPrivateUsers(t *testing.T) {
	for _, n := range []int{1, 16, 37, 64} {
		counts := make([]int, n)
		for uid := uint64(1); uid < 10000; uid += 2 {
			key := domain.ScopedConvID("gourmet", domain.PrivateConvID(uid, uid+1))
			shard := pushShard(key, n)
			if pushShard(key, n) != shard {
				t.Fatal("same conversation changed shard")
			}
			counts[shard]++
		}
		for i, c := range counts {
			if c < 2500/n || c > 7500/n {
				t.Fatalf("%d shards, shard %d got %d conversations", n, i, c)
			}
		}
	}
}
