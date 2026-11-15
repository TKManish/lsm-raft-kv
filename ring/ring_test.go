package ring

import (
	"fmt"
	"math/rand"
	"testing"
)

func shardNames(count int) []string {
	names := make([]string, count)
	for index := range names {
		names[index] = fmt.Sprintf("shard-%d", index)
	}
	return names
}

func keyFor(number int) []byte {
	return []byte(fmt.Sprintf("user:%08d", number))
}

func loads(r *Ring, keys int) map[string]int {
	counts := map[string]int{}
	for number := 0; number < keys; number++ {
		shard, _ := r.Locate(keyFor(number))
		counts[shard]++
	}
	return counts
}

func spread(counts map[string]int, shards, keys int) float64 {
	ideal := float64(keys) / float64(shards)
	worst := 0.0
	for _, count := range counts {
		if ratio := float64(count) / ideal; ratio > worst {
			worst = ratio
		}
	}
	return worst
}

func TestEmptyRingHasNoOwner(t *testing.T) {
	if _, ok := New(nil, 64).Locate([]byte("k")); ok {
		t.Fatal("an empty ring returned an owner")
	}
}

func TestSingleShardOwnsEverything(t *testing.T) {
	r := New([]string{"only"}, 16)
	for number := 0; number < 1000; number++ {
		if shard, ok := r.Locate(keyFor(number)); !ok || shard != "only" {
			t.Fatalf("got %q ok=%v", shard, ok)
		}
	}
}

func TestSameKeyAlwaysGoesToTheSameShard(t *testing.T) {
	r := New(shardNames(5), 64)
	first, _ := r.Locate([]byte("stable"))
	for i := 0; i < 100; i++ {
		if again, _ := r.Locate([]byte("stable")); again != first {
			t.Fatal("the same key moved between calls")
		}
	}
}

func TestOrderOfShardsDoesNotChangeTheRing(t *testing.T) {
	names := shardNames(6)
	shuffled := append([]string(nil), names...)
	rand.New(rand.NewSource(3)).Shuffle(len(shuffled), func(a, b int) { shuffled[a], shuffled[b] = shuffled[b], shuffled[a] })
	one, two := New(names, 64), New(shuffled, 64)
	for number := 0; number < 20000; number++ {
		a, _ := one.Locate(keyFor(number))
		b, _ := two.Locate(keyFor(number))
		if a != b {
			t.Fatalf("key %d is on %s in one ring and %s in the other", number, a, b)
		}
	}
}

func TestDuplicateShardNamesAreIgnored(t *testing.T) {
	r := New([]string{"a", "b", "a", "b", "a"}, 8)
	if got := r.Shards(); len(got) != 2 {
		t.Fatalf("got shards %v", got)
	}
}

func TestVirtualNodesSpreadLoadEvenly(t *testing.T) {
	const keys = 200000
	for _, virtual := range []int{1, 16, 64, 256, 1024} {
		r := New(shardNames(8), virtual)
		counts := loads(r, keys)
		t.Logf("%4d virtual nodes: busiest shard holds %.2fx its fair share", virtual, spread(counts, 8, keys))
	}
	counts := loads(New(shardNames(8), 256), keys)
	if worst := spread(counts, 8, keys); worst > 1.25 {
		t.Fatalf("with 256 virtual nodes the busiest shard holds %.2fx its fair share", worst)
	}
	for _, shard := range shardNames(8) {
		if counts[shard] == 0 {
			t.Fatalf("shard %s got no keys", shard)
		}
	}
}

func TestAddingAShardOnlyMovesKeysToTheNewShard(t *testing.T) {
	const keys = 100000
	before := New(shardNames(8), 256)
	after := before.With("shard-new")
	moved := 0
	for number := 0; number < keys; number++ {
		old, _ := before.Locate(keyFor(number))
		now, _ := after.Locate(keyFor(number))
		if old == now {
			continue
		}
		moved++
		if now != "shard-new" {
			t.Fatalf("key %d moved from %s to %s, a shard that is not the new one", number, old, now)
		}
	}
	fraction := float64(moved) / keys
	t.Logf("adding a 9th shard moved %.1f%% of the keys (ideal %.1f%%)", fraction*100, 100.0/9)
	if fraction < 0.07 || fraction > 0.16 {
		t.Fatalf("moved %.1f%% of keys, expected about 11%%", fraction*100)
	}
}

func TestRemovingAShardOnlyMovesItsOwnKeys(t *testing.T) {
	const keys = 100000
	before := New(shardNames(8), 256)
	after := before.Without("shard-3")
	for number := 0; number < keys; number++ {
		old, _ := before.Locate(keyFor(number))
		now, _ := after.Locate(keyFor(number))
		if old != "shard-3" && old != now {
			t.Fatalf("key %d on %s moved to %s although only shard-3 was removed", number, old, now)
		}
		if now == "shard-3" {
			t.Fatalf("key %d is still on the removed shard", number)
		}
	}
}

func TestPlainModuloHashingMovesAlmostEverything(t *testing.T) {
	const keys = 100000
	moved := 0
	for number := 0; number < keys; number++ {
		hash := hashBytes(keyFor(number))
		if hash%8 != hash%9 {
			moved++
		}
	}
	fraction := float64(moved) / keys
	t.Logf("hash %% N moves %.1f%% of the keys going from 8 to 9 shards, the ring moves about 11%%", fraction*100)
	if fraction < 0.8 {
		t.Fatalf("modulo hashing moved only %.1f%%", fraction*100)
	}
}

func BenchmarkLocate(b *testing.B) {
	r := New(shardNames(16), 256)
	keys := make([][]byte, 4096)
	for index := range keys {
		keys[index] = keyFor(index * 7)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Locate(keys[i%len(keys)])
	}
}

func TestKeysPastTheLastPointWrapAroundToTheFirstShard(t *testing.T) {
	r := New([]string{"left", "right"}, 1)
	last := r.points[len(r.points)-1].hash
	first := r.points[0].shard
	for number := 0; number < 1000000; number++ {
		key := keyFor(number)
		if hashBytes(key) <= last {
			continue
		}
		if shard, _ := r.Locate(key); shard != first {
			t.Fatalf("a key past the last point went to %s, the first point belongs to %s", shard, first)
		}
		return
	}
	t.Fatal("no key hashed past the last point")
}

func TestShardListIsSortedWhateverTheInputOrder(t *testing.T) {
	r := New([]string{"c", "a", "b"}, 4)
	got := r.Shards()
	if len(got) != 3 || got[0] != "a" || got[1] != "b" || got[2] != "c" {
		t.Fatalf("got %v", got)
	}
}
