package ring

import (
	"fmt"
	"testing"
)

func TestShardNamesAreStableAndDistinct(t *testing.T) {
	names := ShardNames(3)
	want := []string{"shard-0", "shard-1", "shard-2"}
	for index := range want {
		if names[index] != want[index] {
			t.Fatalf("name %d is %q, want %q", index, names[index], want[index])
		}
	}
	if len(ShardNames(0)) != 1 {
		t.Fatal("zero shards must still give one shard")
	}
}

func TestOneStandardShardOwnsEveryKey(t *testing.T) {
	hash := Standard(1)
	for key := 0; key < 500; key++ {
		name, ok := hash.Locate([]byte(fmt.Sprintf("key-%d", key)))
		if !ok || name != "shard-0" {
			t.Fatalf("key %d went to %q ok=%v", key, name, ok)
		}
	}
}

func TestStandardRingSpreadsKeysOverEveryShard(t *testing.T) {
	hash := Standard(4)
	counts := map[string]int{}
	const total = 8000
	for key := 0; key < total; key++ {
		name, _ := hash.Locate([]byte(fmt.Sprintf("key-%06d", key)))
		counts[name]++
	}
	if len(counts) != 4 {
		t.Fatalf("keys reached %d shards, want 4", len(counts))
	}
	for name, count := range counts {
		if count < total/4/2 || count > total/4*2 {
			t.Fatalf("shard %s got %d of %d keys", name, count, total)
		}
	}
}

func TestTwoRingsBuiltTheSameWayAgreeOnEveryKey(t *testing.T) {
	first, second := Standard(5), Standard(5)
	for key := 0; key < 2000; key++ {
		k := []byte(fmt.Sprintf("agree-%d", key))
		a, _ := first.Locate(k)
		b, _ := second.Locate(k)
		if a != b {
			t.Fatalf("key %q went to %s and %s", k, a, b)
		}
	}
}
