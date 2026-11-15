package ring

import (
	"sort"
	"strconv"
)

const (
	offset64 = 14695981039346656037
	prime64  = 1099511628211
)

type point struct {
	hash  uint64
	shard string
}

type Ring struct {
	virtualNodes int
	shards       []string
	points       []point
}

func New(shards []string, virtualNodes int) *Ring {
	if virtualNodes < 1 {
		virtualNodes = 1
	}
	unique := map[string]bool{}
	var names []string
	for _, shard := range shards {
		if !unique[shard] {
			unique[shard] = true
			names = append(names, shard)
		}
	}
	sort.Strings(names)

	ring := &Ring{virtualNodes: virtualNodes, shards: names}
	for _, shard := range names {
		for index := 0; index < virtualNodes; index++ {
			ring.points = append(ring.points, point{
				hash:  hashBytes([]byte(shard + "#" + strconv.Itoa(index))),
				shard: shard,
			})
		}
	}
	sort.Slice(ring.points, func(a, b int) bool {
		if ring.points[a].hash != ring.points[b].hash {
			return ring.points[a].hash < ring.points[b].hash
		}
		return ring.points[a].shard < ring.points[b].shard
	})
	return ring
}

func (r *Ring) Shards() []string {
	return append([]string(nil), r.shards...)
}

func (r *Ring) With(shard string) *Ring {
	return New(append(r.Shards(), shard), r.virtualNodes)
}

func (r *Ring) Without(shard string) *Ring {
	var rest []string
	for _, name := range r.shards {
		if name != shard {
			rest = append(rest, name)
		}
	}
	return New(rest, r.virtualNodes)
}

func (r *Ring) Locate(key []byte) (string, bool) {
	if len(r.points) == 0 {
		return "", false
	}
	hash := hashBytes(key)
	position := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= hash })
	if position == len(r.points) {
		position = 0
	}
	return r.points[position].shard, true
}

func hashBytes(data []byte) uint64 {
	hash := uint64(offset64)
	for _, b := range data {
		hash ^= uint64(b)
		hash *= prime64
	}
	hash ^= hash >> 30
	hash *= 0xbf58476d1ce4e5b9
	hash ^= hash >> 27
	hash *= 0x94d049bb133111eb
	hash ^= hash >> 31
	return hash
}
