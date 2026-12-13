package ring

import "strconv"

const StandardVirtualNodes = 128

func ShardNames(count int) []string {
	if count < 1 {
		count = 1
	}
	names := make([]string, count)
	for index := range names {
		names[index] = "shard-" + strconv.Itoa(index)
	}
	return names
}

func Standard(count int) *Ring {
	return New(ShardNames(count), StandardVirtualNodes)
}
