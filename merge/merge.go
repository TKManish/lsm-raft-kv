package merge

import (
	"bytes"
	"container/heap"

	"github.com/TKManish/lsm-raft-kv/skiplist"
)

type Source interface {
	Valid() bool
	Entry() skiplist.Entry
	Next()
	Err() error
}

type item struct {
	index int
	entry skiplist.Entry
}

type itemHeap []item

func (h itemHeap) Len() int {
	return len(h)
}

func (h itemHeap) Less(i, j int) bool {
	order := bytes.Compare(h[i].entry.Key, h[j].entry.Key)
	if order != 0 {
		return order < 0
	}
	return h[i].index < h[j].index
}

func (h itemHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
}

func (h *itemHeap) Push(value any) {
	*h = append(*h, value.(item))
}

func (h *itemHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}

type Iterator struct {
	sources        []Source
	heap           itemHeap
	current        skiplist.Entry
	valid          bool
	err            error
	dropTombstones bool
}

func New(sources []Source, dropTombstones bool) *Iterator {
	it := &Iterator{sources: sources, dropTombstones: dropTombstones}
	for index, source := range sources {
		if err := source.Err(); err != nil {
			it.err = err
			return it
		}
		if source.Valid() {
			it.heap = append(it.heap, item{index: index, entry: source.Entry()})
		}
	}
	heap.Init(&it.heap)
	it.advance()
	return it
}

func (it *Iterator) Valid() bool {
	return it.valid
}

func (it *Iterator) Entry() skiplist.Entry {
	return it.current
}

func (it *Iterator) Next() {
	if it.valid {
		it.advance()
	}
}

func (it *Iterator) Err() error {
	return it.err
}

func (it *Iterator) advance() {
	for {
		if it.err != nil || len(it.heap) == 0 {
			it.valid = false
			return
		}
		it.current = it.heap[0].entry
		key := it.current.Key
		for len(it.heap) > 0 && bytes.Equal(it.heap[0].entry.Key, key) {
			popped := heap.Pop(&it.heap).(item)
			source := it.sources[popped.index]
			source.Next()
			if err := source.Err(); err != nil {
				it.err = err
				it.valid = false
				return
			}
			if source.Valid() {
				heap.Push(&it.heap, item{index: popped.index, entry: source.Entry()})
			}
		}
		if it.dropTombstones && it.current.Deleted {
			continue
		}
		it.valid = true
		return
	}
}
