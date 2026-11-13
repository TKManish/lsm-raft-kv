package sstable

import (
	"bytes"
	"sort"

	"github.com/TKManish/lsm-raft-kv/skiplist"
)

type Iterator struct {
	reader   *Reader
	block    int
	entries  []skiplist.Entry
	position int
	err      error
}

func (r *Reader) NewIterator() *Iterator {
	return &Iterator{reader: r}
}

func (it *Iterator) First() {
	it.err = nil
	it.loadBlock(0)
}

func (it *Iterator) Seek(key []byte) {
	it.err = nil
	after := sort.Search(len(it.reader.index), func(i int) bool {
		return bytes.Compare(it.reader.index[i].firstKey, key) > 0
	})
	number := after - 1
	if number < 0 {
		number = 0
	}
	if !it.loadBlock(number) {
		return
	}
	position := sort.Search(len(it.entries), func(i int) bool {
		return bytes.Compare(it.entries[i].Key, key) >= 0
	})
	if position < len(it.entries) {
		it.position = position
		return
	}
	it.loadBlock(number + 1)
}

func (it *Iterator) Next() {
	if !it.Valid() {
		return
	}
	it.position++
	if it.position >= len(it.entries) {
		it.loadBlock(it.block + 1)
	}
}

func (it *Iterator) Valid() bool {
	return it.err == nil && it.position < len(it.entries)
}

func (it *Iterator) Entry() skiplist.Entry {
	return it.entries[it.position]
}

func (it *Iterator) Err() error {
	return it.err
}

func (it *Iterator) loadBlock(number int) bool {
	if number >= len(it.reader.index) {
		it.entries = nil
		it.position = 0
		return false
	}
	entries, err := it.reader.readBlock(number)
	if err != nil {
		it.err = err
		it.entries = nil
		it.position = 0
		return false
	}
	it.block = number
	it.entries = entries
	it.position = 0
	return true
}
