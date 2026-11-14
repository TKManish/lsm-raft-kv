package skiplist

type Iterator struct {
	list    *List
	current *node
}

func (l *List) NewIterator() *Iterator {
	return &Iterator{list: l}
}

func (it *Iterator) First() {
	it.current = it.list.head.next[0].Load()
}

func (it *Iterator) Seek(key []byte) {
	it.current = it.list.findGreaterOrEqual(key, nil)
}

func (it *Iterator) Next() {
	if it.current != nil {
		it.current = it.current.next[0].Load()
	}
}

func (it *Iterator) Valid() bool {
	return it.current != nil
}

func (it *Iterator) Entry() Entry {
	return entryOf(it.current)
}

func (it *Iterator) Err() error {
	return nil
}
