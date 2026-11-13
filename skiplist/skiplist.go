package skiplist

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

const maxHeight = 12
const branching = 4

type Entry struct {
	Key     []byte
	Value   []byte
	Deleted bool
}

type payload struct {
	data    []byte
	deleted bool
}

type node struct {
	key  []byte
	val  atomic.Pointer[payload]
	next []atomic.Pointer[node]
}

type List struct {
	head   *node
	height atomic.Int32
	size   atomic.Int64
	count  atomic.Int64
	mu     sync.Mutex
	random *rand.Rand
}

func New() *List {
	return NewWithSeed(time.Now().UnixNano())
}

func NewWithSeed(seed int64) *List {
	list := &List{
		head:   &node{next: make([]atomic.Pointer[node], maxHeight)},
		random: rand.New(rand.NewSource(seed)),
	}
	list.height.Store(1)
	return list
}

func (l *List) Put(key, value []byte) {
	l.write(key, &payload{data: copyBytes(value)})
}

func (l *List) Delete(key []byte) {
	l.write(key, &payload{deleted: true})
}

func (l *List) Get(key []byte) (Entry, bool) {
	found := l.findGreaterOrEqual(key, nil)
	if found == nil || !bytes.Equal(found.key, key) {
		return Entry{}, false
	}
	return entryOf(found), true
}

func (l *List) Size() int64 {
	return l.size.Load()
}

func (l *List) Count() int64 {
	return l.count.Load()
}

func (l *List) write(key []byte, fresh *payload) {
	l.mu.Lock()
	defer l.mu.Unlock()

	var previous [maxHeight]*node
	existing := l.findGreaterOrEqual(key, previous[:])
	if existing != nil && bytes.Equal(existing.key, key) {
		old := existing.val.Load()
		existing.val.Store(fresh)
		l.size.Add(int64(len(fresh.data) - len(old.data)))
		return
	}

	height := l.randomHeight()
	currentHeight := int(l.height.Load())
	if height > currentHeight {
		for level := currentHeight; level < height; level++ {
			previous[level] = l.head
		}
		l.height.Store(int32(height))
	}

	created := &node{
		key:  copyBytes(key),
		next: make([]atomic.Pointer[node], height),
	}
	created.val.Store(fresh)
	for level := 0; level < height; level++ {
		created.next[level].Store(previous[level].next[level].Load())
		previous[level].next[level].Store(created)
	}

	l.size.Add(int64(len(key) + len(fresh.data)))
	l.count.Add(1)
}

func (l *List) findGreaterOrEqual(key []byte, previous []*node) *node {
	current := l.head
	level := int(l.height.Load()) - 1
	for {
		next := current.next[level].Load()
		if next != nil && bytes.Compare(next.key, key) < 0 {
			current = next
			continue
		}
		if previous != nil {
			previous[level] = current
		}
		if level == 0 {
			return next
		}
		level--
	}
}

func (l *List) randomHeight() int {
	height := 1
	for height < maxHeight && l.random.Intn(branching) == 0 {
		height++
	}
	return height
}

func entryOf(n *node) Entry {
	p := n.val.Load()
	return Entry{Key: n.key, Value: p.data, Deleted: p.deleted}
}

func copyBytes(source []byte) []byte {
	copied := make([]byte, len(source))
	copy(copied, source)
	return copied
}
