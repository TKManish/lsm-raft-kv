package engine

import (
	"bytes"

	"github.com/TKManish/lsm-raft-kv/merge"
)

type Pair struct {
	Key   []byte
	Value []byte
}

type seekable interface {
	merge.Source
	First()
	Seek(key []byte)
}

func positioned(source seekable, start []byte) merge.Source {
	if len(start) == 0 {
		source.First()
	} else {
		source.Seek(start)
	}
	return source
}

func (db *DB) Scan(start, end []byte, limit int) ([]Pair, error) {
	snapshot := db.current.Load()

	sources := []merge.Source{positioned(snapshot.active.NewIterator(), start)}
	if snapshot.immutable != nil {
		sources = append(sources, positioned(snapshot.immutable.NewIterator(), start))
	}
	for _, table := range snapshot.tables {
		sources = append(sources, positioned(table.reader.NewIterator(), start))
	}

	merged := merge.New(sources, true)
	var pairs []Pair
	for merged.Valid() {
		entry := merged.Entry()
		if len(end) > 0 && bytes.Compare(entry.Key, end) >= 0 {
			break
		}
		pairs = append(pairs, Pair{
			Key:   append([]byte(nil), entry.Key...),
			Value: append([]byte(nil), entry.Value...),
		})
		if limit > 0 && len(pairs) >= limit {
			break
		}
		merged.Next()
	}
	if err := merged.Err(); err != nil {
		return nil, err
	}
	return pairs, nil
}
