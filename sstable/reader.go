package sstable

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"os"
	"sort"
	"sync/atomic"

	"github.com/TKManish/lsm-raft-kv/bloom"
	"github.com/TKManish/lsm-raft-kv/skiplist"
)

type Stats struct {
	BloomSkips uint64
	BlockReads uint64
}

type Reader struct {
	file       *os.File
	dataEnd    uint64
	size       int64
	index      []indexEntry
	bloom      *bloom.Filter
	count      uint64
	bloomSkips atomic.Uint64
	blockReads atomic.Uint64
}

func Open(path string) (*Reader, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	reader, err := openFile(file)
	if err != nil {
		file.Close()
		return nil, err
	}
	return reader, nil
}

func openFile(file *os.File) (*Reader, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	size := uint64(info.Size())
	if size < footerSize {
		return nil, ErrCorrupt
	}

	footer := make([]byte, footerSize)
	if _, err := file.ReadAt(footer, int64(size-footerSize)); err != nil {
		return nil, err
	}
	if binary.LittleEndian.Uint64(footer[44:52]) != magic {
		return nil, ErrCorrupt
	}
	if crc32.Checksum(footer[:footerBodySize], checksumTable) != binary.LittleEndian.Uint32(footer[40:44]) {
		return nil, ErrCorrupt
	}

	reader := &Reader{
		file:    file,
		dataEnd: size - footerSize,
		size:    info.Size(),
		count:   binary.LittleEndian.Uint64(footer[32:40]),
	}

	indexBytes, err := reader.readChecked(
		binary.LittleEndian.Uint64(footer[0:8]),
		binary.LittleEndian.Uint64(footer[8:16]),
	)
	if err != nil {
		return nil, err
	}
	reader.index, err = decodeIndex(indexBytes)
	if err != nil {
		return nil, err
	}

	bloomBytes, err := reader.readChecked(
		binary.LittleEndian.Uint64(footer[16:24]),
		binary.LittleEndian.Uint64(footer[24:32]),
	)
	if err != nil {
		return nil, err
	}
	reader.bloom, err = bloom.Unmarshal(bloomBytes)
	if err != nil {
		return nil, ErrCorrupt
	}
	return reader, nil
}

func (r *Reader) Get(key []byte) (skiplist.Entry, bool, error) {
	if r.bloom != nil && !r.bloom.MayContain(key) {
		r.bloomSkips.Add(1)
		return skiplist.Entry{}, false, nil
	}
	number, ok := r.blockFor(key)
	if !ok {
		return skiplist.Entry{}, false, nil
	}
	entries, err := r.readBlock(number)
	if err != nil {
		return skiplist.Entry{}, false, err
	}
	position := sort.Search(len(entries), func(i int) bool {
		return bytes.Compare(entries[i].Key, key) >= 0
	})
	if position < len(entries) && bytes.Equal(entries[position].Key, key) {
		return entries[position], true, nil
	}
	return skiplist.Entry{}, false, nil
}

func (r *Reader) Count() uint64 {
	return r.count
}

func (r *Reader) Size() int64 {
	return r.size
}

func (r *Reader) Stats() Stats {
	return Stats{BloomSkips: r.bloomSkips.Load(), BlockReads: r.blockReads.Load()}
}

func (r *Reader) Close() error {
	return r.file.Close()
}

func (r *Reader) blockFor(key []byte) (int, bool) {
	after := sort.Search(len(r.index), func(i int) bool {
		return bytes.Compare(r.index[i].firstKey, key) > 0
	})
	if after == 0 {
		return 0, false
	}
	return after - 1, true
}

func (r *Reader) readBlock(number int) ([]skiplist.Entry, error) {
	r.blockReads.Add(1)
	entry := r.index[number]
	data, err := r.readChecked(entry.offset, entry.length)
	if err != nil {
		return nil, err
	}
	entries, err := decodeBlock(data)
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 || !bytes.Equal(entries[0].Key, entry.firstKey) {
		return nil, ErrCorrupt
	}
	return entries, nil
}

func (r *Reader) readChecked(offset, length uint64) ([]byte, error) {
	if offset > r.dataEnd || length > r.dataEnd-offset || r.dataEnd-offset-length < checksumSize {
		return nil, ErrCorrupt
	}
	buffer := make([]byte, length+checksumSize)
	if _, err := r.file.ReadAt(buffer, int64(offset)); err != nil {
		return nil, err
	}
	data := buffer[:length]
	if crc32.Checksum(data, checksumTable) != binary.LittleEndian.Uint32(buffer[length:]) {
		return nil, ErrCorrupt
	}
	return data, nil
}

func decodeBlock(block []byte) ([]skiplist.Entry, error) {
	var entries []skiplist.Entry
	position := 0
	for position < len(block) {
		flag := block[position]
		position++
		if flag != flagPut && flag != flagDelete {
			return nil, ErrCorrupt
		}
		keyLength, used := binary.Uvarint(block[position:])
		if used <= 0 {
			return nil, ErrCorrupt
		}
		position += used
		valueLength, used := binary.Uvarint(block[position:])
		if used <= 0 {
			return nil, ErrCorrupt
		}
		position += used

		remaining := uint64(len(block) - position)
		if keyLength > remaining || valueLength > remaining-keyLength {
			return nil, ErrCorrupt
		}
		key := block[position : position+int(keyLength)]
		position += int(keyLength)
		value := block[position : position+int(valueLength)]
		position += int(valueLength)
		entries = append(entries, skiplist.Entry{Key: key, Value: value, Deleted: flag == flagDelete})
	}
	return entries, nil
}

func decodeIndex(data []byte) ([]indexEntry, error) {
	var index []indexEntry
	position := 0
	for position < len(data) {
		keyLength, used := binary.Uvarint(data[position:])
		if used <= 0 {
			return nil, ErrCorrupt
		}
		position += used
		if keyLength > uint64(len(data)-position) {
			return nil, ErrCorrupt
		}
		key := data[position : position+int(keyLength)]
		position += int(keyLength)

		offset, used := binary.Uvarint(data[position:])
		if used <= 0 {
			return nil, ErrCorrupt
		}
		position += used
		length, used := binary.Uvarint(data[position:])
		if used <= 0 {
			return nil, ErrCorrupt
		}
		position += used

		if len(index) > 0 && bytes.Compare(index[len(index)-1].firstKey, key) >= 0 {
			return nil, ErrCorrupt
		}
		index = append(index, indexEntry{firstKey: key, offset: offset, length: length})
	}
	return index, nil
}
