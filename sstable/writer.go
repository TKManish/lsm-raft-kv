package sstable

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/TKManish/lsm-raft-kv/bloom"
	"github.com/TKManish/lsm-raft-kv/skiplist"
)

const (
	footerSize              = 52
	footerBodySize          = 40
	checksumSize            = 4
	magic            uint64 = 0x4c534d4b565f5354
	defaultBlockSize        = 4096
	defaultFalseRate        = 0.01
	flagPut          byte   = 0
	flagDelete       byte   = 1
)

var (
	ErrCorrupt      = errors.New("sstable: file is corrupt")
	ErrUnsortedKeys = errors.New("sstable: keys must be added in strictly increasing order")
)

var checksumTable = crc32.MakeTable(crc32.Castagnoli)

type Options struct {
	BlockSize         int
	FalsePositiveRate float64
}

func DefaultOptions() Options {
	return Options{BlockSize: defaultBlockSize, FalsePositiveRate: defaultFalseRate}
}

type indexEntry struct {
	firstKey []byte
	offset   uint64
	length   uint64
}

type Writer struct {
	path          string
	tempPath      string
	file          *os.File
	buffered      *bufio.Writer
	options       Options
	filter        *bloom.Filter
	block         []byte
	blockFirstKey []byte
	index         []indexEntry
	offset        uint64
	lastKey       []byte
	hasLastKey    bool
	count         uint64
}

func NewWriter(path string, expectedKeys int, options Options) (*Writer, error) {
	if options.BlockSize <= 0 {
		options.BlockSize = defaultBlockSize
	}
	if options.FalsePositiveRate <= 0 || options.FalsePositiveRate >= 1 {
		options.FalsePositiveRate = defaultFalseRate
	}
	tempPath := path + ".tmp"
	file, err := os.OpenFile(tempPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return nil, err
	}
	return &Writer{
		path:     path,
		tempPath: tempPath,
		file:     file,
		buffered: bufio.NewWriterSize(file, 1<<16),
		options:  options,
		filter:   bloom.New(expectedKeys, options.FalsePositiveRate),
	}, nil
}

func (w *Writer) Add(entry skiplist.Entry) error {
	if w.hasLastKey && bytes.Compare(entry.Key, w.lastKey) <= 0 {
		return ErrUnsortedKeys
	}
	w.filter.Add(entry.Key)
	if len(w.block) == 0 {
		w.blockFirstKey = append([]byte(nil), entry.Key...)
	}
	w.block = appendEntry(w.block, entry)
	w.lastKey = append(w.lastKey[:0], entry.Key...)
	w.hasLastKey = true
	w.count++
	if len(w.block) >= w.options.BlockSize {
		return w.flushBlock()
	}
	return nil
}

func (w *Writer) Finish() error {
	if err := w.finish(); err != nil {
		w.Abort()
		return err
	}
	return nil
}

func (w *Writer) Abort() {
	w.file.Close()
	os.Remove(w.tempPath)
}

func (w *Writer) finish() error {
	if err := w.flushBlock(); err != nil {
		return err
	}

	indexOffset := w.offset
	indexBytes := encodeIndex(w.index)
	if err := w.writeWithChecksum(indexBytes); err != nil {
		return err
	}

	bloomOffset := w.offset
	bloomBytes := w.filter.Marshal()
	if err := w.writeWithChecksum(bloomBytes); err != nil {
		return err
	}

	footer := make([]byte, footerSize)
	binary.LittleEndian.PutUint64(footer[0:8], indexOffset)
	binary.LittleEndian.PutUint64(footer[8:16], uint64(len(indexBytes)))
	binary.LittleEndian.PutUint64(footer[16:24], bloomOffset)
	binary.LittleEndian.PutUint64(footer[24:32], uint64(len(bloomBytes)))
	binary.LittleEndian.PutUint64(footer[32:40], w.count)
	binary.LittleEndian.PutUint32(footer[40:44], crc32.Checksum(footer[:footerBodySize], checksumTable))
	binary.LittleEndian.PutUint64(footer[44:52], magic)
	if _, err := w.buffered.Write(footer); err != nil {
		return err
	}

	if err := w.buffered.Flush(); err != nil {
		return err
	}
	if err := w.file.Sync(); err != nil {
		return err
	}
	if err := w.file.Close(); err != nil {
		return err
	}
	if err := os.Rename(w.tempPath, w.path); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(w.path))
}

func (w *Writer) flushBlock() error {
	if len(w.block) == 0 {
		return nil
	}
	w.index = append(w.index, indexEntry{
		firstKey: w.blockFirstKey,
		offset:   w.offset,
		length:   uint64(len(w.block)),
	})
	if err := w.writeWithChecksum(w.block); err != nil {
		return err
	}
	w.block = w.block[:0]
	return nil
}

func (w *Writer) writeWithChecksum(data []byte) error {
	if _, err := w.buffered.Write(data); err != nil {
		return err
	}
	var sum [checksumSize]byte
	binary.LittleEndian.PutUint32(sum[:], crc32.Checksum(data, checksumTable))
	if _, err := w.buffered.Write(sum[:]); err != nil {
		return err
	}
	w.offset += uint64(len(data)) + checksumSize
	return nil
}

func appendEntry(buffer []byte, entry skiplist.Entry) []byte {
	flag := flagPut
	value := entry.Value
	if entry.Deleted {
		flag = flagDelete
		value = nil
	}
	buffer = append(buffer, flag)
	buffer = binary.AppendUvarint(buffer, uint64(len(entry.Key)))
	buffer = binary.AppendUvarint(buffer, uint64(len(value)))
	buffer = append(buffer, entry.Key...)
	buffer = append(buffer, value...)
	return buffer
}

func encodeIndex(index []indexEntry) []byte {
	var buffer []byte
	for _, entry := range index {
		buffer = binary.AppendUvarint(buffer, uint64(len(entry.firstKey)))
		buffer = append(buffer, entry.firstKey...)
		buffer = binary.AppendUvarint(buffer, entry.offset)
		buffer = binary.AppendUvarint(buffer, entry.length)
	}
	return buffer
}

func syncDirectory(directory string) error {
	handle, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer handle.Close()
	return handle.Sync()
}
