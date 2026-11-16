package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

type Op byte

const (
	OpPut    Op = 1
	OpDelete Op = 2
	opBatch  Op = 3
)

const batchItemPrefix = 9

const (
	headerSize    = 8
	payloadPrefix = 5
)

var maxPayloadSize = 64 << 20

var (
	ErrClosed    = errors.New("wal: log is closed")
	ErrTooLarge  = errors.New("wal: record is too large")
	ErrUnknownOp = errors.New("wal: unknown operation")
	ErrBroken    = errors.New("wal: log is broken after a failed write or sync")
)

var checksumTable = crc32.MakeTable(crc32.Castagnoli)

type Record struct {
	Op    Op
	Key   []byte
	Value []byte
}

type Log struct {
	mu             sync.Mutex
	file           *os.File
	syncEveryWrite bool
	size           int64
	dropped        int64
	broken         error
	closed         bool
}

func Open(path string, syncEveryWrite bool, apply func(Record)) (*Log, error) {
	_, statErr := os.Stat(path)
	created := errors.Is(statErr, os.ErrNotExist)

	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if created {
		if err := syncDirectory(filepath.Dir(path)); err != nil {
			file.Close()
			return nil, err
		}
	}

	good, err := replay(file, apply)
	if err != nil {
		file.Close()
		return nil, err
	}
	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, err
	}
	dropped := info.Size() - good
	if dropped > 0 {
		if err := file.Truncate(good); err != nil {
			file.Close()
			return nil, err
		}
		if err := file.Sync(); err != nil {
			file.Close()
			return nil, err
		}
	}
	if _, err := file.Seek(good, io.SeekStart); err != nil {
		file.Close()
		return nil, err
	}

	return &Log{
		file:           file,
		syncEveryWrite: syncEveryWrite,
		size:           good,
		dropped:        dropped,
	}, nil
}

func (l *Log) Append(record Record) error {
	if record.Op != OpPut && record.Op != OpDelete {
		return ErrUnknownOp
	}
	if payloadPrefix+len(record.Key)+len(record.Value) > maxPayloadSize {
		return ErrTooLarge
	}
	return l.write(encode(record), l.syncEveryWrite)
}

func (l *Log) AppendBatch(records []Record) error {
	return l.appendBatch(records, l.syncEveryWrite)
}

func (l *Log) AppendBatchUnsynced(records []Record) error {
	return l.appendBatch(records, false)
}

func (l *Log) appendBatch(records []Record, sync bool) error {
	if len(records) == 0 {
		return nil
	}
	size := 0
	for _, record := range records {
		if record.Op != OpPut && record.Op != OpDelete {
			return ErrUnknownOp
		}
		size += batchItemPrefix + len(record.Key) + len(record.Value)
	}
	if payloadPrefix+size > maxPayloadSize {
		return ErrTooLarge
	}
	body := make([]byte, 0, size)
	for _, record := range records {
		body = append(body, byte(record.Op))
		body = binary.LittleEndian.AppendUint32(body, uint32(len(record.Key)))
		body = binary.LittleEndian.AppendUint32(body, uint32(len(record.Value)))
		body = append(body, record.Key...)
		body = append(body, record.Value...)
	}
	return l.write(encode(Record{Op: opBatch, Value: body}), sync)
}

func (l *Log) write(buffer []byte, sync bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if l.broken != nil {
		return fmt.Errorf("%w: %v", ErrBroken, l.broken)
	}

	if _, err := l.file.Write(buffer); err != nil {
		if rollbackErr := l.rollback(); rollbackErr != nil {
			l.broken = err
		}
		return err
	}
	l.size += int64(len(buffer))

	if sync {
		if err := l.file.Sync(); err != nil {
			l.broken = err
			return err
		}
	}
	return nil
}

func (l *Log) Sync() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	if l.broken != nil {
		return fmt.Errorf("%w: %v", ErrBroken, l.broken)
	}
	if err := l.file.Sync(); err != nil {
		l.broken = err
		return err
	}
	return nil
}

func (l *Log) Size() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.size
}

func (l *Log) Dropped() int64 {
	return l.dropped
}

func (l *Log) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return ErrClosed
	}
	l.closed = true
	syncErr := l.file.Sync()
	closeErr := l.file.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}

func (l *Log) rollback() error {
	if err := l.file.Truncate(l.size); err != nil {
		return err
	}
	_, err := l.file.Seek(l.size, io.SeekStart)
	return err
}

func encode(record Record) []byte {
	payloadSize := payloadPrefix + len(record.Key) + len(record.Value)
	buffer := make([]byte, headerSize+payloadSize)
	binary.LittleEndian.PutUint32(buffer[4:8], uint32(payloadSize))
	payload := buffer[headerSize:]
	payload[0] = byte(record.Op)
	binary.LittleEndian.PutUint32(payload[1:5], uint32(len(record.Key)))
	copy(payload[payloadPrefix:], record.Key)
	copy(payload[payloadPrefix+len(record.Key):], record.Value)
	binary.LittleEndian.PutUint32(buffer[0:4], crc32.Checksum(buffer[4:], checksumTable))
	return buffer
}

func decode(payload []byte) ([]Record, bool) {
	if len(payload) < payloadPrefix {
		return nil, false
	}
	op := Op(payload[0])
	if op != OpPut && op != OpDelete && op != opBatch {
		return nil, false
	}
	keyLength := int(binary.LittleEndian.Uint32(payload[1:5]))
	if keyLength > len(payload)-payloadPrefix {
		return nil, false
	}
	key := payload[payloadPrefix : payloadPrefix+keyLength]
	value := payload[payloadPrefix+keyLength:]
	if op == opBatch {
		if keyLength != 0 {
			return nil, false
		}
		return decodeBatch(value)
	}
	return []Record{{Op: op, Key: key, Value: value}}, true
}

func decodeBatch(body []byte) ([]Record, bool) {
	var records []Record
	for len(body) > 0 {
		if len(body) < batchItemPrefix {
			return nil, false
		}
		op := Op(body[0])
		if op != OpPut && op != OpDelete {
			return nil, false
		}
		keyLength := uint64(binary.LittleEndian.Uint32(body[1:5]))
		valueLength := uint64(binary.LittleEndian.Uint32(body[5:9]))
		rest := body[batchItemPrefix:]
		if keyLength+valueLength > uint64(len(rest)) {
			return nil, false
		}
		records = append(records, Record{
			Op:    op,
			Key:   rest[:keyLength],
			Value: rest[keyLength : keyLength+valueLength],
		})
		body = rest[keyLength+valueLength:]
	}
	if len(records) == 0 {
		return nil, false
	}
	return records, true
}

func replay(file *os.File, apply func(Record)) (int64, error) {
	reader := bufio.NewReaderSize(file, 1<<20)
	header := make([]byte, headerSize)
	var offset int64

	for {
		if _, err := io.ReadFull(reader, header); err != nil {
			return offset, endOfLog(err)
		}
		length := binary.LittleEndian.Uint32(header[4:8])
		if length < payloadPrefix || int64(length) > int64(maxPayloadSize) {
			return offset, nil
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(reader, payload); err != nil {
			return offset, endOfLog(err)
		}
		sum := crc32.Update(crc32.Checksum(header[4:8], checksumTable), checksumTable, payload)
		if sum != binary.LittleEndian.Uint32(header[0:4]) {
			return offset, nil
		}
		records, ok := decode(payload)
		if !ok {
			return offset, nil
		}
		for _, record := range records {
			apply(record)
		}
		offset += headerSize + int64(length)
	}
}

func endOfLog(err error) error {
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return nil
	}
	return err
}

func syncDirectory(directory string) error {
	handle, err := os.Open(directory)
	if err != nil {
		return err
	}
	defer handle.Close()
	return handle.Sync()
}
