package replica

import (
	"encoding/binary"
	"errors"
)

var (
	ErrNotLeader  = errors.New("replica: not the leader or leadership changed")
	ErrTimeout    = errors.New("replica: no answer in time, the command may or may not have run")
	ErrClosed     = errors.New("replica: closed")
	ErrWrongShard = errors.New("replica: the key belongs to a different shard than the client assumed")
	ErrBadKey     = errors.New("replica: key must not be empty or start with a zero byte")
	ErrCorrupt    = errors.New("replica: corrupt command")
)

type Kind byte

const (
	KindGet    Kind = 1
	KindPut    Kind = 2
	KindDelete Kind = 3
	KindAppend Kind = 4
)

type Command struct {
	Kind     Kind
	Client   uint64
	Sequence uint64
	Key      []byte
	Value    []byte
}

type Result struct {
	Value []byte
	Found bool
}

func validKey(key []byte) bool {
	return len(key) > 0 && key[0] != 0
}

func (c Command) encode() []byte {
	out := make([]byte, 0, 1+8+8+binary.MaxVarintLen64+len(c.Key)+len(c.Value))
	out = append(out, byte(c.Kind))
	out = binary.BigEndian.AppendUint64(out, c.Client)
	out = binary.BigEndian.AppendUint64(out, c.Sequence)
	out = binary.AppendUvarint(out, uint64(len(c.Key)))
	out = append(out, c.Key...)
	out = append(out, c.Value...)
	return out
}

func decodeCommand(data []byte) (Command, error) {
	if len(data) < 17 {
		return Command{}, ErrCorrupt
	}
	command := Command{
		Kind:     Kind(data[0]),
		Client:   binary.BigEndian.Uint64(data[1:9]),
		Sequence: binary.BigEndian.Uint64(data[9:17]),
	}
	if command.Kind < KindGet || command.Kind > KindAppend {
		return Command{}, ErrCorrupt
	}
	keyLength, used := binary.Uvarint(data[17:])
	if used <= 0 {
		return Command{}, ErrCorrupt
	}
	rest := data[17+used:]
	if keyLength > uint64(len(rest)) {
		return Command{}, ErrCorrupt
	}
	command.Key = rest[:keyLength]
	command.Value = rest[keyLength:]
	return command, nil
}
