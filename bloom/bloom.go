package bloom

import (
	"encoding/binary"
	"errors"
	"math"
)

const maxHashes = 30

const headerSize = 9

var ErrInvalid = errors.New("bloom: invalid filter data")

type Filter struct {
	bits    []byte
	numBits uint64
	hashes  int
}

func New(expectedKeys int, falsePositiveRate float64) *Filter {
	if expectedKeys < 1 {
		expectedKeys = 1
	}
	if falsePositiveRate <= 0 || falsePositiveRate >= 1 {
		falsePositiveRate = 0.01
	}
	bitsPerKey := -math.Log(falsePositiveRate) / (math.Ln2 * math.Ln2)
	numBits := uint64(math.Ceil(float64(expectedKeys) * bitsPerKey))
	if numBits < 64 {
		numBits = 64
	}
	numBits = (numBits + 7) &^ 7

	hashes := int(math.Round(bitsPerKey * math.Ln2))
	if hashes < 1 {
		hashes = 1
	}
	if hashes > maxHashes {
		hashes = maxHashes
	}
	return &Filter{bits: make([]byte, numBits/8), numBits: numBits, hashes: hashes}
}

func (f *Filter) Add(key []byte) {
	first, step := hashKey(key)
	for i := 0; i < f.hashes; i++ {
		position := (first + uint64(i)*step) % f.numBits
		f.bits[position/8] |= 1 << (position % 8)
	}
}

func (f *Filter) MayContain(key []byte) bool {
	first, step := hashKey(key)
	for i := 0; i < f.hashes; i++ {
		position := (first + uint64(i)*step) % f.numBits
		if f.bits[position/8]&(1<<(position%8)) == 0 {
			return false
		}
	}
	return true
}

func (f *Filter) NumBits() uint64 {
	return f.numBits
}

func (f *Filter) Hashes() int {
	return f.hashes
}

func (f *Filter) Marshal() []byte {
	out := make([]byte, headerSize+len(f.bits))
	out[0] = byte(f.hashes)
	binary.LittleEndian.PutUint64(out[1:headerSize], f.numBits)
	copy(out[headerSize:], f.bits)
	return out
}

func Unmarshal(data []byte) (*Filter, error) {
	if len(data) < headerSize {
		return nil, ErrInvalid
	}
	hashes := int(data[0])
	numBits := binary.LittleEndian.Uint64(data[1:headerSize])
	bits := data[headerSize:]
	if hashes < 1 || hashes > maxHashes || numBits < 8 || numBits%8 != 0 {
		return nil, ErrInvalid
	}
	if uint64(len(bits)) != numBits/8 {
		return nil, ErrInvalid
	}
	return &Filter{
		bits:    append([]byte(nil), bits...),
		numBits: numBits,
		hashes:  hashes,
	}, nil
}

func hashKey(key []byte) (uint64, uint64) {
	hash := uint64(14695981039346656037)
	for _, b := range key {
		hash ^= uint64(b)
		hash *= 1099511628211
	}
	first := mix(hash)
	step := mix(hash^0x9e3779b97f4a7c15) | 1
	return first, step
}

func mix(value uint64) uint64 {
	value ^= value >> 30
	value *= 0xbf58476d1ce4e5b9
	value ^= value >> 27
	value *= 0x94d049bb133111eb
	value ^= value >> 31
	return value
}
