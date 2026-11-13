package bloom

import (
	"errors"
	"fmt"
	"testing"
)

func presentKey(number int) []byte {
	return []byte(fmt.Sprintf("present-%d", number))
}

func absentKey(number int) []byte {
	return []byte(fmt.Sprintf("absent-%d", number))
}

func TestNoFalseNegatives(t *testing.T) {
	const keys = 100000
	filter := New(keys, 0.01)
	for number := 0; number < keys; number++ {
		filter.Add(presentKey(number))
	}
	for number := 0; number < keys; number++ {
		if !filter.MayContain(presentKey(number)) {
			t.Fatalf("key %d was added but not found", number)
		}
	}
}

func TestMeasuredFalsePositiveRateMatchesConfigured(t *testing.T) {
	const keys = 100000
	cases := []struct {
		rate   float64
		probes int
	}{
		{0.1, 200000},
		{0.01, 400000},
		{0.001, 600000},
	}
	for _, c := range cases {
		filter := New(keys, c.rate)
		for number := 0; number < keys; number++ {
			filter.Add(presentKey(number))
		}
		falsePositives := 0
		for number := 0; number < c.probes; number++ {
			if filter.MayContain(absentKey(number)) {
				falsePositives++
			}
		}
		measured := float64(falsePositives) / float64(c.probes)
		t.Logf("configured %.3f measured %.5f bits %d hashes %d", c.rate, measured, filter.NumBits(), filter.Hashes())
		if measured < c.rate*0.7 || measured > c.rate*1.3 {
			t.Fatalf("configured %.3f but measured %.5f", c.rate, measured)
		}
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	filter := New(1000, 0.01)
	for number := 0; number < 1000; number++ {
		filter.Add(presentKey(number))
	}
	restored, err := Unmarshal(filter.Marshal())
	if err != nil {
		t.Fatal(err)
	}
	if restored.NumBits() != filter.NumBits() || restored.Hashes() != filter.Hashes() {
		t.Fatal("shape changed after round trip")
	}
	for number := 0; number < 1000; number++ {
		if !restored.MayContain(presentKey(number)) {
			t.Fatalf("key %d lost after round trip", number)
		}
	}
	for number := 0; number < 5000; number++ {
		if restored.MayContain(absentKey(number)) != filter.MayContain(absentKey(number)) {
			t.Fatalf("answer for absent key %d changed after round trip", number)
		}
	}
}

func TestUnmarshalRejectsBadData(t *testing.T) {
	good := New(100, 0.01).Marshal()

	short := good[:5]
	truncated := good[:len(good)-1]
	zeroHashes := append([]byte(nil), good...)
	zeroHashes[0] = 0
	tooManyHashes := append([]byte(nil), good...)
	tooManyHashes[0] = 200
	badBits := append([]byte(nil), good...)
	badBits[1]++

	for name, data := range map[string][]byte{
		"short":         short,
		"truncated":     truncated,
		"zero hashes":   zeroHashes,
		"many hashes":   tooManyHashes,
		"bad bit count": badBits,
	} {
		if _, err := Unmarshal(data); !errors.Is(err, ErrInvalid) {
			t.Fatalf("%s: got %v want ErrInvalid", name, err)
		}
	}
}

func TestTinyAndEmptyFilters(t *testing.T) {
	empty := New(0, 0.01)
	if empty.MayContain([]byte("anything")) {
		t.Fatal("empty filter claims to contain a key")
	}
	empty.Add([]byte("one"))
	if !empty.MayContain([]byte("one")) {
		t.Fatal("tiny filter lost its key")
	}
	odd := New(10, 5)
	odd.Add([]byte("x"))
	if !odd.MayContain([]byte("x")) {
		t.Fatal("filter with a bad rate lost its key")
	}
}

func BenchmarkAdd(b *testing.B) {
	filter := New(b.N+1, 0.01)
	keys := make([][]byte, 1024)
	for i := range keys {
		keys[i] = presentKey(i)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		filter.Add(keys[i%len(keys)])
	}
}

func BenchmarkMayContain(b *testing.B) {
	filter := New(100000, 0.01)
	keys := make([][]byte, 100000)
	for i := range keys {
		keys[i] = presentKey(i)
		filter.Add(keys[i])
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		filter.MayContain(keys[i%len(keys)])
	}
}
