package wal

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func writeWithBatch(t *testing.T, path string) (single Record, batch []Record, ends []int64) {
	t.Helper()
	single = Record{Op: OpPut, Key: []byte("before"), Value: []byte("1")}
	batch = []Record{
		{Op: OpPut, Key: []byte("data"), Value: []byte("new value")},
		{Op: OpDelete, Key: []byte("gone")},
		{Op: OpPut, Key: []byte("client"), Value: []byte{0, 0, 0, 7}},
		{Op: OpPut, Key: []byte("applied"), Value: []byte{9}},
	}
	log, _ := openCollect(t, path)
	if err := log.Append(single); err != nil {
		t.Fatal(err)
	}
	ends = append(ends, log.Size())
	if err := log.AppendBatch(batch); err != nil {
		t.Fatal(err)
	}
	ends = append(ends, log.Size())
	if err := log.Append(Record{Op: OpPut, Key: []byte("after"), Value: []byte("2")}); err != nil {
		t.Fatal(err)
	}
	ends = append(ends, log.Size())
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	return single, batch, ends
}

func TestBatchRoundTripKeepsOrder(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wal.log")
	single, batch, _ := writeWithBatch(t, path)
	log, got := openCollect(t, path)
	defer log.Close()
	want := append(append([]Record{single}, batch...), Record{Op: OpPut, Key: []byte("after"), Value: []byte("2")})
	sameRecords(t, "batch round trip", got, want)
}

func TestBatchIsAllOrNothingAtEveryCut(t *testing.T) {
	dir := t.TempDir()
	original := filepath.Join(dir, "original.log")
	single, batch, ends := writeWithBatch(t, original)
	data, err := os.ReadFile(original)
	if err != nil {
		t.Fatal(err)
	}
	for cut := 0; cut <= len(data); cut++ {
		path := filepath.Join(dir, "cut.log")
		if err := os.WriteFile(path, data[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		log, got := openCollect(t, path)
		log.Close()
		var want []Record
		if int64(cut) >= ends[0] {
			want = append(want, single)
		}
		if int64(cut) >= ends[1] {
			want = append(want, batch...)
		}
		if int64(cut) >= ends[2] {
			want = append(want, Record{Op: OpPut, Key: []byte("after"), Value: []byte("2")})
		}
		sameRecords(t, fmt.Sprintf("cut at %d", cut), got, want)
		os.Remove(path)
	}
}

func TestFlippedByteInsideBatchDropsTheWholeBatch(t *testing.T) {
	dir := t.TempDir()
	original := filepath.Join(dir, "original.log")
	single, _, ends := writeWithBatch(t, original)
	data, err := os.ReadFile(original)
	if err != nil {
		t.Fatal(err)
	}
	for position := ends[0]; position < ends[1]; position++ {
		damaged := append([]byte(nil), data...)
		damaged[position] ^= 0x55
		path := filepath.Join(dir, "damaged.log")
		if err := os.WriteFile(path, damaged, 0o644); err != nil {
			t.Fatal(err)
		}
		log, got := openCollect(t, path)
		log.Close()
		sameRecords(t, fmt.Sprintf("flip at %d", position), got, []Record{single})
		os.Remove(path)
	}
}

func TestBatchRejectsBadInput(t *testing.T) {
	log, _ := openCollect(t, filepath.Join(t.TempDir(), "wal.log"))
	defer log.Close()
	if err := log.AppendBatch(nil); err != nil {
		t.Fatalf("empty batch should be a no-op: %v", err)
	}
	if log.Size() != 0 {
		t.Fatal("empty batch wrote bytes")
	}
	err := log.AppendBatch([]Record{{Op: OpPut, Key: []byte("a")}, {Op: Op(9), Key: []byte("b")}})
	if err != ErrUnknownOp {
		t.Fatalf("got %v want ErrUnknownOp", err)
	}
	if log.Size() != 0 {
		t.Fatal("a rejected batch wrote bytes")
	}
}
