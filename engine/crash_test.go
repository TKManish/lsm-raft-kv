package engine

import (
	"bufio"
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
)

func crashKey(index int) []byte {
	return []byte(fmt.Sprintf("key-%08d", index))
}

func crashValue(index int) []byte {
	return bytes.Repeat([]byte(fmt.Sprintf("v%d-", index)), 1+index%40)
}

func TestCrashChild(t *testing.T) {
	dir := os.Getenv("CRASH_DIR")
	if dir == "" {
		t.Skip("runs only as a child of the crash recovery tests")
	}
	start, err := strconv.Atoi(os.Getenv("CRASH_START"))
	if err != nil {
		t.Fatal(err)
	}
	memtableSize, err := strconv.ParseInt(os.Getenv("CRASH_MEMTABLE"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	db, err := Open(dir, Options{Sync: os.Getenv("CRASH_SYNC") == "1", MemtableSize: memtableSize})
	if err != nil {
		t.Fatal(err)
	}
	for index := start; ; index++ {
		if err := db.Put(crashKey(index), crashValue(index)); err != nil {
			t.Fatal(err)
		}
		fmt.Println(index)
	}
}

func runChildUntilKilled(t *testing.T, dir string, start int, syncEveryWrite bool, memtableSize int64, target int) int {
	t.Helper()
	syncFlag := "0"
	if syncEveryWrite {
		syncFlag = "1"
	}
	command := exec.Command(os.Args[0], "-test.run=^TestCrashChild$", "-test.timeout=2m")
	command.Env = append(os.Environ(),
		"CRASH_DIR="+dir,
		"CRASH_START="+strconv.Itoa(start),
		"CRASH_SYNC="+syncFlag,
		"CRASH_MEMTABLE="+strconv.FormatInt(memtableSize, 10),
	)
	command.Stderr = os.Stderr
	pipe, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}

	reader := bufio.NewReader(pipe)
	lastAcked := -1
	acks := 0
	killed := false
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			break
		}
		number, convErr := strconv.Atoi(strings.TrimSpace(line))
		if convErr != nil {
			continue
		}
		lastAcked = number
		acks++
		if acks == target && !killed {
			if err := command.Process.Kill(); err != nil {
				t.Fatal(err)
			}
			killed = true
		}
	}
	command.Wait()
	if !killed {
		t.Fatalf("child stopped after %d acknowledged writes, before the kill at %d", acks, target)
	}
	return lastAcked
}

func runCrashRounds(t *testing.T, syncEveryWrite bool, memtableSize int64) {
	dir := t.TempDir()
	random := rand.New(rand.NewSource(11))
	start := 0

	for round := 0; round < 8; round++ {
		target := 50 + random.Intn(350)
		lastAcked := runChildUntilKilled(t, dir, start, syncEveryWrite, memtableSize, target)

		db, err := Open(dir, Options{Sync: syncEveryWrite, MemtableSize: memtableSize})
		if err != nil {
			t.Fatal(err)
		}
		for index := 0; index <= lastAcked; index++ {
			value, found := mustGet(t, db, crashKey(index))
			if !found || !bytes.Equal(value, crashValue(index)) {
				t.Fatalf("round %d: acknowledged key %d lost or wrong, last acknowledged was %d", round, index, lastAcked)
			}
		}
		firstMissing := lastAcked + 1
		for {
			if _, found := mustGet(t, db, crashKey(firstMissing)); !found {
				break
			}
			firstMissing++
		}
		if firstMissing > lastAcked+2 {
			t.Fatalf("round %d: %d keys beyond the last acknowledged one were recovered", round, firstMissing-lastAcked-1)
		}
		for index := firstMissing; index < firstMissing+20; index++ {
			if _, found := mustGet(t, db, crashKey(index)); found {
				t.Fatalf("round %d: key %d exists after a gap", round, index)
			}
		}
		t.Logf("round %d: acknowledged up to %d, recovered up to %d, tables %d, dropped %d bytes", round, lastAcked, firstMissing-1, db.Stats().Tables, db.DroppedOnOpen())
		if err := db.Close(); err != nil {
			t.Fatal(err)
		}
		start = firstMissing
	}
}

func TestCrashRecoveryWithSync(t *testing.T) {
	runCrashRounds(t, true, 0)
}

func TestCrashRecoveryWithoutSync(t *testing.T) {
	runCrashRounds(t, false, 0)
}

func TestCrashRecoveryWithSyncAndFlushes(t *testing.T) {
	runCrashRounds(t, true, 8<<10)
}

func TestCrashRecoveryWithoutSyncAndFlushes(t *testing.T) {
	runCrashRounds(t, false, 8<<10)
}
