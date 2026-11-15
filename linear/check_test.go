package linear

import (
	"fmt"
	"math/rand"
	"testing"
)

func op(client int, kind Kind, key, input, output string, found bool, call, ret int64) Operation {
	return Operation{Client: client, Kind: kind, Key: key, Input: input, Output: output, Found: found, Call: call, Return: ret}
}

func pending(client int, kind Kind, key, input string, call int64) Operation {
	return Operation{Client: client, Kind: kind, Key: key, Input: input, Call: call, Pending: true}
}

func verdict(history []Operation) bool {
	result := Check(history, 5_000_000)
	if result.Unknown {
		panic("step limit reached")
	}
	return result.OK
}

func TestSequentialHistoryIsLinearizable(t *testing.T) {
	history := []Operation{
		op(1, Get, "k", "", "", false, 1, 2),
		op(1, Put, "k", "a", "", false, 3, 4),
		op(1, Get, "k", "", "a", true, 5, 6),
		op(1, Append, "k", "b", "", false, 7, 8),
		op(1, Get, "k", "", "ab", true, 9, 10),
		op(1, Delete, "k", "", "", false, 11, 12),
		op(1, Get, "k", "", "", false, 13, 14),
	}
	if !verdict(history) {
		t.Fatal("a plain sequential history was rejected")
	}
}

func TestReadOfAnOldValueAfterANewWriteFinishedIsRejected(t *testing.T) {
	history := []Operation{
		op(1, Put, "k", "old", "", false, 1, 2),
		op(1, Put, "k", "new", "", false, 3, 4),
		op(2, Get, "k", "", "old", true, 5, 6),
	}
	if verdict(history) {
		t.Fatal("a stale read after a completed write was accepted")
	}
}

func TestOverlappingReadMaySeeEitherValue(t *testing.T) {
	for _, seen := range []string{"old", "new"} {
		history := []Operation{
			op(1, Put, "k", "old", "", false, 1, 2),
			op(1, Put, "k", "new", "", false, 3, 8),
			op(2, Get, "k", "", seen, true, 4, 7),
		}
		if !verdict(history) {
			t.Fatalf("a read overlapping the write was rejected for value %q", seen)
		}
	}
}

func TestTwoReadsMayNotGoBackInTime(t *testing.T) {
	history := []Operation{
		op(1, Put, "k", "old", "", false, 1, 2),
		op(1, Put, "k", "new", "", false, 3, 10),
		op(2, Get, "k", "", "new", true, 4, 5),
		op(3, Get, "k", "", "old", true, 6, 7),
	}
	if verdict(history) {
		t.Fatal("a later read returned an older value than an earlier read")
	}
}

func TestReadOfAValueNobodyWroteIsRejected(t *testing.T) {
	history := []Operation{
		op(1, Put, "k", "a", "", false, 1, 2),
		op(2, Get, "k", "", "zzz", true, 3, 4),
	}
	if verdict(history) {
		t.Fatal("a read of a value nobody wrote was accepted")
	}
}

func TestDeletedKeyMustReadAsMissing(t *testing.T) {
	history := []Operation{
		op(1, Put, "k", "a", "", false, 1, 2),
		op(1, Delete, "k", "", "", false, 3, 4),
		op(2, Get, "k", "", "a", true, 5, 6),
	}
	if verdict(history) {
		t.Fatal("a deleted key was read after the delete finished")
	}
}

func TestAppendTwiceIsVisibleAsDuplicate(t *testing.T) {
	history := []Operation{
		op(1, Append, "k", "x;", "", false, 1, 2),
		op(2, Get, "k", "", "x;x;", true, 3, 4),
	}
	if verdict(history) {
		t.Fatal("one append produced two copies and the checker accepted it")
	}
}

func TestConcurrentAppendsMayLandInEitherOrder(t *testing.T) {
	for _, joined := range []string{"a;b;", "b;a;"} {
		history := []Operation{
			op(1, Append, "k", "a;", "", false, 1, 6),
			op(2, Append, "k", "b;", "", false, 2, 5),
			op(3, Get, "k", "", joined, true, 7, 8),
		}
		if !verdict(history) {
			t.Fatalf("order %q should be allowed", joined)
		}
	}
}

func TestAppendsThatFinishedInOrderCannotSwap(t *testing.T) {
	history := []Operation{
		op(1, Append, "k", "a;", "", false, 1, 2),
		op(2, Append, "k", "b;", "", false, 3, 4),
		op(3, Get, "k", "", "b;a;", true, 5, 6),
	}
	if verdict(history) {
		t.Fatal("appends that did not overlap were reordered")
	}
}

func TestPendingWriteMayOrMayNotHaveHappened(t *testing.T) {
	for _, case_ := range []struct {
		output string
		found  bool
	}{{"", false}, {"maybe", true}} {
		history := []Operation{
			pending(1, Put, "k", "maybe", 1),
			op(2, Get, "k", "", case_.output, case_.found, 2, 3),
		}
		if !verdict(history) {
			t.Fatalf("an unfinished put should explain a read of %+v", case_)
		}
	}
}

func TestPendingWriteCannotExplainAnImpossibleValue(t *testing.T) {
	history := []Operation{
		pending(1, Put, "k", "maybe", 1),
		op(2, Get, "k", "", "other", true, 2, 3),
	}
	if verdict(history) {
		t.Fatal("a value nobody wrote was explained by a pending put")
	}
}

func TestPendingWriteCannotTakeEffectBeforeItWasCalled(t *testing.T) {
	history := []Operation{
		op(2, Get, "k", "", "late", true, 1, 2),
		pending(1, Put, "k", "late", 5),
	}
	if verdict(history) {
		t.Fatal("a read saw the effect of a write that had not started yet")
	}
}

func TestKeysAreCheckedIndependently(t *testing.T) {
	history := []Operation{
		op(1, Put, "a", "1", "", false, 1, 2),
		op(1, Put, "b", "2", "", false, 3, 4),
		op(2, Get, "a", "", "1", true, 5, 6),
		op(2, Get, "b", "", "1", true, 7, 8),
	}
	result := Check(history, 1_000_000)
	if result.OK || result.Key != "b" {
		t.Fatalf("expected a failure on key b, got %+v", result)
	}
}

func TestEmptyHistoryIsLinearizable(t *testing.T) {
	if !verdict(nil) {
		t.Fatal("empty history rejected")
	}
}

func permutationsRespectingTime(ops []Operation) bool {
	used := make([]bool, len(ops))
	var search func(placed int, current state, lastReturn []int) bool
	search = func(placed int, current state, order []int) bool {
		if placed == len(ops) {
			return true
		}
		for candidate := range ops {
			if used[candidate] {
				continue
			}
			blocked := false
			for other := range ops {
				if !used[other] && other != candidate && ops[other].Return < ops[candidate].Call {
					blocked = true
					break
				}
			}
			if blocked {
				continue
			}
			next, ok := step(current, ops[candidate])
			if !ok {
				continue
			}
			used[candidate] = true
			if search(placed+1, next, order) {
				used[candidate] = false
				return true
			}
			used[candidate] = false
		}
		return false
	}
	return search(0, state{}, nil)
}

func randomHistory(random *rand.Rand, count int, lie bool) []Operation {
	var current state
	type slot struct {
		kind   Kind
		input  string
		output string
		found  bool
	}
	slots := make([]slot, count)
	for index := range slots {
		switch random.Intn(5) {
		case 0, 1:
			slots[index] = slot{kind: Get, output: current.value, found: current.exists}
		case 2:
			value := fmt.Sprintf("v%d", random.Intn(3))
			slots[index] = slot{kind: Put, input: value}
			current = state{exists: true, value: value}
		case 3:
			value := fmt.Sprintf("a%d", random.Intn(3))
			slots[index] = slot{kind: Append, input: value}
			current = state{exists: true, value: current.value + value}
		default:
			slots[index] = slot{kind: Delete}
			current = state{}
		}
	}
	if lie {
		for tries := 0; tries < 3; tries++ {
			pick := random.Intn(count)
			if slots[pick].kind == Get {
				slots[pick].found = random.Intn(2) == 0
				slots[pick].output = fmt.Sprintf("v%d", random.Intn(3))
			}
		}
	}
	ops := make([]Operation, count)
	for index, s := range slots {
		point := int64(index)*10 + 5
		ops[index] = Operation{
			Client: index % 3, Kind: s.kind, Key: "k", Input: s.input, Output: s.output, Found: s.found,
			Call:   point - int64(random.Intn(25)) - 1,
			Return: point + int64(random.Intn(25)) + 1,
		}
	}
	times := map[int64]bool{}
	for index := range ops {
		for times[ops[index].Call] {
			ops[index].Call--
		}
		times[ops[index].Call] = true
		for times[ops[index].Return] {
			ops[index].Return++
		}
		times[ops[index].Return] = true
	}
	return ops
}

func TestFastCheckerAgreesWithBruteForceOnRandomHistories(t *testing.T) {
	random := rand.New(rand.NewSource(31))
	accepted, rejected := 0, 0
	for round := 0; round < 4000; round++ {
		history := randomHistory(random, 2+random.Intn(7), round%2 == 1)
		want := permutationsRespectingTime(history)
		got := verdict(history)
		if got != want {
			t.Fatalf("round %d: checker says %v, brute force says %v for %+v", round, got, want, history)
		}
		if want {
			accepted++
		} else {
			rejected++
		}
	}
	t.Logf("%d histories accepted, %d rejected, all agreeing with brute force", accepted, rejected)
	if accepted < 500 || rejected < 200 {
		t.Fatalf("the random histories were too one-sided: %d accepted, %d rejected", accepted, rejected)
	}
}

func TestLongSequentialHistoryIsFast(t *testing.T) {
	var history []Operation
	var model state
	clock := int64(0)
	for i := 0; i < 3000; i++ {
		clock += 2
		if i%3 == 0 {
			value := fmt.Sprintf("v%d", i)
			history = append(history, op(1, Put, "k", value, "", false, clock, clock+1))
			model = state{exists: true, value: value}
		} else {
			history = append(history, op(1, Get, "k", "", model.value, model.exists, clock, clock+1))
		}
	}
	result := Check(history, 1_000_000)
	if !result.OK {
		t.Fatalf("rejected: %+v", result.Steps)
	}
	if result.Steps > 20000 {
		t.Fatalf("took %d steps for 3000 sequential operations", result.Steps)
	}
}

func TestRecorderOrdersCallsAndReturns(t *testing.T) {
	recorder := NewRecorder()
	first := recorder.Begin(1, Put, "k", "a")
	second := recorder.Begin(2, Get, "k", "")
	recorder.Finish(first, "", false)
	recorder.Finish(second, "a", true)
	third := recorder.Begin(1, Get, "k", "")
	history := recorder.History()
	if !(history[first].Call < history[second].Call && history[second].Call < history[first].Return && history[first].Return < history[second].Return) {
		t.Fatalf("unexpected timestamps: %+v", history)
	}
	if !history[third].Pending || history[first].Pending {
		t.Fatal("pending flags are wrong")
	}
	if history[third].Call < history[second].Return {
		t.Fatal("a call that began after a return got an earlier timestamp")
	}
}

func TestMissingResultAfterAFinishedPutIsRejected(t *testing.T) {
	history := []Operation{
		op(1, Put, "k", "a", "", false, 1, 2),
		op(2, Get, "k", "", "", false, 3, 4),
	}
	if verdict(history) {
		t.Fatal("a key that was written was reported as missing")
	}
}

func TestEmptyValueIsDifferentFromMissingKey(t *testing.T) {
	foundOnEmptyStore := []Operation{
		op(1, Get, "k", "", "", true, 1, 2),
	}
	if verdict(foundOnEmptyStore) {
		t.Fatal("an empty value was read from a key that never existed")
	}
	missingAfterEmptyPut := []Operation{
		op(1, Put, "k", "", "", false, 1, 2),
		op(2, Get, "k", "", "", false, 3, 4),
	}
	if verdict(missingAfterEmptyPut) {
		t.Fatal("a key holding an empty value was reported as missing")
	}
	emptyAfterEmptyPut := []Operation{
		op(1, Put, "k", "", "", false, 1, 2),
		op(2, Get, "k", "", "", true, 3, 4),
	}
	if !verdict(emptyAfterEmptyPut) {
		t.Fatal("reading back an empty value was rejected")
	}
}
