package linear

import (
	"sort"
	"strconv"
)

type Result struct {
	OK         bool
	Unknown    bool
	Key        string
	Operations []Operation
	Steps      int
}

type event struct {
	op      int
	isCall  bool
	final   bool
	time    int64
	partner *event
	prev    *event
	next    *event
}

func Check(history []Operation, stepLimit int) Result {
	byKey := map[string][]Operation{}
	var keys []string
	for _, op := range history {
		if op.Pending && op.Kind == Get {
			continue
		}
		if _, seen := byKey[op.Key]; !seen {
			keys = append(keys, op.Key)
		}
		byKey[op.Key] = append(byKey[op.Key], op)
	}
	sort.Strings(keys)

	total := 0
	for _, key := range keys {
		ok, steps := checkKey(byKey[key], stepLimit)
		total += steps
		if !ok && steps >= stepLimit {
			return Result{Unknown: true, Key: key, Operations: byKey[key], Steps: total}
		}
		if !ok {
			return Result{Key: key, Operations: byKey[key], Steps: total}
		}
	}
	return Result{OK: true, Steps: total}
}

func buildList(ops []Operation) *event {
	events := make([]*event, 0, 2*len(ops))
	for index, op := range ops {
		call := &event{op: index, isCall: true, time: op.Call}
		ret := &event{op: index, time: op.Return, final: op.Pending}
		if op.Pending {
			ret.time = 1<<62 + int64(index)
		}
		call.partner = ret
		ret.partner = call
		events = append(events, call, ret)
	}
	sort.Slice(events, func(a, b int) bool { return events[a].time < events[b].time })
	head := &event{}
	previous := head
	for _, current := range events {
		previous.next = current
		current.prev = previous
		previous = current
	}
	return head
}

func lift(call *event) {
	call.prev.next = call.next
	if call.next != nil {
		call.next.prev = call.prev
	}
	ret := call.partner
	ret.prev.next = ret.next
	if ret.next != nil {
		ret.next.prev = ret.prev
	}
}

func unlift(call *event) {
	ret := call.partner
	ret.prev.next = ret
	if ret.next != nil {
		ret.next.prev = ret
	}
	call.prev.next = call
	if call.next != nil {
		call.next.prev = call
	}
}

type frame struct {
	call  *event
	state state
}

func cacheKey(done []uint64, current state) string {
	buffer := make([]byte, 0, len(done)*8+2+len(current.value))
	for _, word := range done {
		buffer = strconv.AppendUint(buffer, word, 16)
		buffer = append(buffer, ',')
	}
	if current.exists {
		buffer = append(buffer, '1')
	} else {
		buffer = append(buffer, '0')
	}
	return string(append(buffer, current.value...))
}

func checkKey(ops []Operation, stepLimit int) (bool, int) {
	head := buildList(ops)
	done := make([]uint64, (len(ops)+63)/64)
	seen := map[string]struct{}{}
	var stack []frame
	var current state
	steps := 0

	entry := head.next
	for head.next != nil {
		steps++
		if steps >= stepLimit {
			return false, steps
		}
		if entry.isCall {
			next, ok := step(current, ops[entry.op])
			if ok {
				done[entry.op/64] |= 1 << (entry.op % 64)
				key := cacheKey(done, next)
				if _, repeated := seen[key]; !repeated {
					seen[key] = struct{}{}
					stack = append(stack, frame{call: entry, state: current})
					current = next
					lift(entry)
					entry = head.next
					continue
				}
				done[entry.op/64] &^= 1 << (entry.op % 64)
			}
			entry = entry.next
			continue
		}
		if entry.final {
			return true, steps
		}
		if len(stack) == 0 {
			return false, steps
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		done[top.call.op/64] &^= 1 << (top.call.op % 64)
		current = top.state
		unlift(top.call)
		entry = top.call.next
	}
	return true, steps
}
