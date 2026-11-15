package linear

import "sync"

type Recorder struct {
	mu    sync.Mutex
	clock int64
	ops   []Operation
}

func NewRecorder() *Recorder {
	return &Recorder{}
}

func (r *Recorder) Begin(client int, kind Kind, key, input string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clock++
	r.ops = append(r.ops, Operation{
		Client:  client,
		Kind:    kind,
		Key:     key,
		Input:   input,
		Call:    r.clock,
		Pending: true,
	})
	return len(r.ops) - 1
}

func (r *Recorder) Finish(id int, output string, found bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.clock++
	r.ops[id].Output = output
	r.ops[id].Found = found
	r.ops[id].Return = r.clock
	r.ops[id].Pending = false
}

func (r *Recorder) History() []Operation {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Operation(nil), r.ops...)
}
