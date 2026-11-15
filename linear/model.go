package linear

type Kind byte

const (
	Get Kind = iota + 1
	Put
	Delete
	Append
)

func (k Kind) String() string {
	switch k {
	case Get:
		return "get"
	case Put:
		return "put"
	case Delete:
		return "delete"
	case Append:
		return "append"
	}
	return "unknown"
}

type Operation struct {
	Client  int
	Kind    Kind
	Key     string
	Input   string
	Output  string
	Found   bool
	Call    int64
	Return  int64
	Pending bool
}

type state struct {
	exists bool
	value  string
}

func step(current state, op Operation) (state, bool) {
	switch op.Kind {
	case Put:
		return state{exists: true, value: op.Input}, true
	case Delete:
		return state{}, true
	case Append:
		return state{exists: true, value: current.value + op.Input}, true
	case Get:
		if op.Found != current.exists {
			return current, false
		}
		if op.Found && op.Output != current.value {
			return current, false
		}
		return current, true
	}
	return current, false
}
