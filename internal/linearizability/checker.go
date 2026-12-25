package linearizability

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
)

// OpType identifies the register/KV operation recorded in a client history.
type OpType string

const (
	OpGet OpType = "GET"
	OpPut OpType = "PUT"
	OpCAS OpType = "CAS"
)

// Operation represents one concurrent client invocation and its response interval
// [CallTime, ReturnTime].
//
// If Indeterminate is true (e.g., a write/CAS that timed out during a network
// partition), the checker permits the operation either to have taken effect at
// some point at or after CallTime, or to have never taken effect (standard
// Jepsen/Knossos/Porcupine unknown-outcome semantics).
type Operation struct {
	ID            int    `json:"id"`
	ClientID      int64  `json:"client_id"`
	Type          OpType `json:"type"`
	Key           string `json:"key"`
	Value         string `json:"value,omitempty"`
	Expected      string `json:"expected,omitempty"`
	ResultValue   string `json:"result_value,omitempty"`
	ResultFound   bool   `json:"result_found,omitempty"`
	ResultSwapped bool   `json:"result_swapped,omitempty"`
	CallTime      int64  `json:"call_time"`
	ReturnTime    int64  `json:"return_time"`
	Indeterminate bool   `json:"indeterminate,omitempty"`
}

// CheckOptions configures bounds on the linearizability state-space search.
type CheckOptions struct {
	MaxStatesPerKey int
}

// KeyResult reports the verification verdict for a single key's sub-history.
type KeyResult struct {
	Key           string `json:"key"`
	Linearizable  bool   `json:"linearizable"`
	NumOps        int    `json:"num_ops"`
	CheckedStates int    `json:"checked_states"`
	Linearization []int  `json:"linearization,omitempty"`
	Violation     string `json:"violation,omitempty"`
}

// CheckResult aggregates linearizability verification across all keys.
type CheckResult struct {
	Linearizable  bool        `json:"linearizable"`
	NumOps        int         `json:"num_ops"`
	NumKeys       int         `json:"num_keys"`
	CheckedStates int         `json:"checked_states"`
	KeyResults    []KeyResult `json:"key_results"`
	Violation     string      `json:"violation,omitempty"`
}

type regState struct {
	exists bool
	value  string
}

// Check verifies whether the concurrent history of Get/Put/CAS operations is
// linearizable with respect to a sequential atomic key-value register specification.
//
// By the Herlihy & Wing (1990) Locality Theorem, linearizability is a local
// property: a multi-key history is linearizable if and only if each single-key
// projection is linearizable. Partitioning by key preserves exactness while
// keeping state-space search fast.
func Check(ops []Operation, opts CheckOptions) CheckResult {
	if opts.MaxStatesPerKey <= 0 {
		opts.MaxStatesPerKey = 250_000
	}

	byKey := make(map[string][]Operation)
	var keys []string
	for _, op := range ops {
		if _, exists := byKey[op.Key]; !exists {
			keys = append(keys, op.Key)
		}
		byKey[op.Key] = append(byKey[op.Key], op)
	}
	slices.Sort(keys)

	res := CheckResult{
		Linearizable: true,
		NumOps:       len(ops),
		NumKeys:      len(keys),
		KeyResults:   make([]KeyResult, 0, len(keys)),
	}

	for _, k := range keys {
		kr := checkSingleKey(k, byKey[k], opts.MaxStatesPerKey)
		res.KeyResults = append(res.KeyResults, kr)
		res.CheckedStates += kr.CheckedStates
		if !kr.Linearizable && res.Linearizable {
			res.Linearizable = false
			res.Violation = kr.Violation
		}
	}

	return res
}

type bitset []uint64

func newBitset(n int) bitset {
	words := (n + 63) / 64
	if words == 0 {
		words = 1
	}
	return make(bitset, words)
}

func (b bitset) clone() bitset {
	cp := make(bitset, len(b))
	copy(cp, b)
	return cp
}

func (b bitset) set(i int) {
	b[i/64] |= 1 << uint(i%64)
}

func (b bitset) clear(i int) {
	b[i/64] &^= 1 << uint(i%64)
}

func (b bitset) has(i int) bool {
	return (b[i/64] & (1 << uint(i%64))) != 0
}

func memoKey(rem bitset, st regState) string {
	var sb strings.Builder
	sb.Grow(len(rem)*17 + len(st.value) + 4)
	for _, w := range rem {
		sb.WriteString(strconv.FormatUint(w, 16))
		sb.WriteByte(',')
	}
	if st.exists {
		sb.WriteByte('1')
	} else {
		sb.WriteByte('0')
	}
	sb.WriteByte(':')
	sb.WriteString(st.value)
	return sb.String()
}

func checkSingleKey(key string, rawOps []Operation, maxStates int) KeyResult {
	if len(rawOps) == 0 {
		return KeyResult{Key: key, Linearizable: true}
	}

	// Copy and sort operations by ReturnTime (then CallTime, then ID) so the
	// earliest-returning remaining operation is found quickly.
	ops := slices.Clone(rawOps)
	slices.SortFunc(ops, func(a, b Operation) int {
		aRet, bRet := a.ReturnTime, b.ReturnTime
		if a.Indeterminate {
			aRet = math.MaxInt64
		}
		if b.Indeterminate {
			bRet = math.MaxInt64
		}
		if aRet != bRet {
			if aRet < bRet {
				return -1
			}
			return 1
		}
		if a.CallTime != b.CallTime {
			if a.CallTime < b.CallTime {
				return -1
			}
			return 1
		}
		return a.ID - b.ID
	})

	n := len(ops)
	rem := newBitset(n)
	detCount := 0
	for i := 0; i < n; i++ {
		rem.set(i)
		if !ops[i].Indeterminate {
			detCount++
		}
	}

	visited := make(map[string]struct{}, 1024)
	checked := 0
	budgetExceeded := false

	// Track deepest reached linearization prefix for diagnostic violation reports.
	bestDepth := -1
	bestState := regState{}
	bestBlockingIdx := -1

	order := make([]int, 0, n)

	var dfs func(remDet int, st regState, depth int) bool
	dfs = func(remDet int, st regState, depth int) bool {
		if remDet == 0 {
			// All determinate operations have been validly linearized; any
			// remaining indeterminate operations never took effect.
			return true
		}

		if checked >= maxStates {
			budgetExceeded = true
			return false
		}
		checked++

		mk := memoKey(rem, st)
		if _, seen := visited[mk]; seen {
			return false
		}
		visited[mk] = struct{}{}

		// Find the minimum ReturnTime among all remaining determinate operations.
		// Because ops are sorted by ReturnTime, the first remaining determinate op
		// has the global minimum ReturnTime!
		minRet := int64(math.MaxInt64)
		earliestIdx := -1
		for i := 0; i < n; i++ {
			if rem.has(i) && !ops[i].Indeterminate {
				minRet = ops[i].ReturnTime
				earliestIdx = i
				break
			}
		}

		if depth > bestDepth {
			bestDepth = depth
			bestState = st
			bestBlockingIdx = earliestIdx
		}

		// Any candidate next operation must have started strictly before (or at)
		// the earliest return time of all remaining determinate operations.
		// Using CallTime <= minRet accommodates coarse or identical timestamps.
		for i := 0; i < n; i++ {
			if !rem.has(i) {
				continue
			}
			op := ops[i]
			if op.CallTime > minRet {
				continue
			}

			if op.Indeterminate {
				// Indeterminate write/CAS: may have taken effect here.
				nextSt, ok := applyIndeterminate(op, st)
				if !ok {
					continue
				}
				rem.clear(i)
				order = append(order, op.ID)
				if dfs(remDet, nextSt, depth+1) {
					return true
				}
				order = order[:len(order)-1]
				rem.set(i)
				if budgetExceeded {
					return false
				}
				continue
			}

			nextSt, ok := applyDeterminate(op, st)
			if !ok {
				continue
			}
			rem.clear(i)
			order = append(order, op.ID)
			if dfs(remDet-1, nextSt, depth+1) {
				return true
			}
			order = order[:len(order)-1]
			rem.set(i)
			if budgetExceeded {
				return false
			}
		}
		return false
	}

	ok := dfs(detCount, regState{}, 0)
	if ok {
		return KeyResult{
			Key:           key,
			Linearizable:  true,
			NumOps:        n,
			CheckedStates: checked,
			Linearization: slices.Clone(order),
		}
	}

	violation := fmt.Sprintf("key %q: non-linearizable history", key)
	if budgetExceeded {
		violation = fmt.Sprintf("key %q: search budget (%d states) exceeded without finding linearization", key, maxStates)
	} else if bestBlockingIdx >= 0 && bestBlockingIdx < n {
		op := ops[bestBlockingIdx]
		stateDesc := "<unset>"
		if bestState.exists {
			stateDesc = fmt.Sprintf("%q", bestState.value)
		}
		violation = fmt.Sprintf(
			"key %q: linearizability violation after %d/%d ops; earliest-returning op #%d (%s) cannot match reachable register state %s",
			key, bestDepth, detCount, op.ID, describeOp(op), stateDesc,
		)
	}

	return KeyResult{
		Key:           key,
		Linearizable:  false,
		NumOps:        n,
		CheckedStates: checked,
		Violation:     violation,
	}
}

func applyDeterminate(op Operation, st regState) (regState, bool) {
	switch op.Type {
	case OpGet:
		if op.ResultFound != st.exists {
			return st, false
		}
		if st.exists && op.ResultValue != st.value {
			return st, false
		}
		return st, true

	case OpPut:
		return regState{exists: true, value: op.Value}, true

	case OpCAS:
		matches := (!st.exists && op.Expected == "") || (st.exists && st.value == op.Expected)
		if op.ResultSwapped {
			if !matches {
				return st, false
			}
			if op.ResultValue != st.value {
				return st, false
			}
			return regState{exists: true, value: op.Value}, true
		}
		if matches {
			return st, false
		}
		if op.ResultValue != st.value {
			return st, false
		}
		return st, true

	default:
		return st, false
	}
}

func applyIndeterminate(op Operation, st regState) (regState, bool) {
	switch op.Type {
	case OpPut:
		return regState{exists: true, value: op.Value}, true
	case OpCAS:
		matches := (!st.exists && op.Expected == "") || (st.exists && st.value == op.Expected)
		if !matches {
			return st, false
		}
		return regState{exists: true, value: op.Value}, true
	case OpGet:
		// Indeterminate reads have no side effects on register state.
		return st, false
	default:
		return st, false
	}
}

func describeOp(op Operation) string {
	switch op.Type {
	case OpGet:
		if !op.ResultFound {
			return "GET -> <not found>"
		}
		return fmt.Sprintf("GET -> %q", op.ResultValue)
	case OpPut:
		return fmt.Sprintf("PUT(%q)", op.Value)
	case OpCAS:
		return fmt.Sprintf("CAS(%q -> %q) => swapped=%t prev=%q", op.Expected, op.Value, op.ResultSwapped, op.ResultValue)
	default:
		return string(op.Type)
	}
}
