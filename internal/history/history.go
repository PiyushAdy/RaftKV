// Package history checks bounded single-key histories. Independent keys
// compose, so each workload uses a fresh key per round.
package history

import (
	"context"
	"time"

	"raftkv/pkg/kv"
)

type Op struct {
	Start, End            time.Time
	Method, Input, Output string
}

// Check searches legal serializations, respecting every non-overlap edge.
// Each round starts with an absent key, which reads as the empty string.
func Check(ops []Op) bool {
	if len(ops) > 63 {
		panic("history too large")
	}
	before := make([]uint64, len(ops))
	for i, a := range ops {
		for j, b := range ops {
			if b.End.Before(a.Start) {
				before[i] |= 1 << j
			}
		}
	}
	var visit func(uint64, string) bool
	visit = func(left uint64, value string) bool {
		if left == 0 {
			return true
		}
		for i, op := range ops {
			if left&(1<<i) == 0 || left&before[i] != 0 {
				continue
			}
			next := value
			switch op.Method {
			case "Get":
				if op.Output != value {
					continue
				}
			case "Put":
				next = op.Input
			case "Append":
				next += op.Input
			default:
				return false
			}
			if visit(left&^(1<<i), next) {
				return true
			}
		}
		return false
	}
	return visit((1<<len(ops))-1, "")
}

// Round overlaps three sessions and ends with a read that observes all
// completed writes. The optional hook runs alongside the first requests.
func Round(ctx context.Context, clients []*kv.Client, key string, hook func()) ([]Op, error) {
	ops := make([]Op, 7)
	run := func(client *kv.Client, i int, method, value string) error {
		op := &ops[i]
		op.Method = method
		op.Input = value
		op.Start = time.Now()
		a, err := client.Do(ctx, method, key, value)
		op.End = time.Now()
		op.Output = a.GetValue()
		return err
	}
	done := make(chan error, 3)
	for i := range 3 {
		go func() {
			method := "Append"
			if i == 0 {
				method = "Put"
			}
			err := run(clients[i], 2*i, method, string(rune('a'+i)))
			if err == nil {
				err = run(clients[i], 2*i+1, "Get", "")
			}
			done <- err
		}()
	}
	if hook != nil {
		hook()
	}
	var failure error
	for range 3 {
		if err := <-done; err != nil {
			failure = err
		}
	}
	if failure != nil {
		return ops, failure
	}
	return ops, run(clients[0], 6, "Get", "")
}
