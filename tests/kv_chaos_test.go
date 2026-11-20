package tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	"raftkv/internal/history"
	"raftkv/pkg/kv"
	pb "raftkv/proto"
)

func TestPartitionAndChaos(t *testing.T) {
	for _, size := range []int{3, 5} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			c := setup(t, size, 0)
			clients := []*kv.Client{c.client(), c.client(), c.client()}
			ctx := deadline(t)
			cl := clients[0]
			if err := cl.Put(ctx, "key", "initial"); err != nil {
				t.Fatal(err)
			}
			old := c.leader(-1)
			group := []int{old}
			if size == 5 {
				group = append(group, (old+1)%size)
			}
			c.net.Partition(group)
			isolated := c.nodes[old]
			probe := func(read bool) {
				short, cancel := context.WithTimeout(ctx, 130*time.Millisecond)
				defer cancel()
				q := &pb.Request{ClientId: "isolated", SeqNum: 1, Key: "key", Value: "lost"}
				var a *pb.Result
				var err error
				if read {
					q.SeqNum++
					a, err = isolated.Get(short, q)
				} else {
					a, err = isolated.Append(short, q)
				}
				if err == nil && a.Error == "" {
					t.Fatal("minority replied successfully")
				}
			}
			probe(false)
			c.leader(old)
			if err := cl.Append(ctx, "key", "!"); err != nil {
				t.Fatal(err)
			}
			probe(true)
			c.net.Partition()
			eventually(t, func() bool {
				_, commit, _, l := isolated.Raft.Status()
				return l >= 0 && l != old && commit >= 4
			})
			if v, err := cl.Get(ctx, "key"); err != nil || v != "initial!" {
				t.Fatal(v, err)
			}
			c.net.Faults(.15, 25*time.Millisecond)
			for i := range 10 {
				ops, err := history.Round(ctx, clients, fmt.Sprint(i), nil)
				if err != nil || !history.Check(ops) {
					t.Fatal(ops, err)
				}
			}
		})
	}
}

func TestChecker(t *testing.T) {
	now := time.Now()
	ops := []history.Op{{Start: now, End: now.Add(time.Second), Method: "Put", Input: "x"},
		{Start: now.Add(2 * time.Second), End: now.Add(3 * time.Second), Method: "Get"}}
	if history.Check(ops) {
		t.Fatal("accepted stale read")
	}
	ops[1].Start = now
	if !history.Check(ops) {
		t.Fatal("rejected overlapping read")
	}
}

// Model a lost response by replaying the exact request across an election.
// A duplicate Get must return its original result even after a later write.
func TestLostReply(t *testing.T) {
	c := setup(t, 3, 0)
	ctx := deadline(t)
	old := c.leader(-1)
	q := &pb.Request{ClientId: "session", SeqNum: 1, Key: "k", Value: "a"}
	if a, err := c.nodes[old].Append(ctx, q); err != nil || a.Error != "" {
		t.Fatal(a, err)
	}
	c.stop(old)
	s := c.nodes[c.leader(old)]
	if a, err := s.Append(ctx, q); err != nil || a.Error != "" {
		t.Fatal(a, err)
	}
	read := &pb.Request{ClientId: "session", SeqNum: 2, Key: "k"}
	for range 2 {
		if a, err := s.Get(ctx, read); err != nil || a.Error != "" || a.Value != "a" {
			t.Fatal(a, err)
		}
		if err := c.client().Append(ctx, "k", "b"); err != nil {
			t.Fatal(err)
		}
	}
	if value, err := c.client().Get(ctx, "k"); err != nil || value != "abb" {
		t.Fatal(value, err)
	}
}
