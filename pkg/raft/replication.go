package raft

import (
	"context"
	"sort"
	"time"

	pb "raftkv/proto"
)

func (r *Raft) accept(term int64, leader int32) bool {
	if term < r.s.Term {
		return false
	}
	r.observe(term)
	r.follow(int(leader))
	r.reset()
	return true
}

func (r *Raft) AppendEntries(_ context.Context, q *pb.AppendRequest) (*pb.Reply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	if !r.accept(q.Term, q.Leader) {
		return &pb.Reply{Term: r.s.Term}, nil
	}
	a := &pb.Reply{Term: r.s.Term, LogLength: r.last() + 1}
	p := q.PrevIndex
	switch {
	case p < r.s.Base:
		a.ConflictIndex = r.s.Base + 1
	case p > r.last():
		a.ConflictIndex = a.LogLength
	case r.term(p) != q.PrevTerm:
		a.ConflictTerm = r.term(p)
		for p > r.s.Base && r.term(p-1) == a.ConflictTerm {
			p--
		}
		a.ConflictIndex = p
	default:
		for j, e := range q.Entries {
			i := p + 1 + int64(j)
			if i > r.last() || r.term(i) != e.Term {
				r.s.Log = append(r.s.Log[:i-r.s.Base], q.Entries[j:]...)
				r.persist()
				break
			}
		}
		// A short batch proves nothing about an existing longer suffix.
		r.apply(min(q.Commit, p+int64(len(q.Entries))))
		a.Success = true
	}
	return a, nil
}

// A single worker per follower serializes replies. RPCs hold no Raft lock.
func (r *Raft) replicate(i int) {
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-r.wake[i]:
			for r.send(i) {
			}
		}
	}
}

func (r *Raft) send(i int) bool {
	r.mu.Lock()
	if r.leader != r.id || r.ctx.Err() != nil {
		r.mu.Unlock()
		return false
	}
	term, n := r.s.Term, r.next[i]
	client := pb.NewRaftClient(r.conns[i])
	ctx, cancel := context.WithTimeout(r.ctx, 240*time.Millisecond)
	defer cancel()
	var a *pb.Reply
	var err error
	var end int64
	if n <= r.s.Base {
		end = r.s.Base
		q := &pb.SnapshotRequest{Term: term, Leader: int32(r.id), Index: end, LastTerm: r.term(end), Data: r.s.Snapshot}
		r.mu.Unlock()
		a, err = client.InstallSnapshot(ctx, q)
	} else {
		end = min(r.last(), n+63)
		// Entries are immutable, but the backing array can be truncated.
		entries := append([]*pb.Entry(nil), r.s.Log[n-r.s.Base:end-r.s.Base+1]...)
		q := &pb.AppendRequest{Term: term, Leader: int32(r.id), PrevIndex: n - 1, PrevTerm: r.term(n - 1), Entries: entries, Commit: r.commit}
		r.mu.Unlock()
		a, err = client.AppendEntries(ctx, q)
	}
	if err != nil {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx.Err() != nil {
		return false
	}
	r.observe(a.Term)
	if r.leader != r.id || term != r.s.Term {
		return false
	}
	if a.Success {
		r.match[i] = end
		r.next[i] = end + 1
		r.advance()
		return end < r.last()
	}
	next := a.ConflictIndex
	if a.ConflictTerm != 0 {
		for j := r.last(); j >= r.s.Base; j-- {
			if r.term(j) == a.ConflictTerm {
				next = j + 1
				break
			}
			if r.term(j) < a.ConflictTerm {
				break
			}
		}
	}
	r.next[i] = max(1, min(next, r.last()+1))
	return r.next[i] != n
}

func (r *Raft) advance() {
	indexes := append([]int64(nil), r.match...)
	sort.Slice(indexes, func(i, j int) bool { return indexes[i] > indexes[j] })
	quorum := indexes[len(indexes)/2]
	if quorum > r.commit && r.term(quorum) == r.s.Term {
		r.apply(quorum)
		r.signal()
	}
}
