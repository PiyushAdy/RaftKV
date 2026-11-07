package raft

import (
	"context"
	"math/rand/v2"
	"time"

	pb "raftkv/proto"
)

func (r *Raft) reset() {
	r.deadline = time.Now().Add(time.Duration(280+rand.IntN(200)) * time.Millisecond)
}

func (r *Raft) follow(id int) {
	r.candidate = false
	r.leader = id
	for i, ch := range r.pending {
		close(ch)
		delete(r.pending, i)
	}
}

func (r *Raft) observe(term int64) {
	if term > r.s.Term {
		if r.leader == r.id {
			r.reset()
		}
		r.follow(-1)
		r.s.Term = term
		r.s.VotedFor = -1
		r.persist()
	}
}

func (r *Raft) tick() {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case now := <-t.C:
			r.mu.Lock()
			if r.ctx.Err() == nil && now.After(r.deadline) {
				if r.leader == r.id {
					r.signal()
					r.deadline = now.Add(75 * time.Millisecond)
				} else {
					r.elect()
				}
			}
			r.mu.Unlock()
		}
	}
}

func (r *Raft) RequestVote(_ context.Context, q *pb.Vote) (*pb.Reply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	r.observe(q.Term)
	a := &pb.Reply{Term: r.s.Term}
	lastTerm := r.term(r.last())
	fresh := q.LastTerm > lastTerm || q.LastTerm == lastTerm && q.LastIndex >= r.last()
	if fresh && q.Term == r.s.Term && (r.s.VotedFor == -1 || r.s.VotedFor == q.Candidate) {
		r.s.VotedFor = q.Candidate
		r.persist()
		r.reset()
		a.Success = true
	}
	return a, nil
}

func (r *Raft) elect() {
	r.reset()
	r.candidate = true
	r.leader = -1
	r.s.Term++
	r.s.VotedFor = int32(r.id)
	r.persist()
	q := &pb.Vote{Term: r.s.Term, Candidate: int32(r.id), LastIndex: r.last(), LastTerm: r.term(r.last())}
	votes := 1
	if len(r.conns) == 1 {
		r.win()
		return
	}
	for _, conn := range r.conns {
		if conn == nil {
			continue
		}
		go func() {
			ctx, cancel := context.WithTimeout(r.ctx, 220*time.Millisecond)
			defer cancel()
			a, err := pb.NewRaftClient(conn).RequestVote(ctx, q)
			if err != nil {
				return
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			if r.ctx.Err() != nil {
				return
			}
			r.observe(a.Term)
			if r.candidate && r.s.Term == q.Term && a.Success {
				votes++
				if votes > len(r.conns)/2 {
					r.win()
				}
			}
		}()
	}
}

func (r *Raft) win() {
	r.candidate = false
	r.leader = r.id
	r.deadline = time.Now().Add(75 * time.Millisecond)
	for i := range r.next {
		r.next[i] = r.last() + 1
		r.match[i] = 0
	}
	r.appendLocal(nil) // current-term barrier also recovers committed suffixes
}
