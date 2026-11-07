package raft

import (
	"context"

	pb "raftkv/proto"
)

func (r *Raft) compact(index, term int64, data []byte) {
	log := []*pb.Entry{{Term: term}}
	if index <= r.last() && r.term(index) == term {
		log = append(log, r.s.Log[index-r.s.Base+1:]...)
	}
	r.s.Log = log
	r.s.Base = index
	r.s.Snapshot = data
	r.persist()
}

func (r *Raft) Snapshot() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx.Err() == nil && r.commit > r.s.Base {
		r.compact(r.commit, r.term(r.commit), r.machine.Snapshot())
	}
}

func (r *Raft) InstallSnapshot(_ context.Context, q *pb.SnapshotRequest) (*pb.Reply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	if !r.accept(q.Term, q.Leader) {
		return &pb.Reply{Term: r.s.Term}, nil
	}
	if q.Index > r.commit {
		r.compact(q.Index, q.LastTerm, q.Data)
		r.machine.Restore(q.Data)
		r.commit = q.Index
	}
	return &pb.Reply{Term: r.s.Term, Success: true}, nil
}
