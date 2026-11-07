package raft

import (
	"context"
	"fmt"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	pb "raftkv/proto"
)

// All callbacks run under the Raft mutex, in committed order.
type Machine interface {
	Apply([]byte) []byte
	Snapshot() []byte
	Restore([]byte)
}

type Config struct {
	ID            int
	Peers         []string
	Dir           string
	SnapshotBytes int
	Network       *Network
}

type Raft struct {
	pb.UnimplementedRaftServer
	mu          sync.Mutex
	id          int
	dir         string
	limit       int
	machine     Machine
	s           *pb.State // log[0] is a sentinel carrying the term at Base
	commit      int64
	leader      int
	candidate   bool
	deadline    time.Time
	next, match []int64
	wake        []chan struct{}
	conns       []*grpc.ClientConn
	pending     map[int64]chan []byte
	ctx         context.Context
	cancel      context.CancelFunc
}

func New(c Config, m Machine) (*Raft, error) {
	n := len(c.Peers)
	if c.ID < 0 || c.ID >= n || c.Dir == "" {
		return nil, fmt.Errorf("invalid node ID or data directory")
	}
	s, err := load(c.Dir)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &Raft{id: c.ID, dir: c.Dir, limit: c.SnapshotBytes, machine: m, s: s, commit: s.Base, leader: -1,
		next: make([]int64, n), match: make([]int64, n), wake: make([]chan struct{}, n), conns: make([]*grpc.ClientConn, n),
		pending: make(map[int64]chan []byte), ctx: ctx, cancel: cancel}
	if s.Base > 0 {
		m.Restore(s.Snapshot)
	}
	for i, addr := range c.Peers {
		if i == c.ID {
			continue
		}
		r.conns[i], err = Dial(addr, c.Network.interceptor(c.ID, i))
		if err != nil {
			r.Kill()
			return nil, err
		}
		r.wake[i] = make(chan struct{}, 1)
	}
	r.reset()
	for i := range r.wake {
		if i != r.id {
			go r.replicate(i)
		}
	}
	go r.tick()
	return r, nil
}

func (r *Raft) last() int64        { return r.s.Base + int64(len(r.s.Log)) - 1 }
func (r *Raft) term(i int64) int64 { return r.s.Log[i-r.s.Base].Term }
func (r *Raft) Status() (term, commit, base int64, leader int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.s.Term, r.commit, r.s.Base, r.leader
}

func (r *Raft) Kill() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx.Err() != nil {
		return
	}
	r.cancel()
	r.follow(-1)
	for _, c := range r.conns {
		if c != nil {
			c.Close()
		}
	}
}

// Start returns a closed channel on loss of leadership. A nil channel
// redirects the caller immediately. The buffered result never blocks Raft.
func (r *Raft) Start(command []byte) (<-chan []byte, int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.leader != r.id || r.ctx.Err() != nil {
		return nil, r.leader
	}
	ch := make(chan []byte, 1)
	r.pending[r.last()+1] = ch
	r.appendLocal(append([]byte(nil), command...))
	return ch, r.id
}

func (r *Raft) appendLocal(data []byte) {
	r.s.Log = append(r.s.Log, &pb.Entry{Term: r.s.Term, Command: data})
	r.persist()
	r.match[r.id] = r.last()
	r.advance()
	r.signal()
}

func (r *Raft) signal() {
	for _, ch := range r.wake {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func (r *Raft) apply(to int64) {
	for r.commit < to {
		r.commit++
		e := r.s.Log[r.commit-r.s.Base]
		if len(e.Command) == 0 {
			continue
		}
		result := r.machine.Apply(e.Command)
		if ch := r.pending[r.commit]; ch != nil {
			ch <- result
			delete(r.pending, r.commit)
		}
	}
	if r.limit > 0 && r.commit > r.s.Base && proto.Size(r.s)-len(r.s.Snapshot) >= r.limit {
		r.compact(r.commit, r.term(r.commit), r.machine.Snapshot())
	}
}
