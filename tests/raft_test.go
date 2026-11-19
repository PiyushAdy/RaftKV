package tests

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"raftkv/pkg/kv"
	"raftkv/pkg/raft"
	pb "raftkv/proto"
)

type cluster struct {
	t           *testing.T
	peers, dirs []string
	nodes       []*kv.Server
	servers     []*grpc.Server
	net         raft.Network
	limit       int
}

func listener(t *testing.T, addr string) net.Listener {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func setup(t *testing.T, n, limit int) *cluster {
	c := &cluster{t: t, nodes: make([]*kv.Server, n), servers: make([]*grpc.Server, n), limit: limit}
	ls := make([]net.Listener, n)
	for i := range ls {
		ls[i] = listener(t, "127.0.0.1:0")
		c.peers = append(c.peers, ls[i].Addr().String())
		c.dirs = append(c.dirs, t.TempDir())
	}
	t.Cleanup(func() {
		for i := range c.nodes {
			c.stop(i)
		}
	})
	for i, l := range ls {
		c.start(i, l)
	}
	return c
}

func (c *cluster) start(i int, l net.Listener) {
	if l == nil {
		l = listener(c.t, c.peers[i])
	}
	s, g, err := kv.New(raft.Config{ID: i, Peers: c.peers, Dir: c.dirs[i], SnapshotBytes: c.limit, Network: &c.net})
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[i] = s
	c.servers[i] = g
	go g.Serve(l)
}

func (c *cluster) stop(i int) {
	if c.nodes[i] != nil {
		c.nodes[i].Raft.Kill()
		c.servers[i].Stop()
		c.nodes[i] = nil
	}
}

func eventually(t *testing.T, f func() bool) {
	t.Helper()
	for until := time.Now().Add(6 * time.Second); time.Now().Before(until); {
		if f() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("condition timed out")
}

func (c *cluster) leader(exclude int) int {
	id := -1
	eventually(c.t, func() bool {
		for i, s := range c.nodes {
			if s != nil && i != exclude {
				if _, _, _, l := s.Raft.Status(); l == i {
					id = i
					return true
				}
			}
		}
		return false
	})
	return id
}

func (c *cluster) client() *kv.Client {
	cl, err := kv.Dial(c.peers)
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(cl.Close)
	return cl
}

func deadline(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestElectionSplitAndRestart(t *testing.T) {
	c := setup(t, 3, 0)
	c.net.Partition([]int{0}, []int{1}, []int{2})
	time.Sleep(550 * time.Millisecond)
	for _, s := range c.nodes {
		if term, _, _, l := s.Raft.Status(); term == 0 || l != -1 {
			t.Fatal("expected divided vote")
		}
	}
	c.net.Partition()
	ctx := deadline(t)
	cl := c.client()
	for i := 0; i < 3; i++ {
		id := c.leader(-1)
		if err := cl.Append(ctx, "k", fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
		c.stop(id)
		c.leader(id)
		c.start(id, nil)
	}
	for i := range c.nodes {
		c.stop(i)
	}
	for i := range c.nodes {
		c.start(i, nil)
	}
	if v, err := cl.Get(ctx, "k"); v != "012" || err != nil {
		t.Fatal(v, err)
	}
}

func TestVoteAndConflict(t *testing.T) {
	c := setup(t, 3, 0)
	c.net.Partition([]int{0})
	r := c.nodes[0].Raft
	ctx := deadline(t)
	a, err := r.AppendEntries(ctx, &pb.AppendRequest{Term: 10, Leader: 1, Entries: []*pb.Entry{{Term: 1}, {Term: 2}, {Term: 2}}})
	if err != nil || !a.Success {
		t.Fatal(a, err)
	}
	a, _ = r.AppendEntries(ctx, &pb.AppendRequest{Term: 10, Leader: 1, PrevIndex: 3, PrevTerm: 1})
	if a.Success || a.ConflictIndex != 2 || a.ConflictTerm != 2 || a.LogLength != 4 {
		t.Fatal(a)
	}
	vote := func(id int32, term, index int64) bool {
		a, err := c.nodes[0].Raft.RequestVote(ctx, &pb.Vote{Term: 11, Candidate: id, LastTerm: term, LastIndex: index})
		if err != nil {
			t.Fatal(err)
		}
		return a.Success
	}
	if vote(1, 1, 100) || vote(1, 2, 2) || !vote(2, 2, 3) {
		t.Fatal("log restriction")
	}
	c.stop(0)
	c.start(0, nil)
	if vote(1, 3, 4) {
		t.Fatal("double vote after restart")
	}
}

// The peer has an empty log and acknowledges only the prior-term prefix.
// It must never cause that prefix to commit until the barrier replicates.
type peer struct {
	pb.UnimplementedRaftServer
	prefix, allow atomic.Bool
}

func (p *peer) RequestVote(_ context.Context, q *pb.Vote) (*pb.Reply, error) {
	return &pb.Reply{Term: q.Term, Success: true}, nil
}

func (p *peer) AppendEntries(_ context.Context, q *pb.AppendRequest) (*pb.Reply, error) {
	a := &pb.Reply{Term: q.Term}
	if !p.prefix.Load() && q.PrevIndex > 0 {
		a.ConflictIndex = 1
		return a, nil
	}
	if q.PrevIndex+int64(len(q.Entries)) > 64 && !p.allow.Load() {
		return nil, context.DeadlineExceeded
	}
	p.prefix.Store(true)
	a.Success = true
	return a, nil
}

func TestFigure8(t *testing.T) {
	l := listener(t, "127.0.0.1:0")
	p := new(peer)
	g := grpc.NewServer()
	pb.RegisterRaftServer(g, p)
	go g.Serve(l)
	defer g.Stop()
	s, _, err := kv.New(raft.Config{ID: 0, Peers: []string{"unused", l.Addr().String()}, Dir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	r := s.Raft
	defer r.Kill()
	q := &pb.AppendRequest{Term: 3, Leader: 1}
	for range 64 {
		q.Entries = append(q.Entries, &pb.Entry{Term: 2})
	}
	if a, err := r.AppendEntries(t.Context(), q); err != nil || !a.Success {
		t.Fatal(a, err)
	}
	eventually(t, p.prefix.Load)
	time.Sleep(100 * time.Millisecond)
	if _, i, _, _ := r.Status(); i != 0 {
		t.Fatal("old term committed", i)
	}
	p.allow.Store(true)
	eventually(t, func() bool { _, i, _, _ := r.Status(); return i == 65 })
}

func TestSnapshotCatchupAndRetry(t *testing.T) {
	c := setup(t, 3, 180)
	leader := c.leader(-1)
	lag := (leader + 1) % 3
	c.net.Partition([]int{lag})
	ctx := deadline(t)
	q := &pb.Request{ClientId: "retry", SeqNum: 1, Key: "k", Value: "x"}
	a, err := c.nodes[leader].Append(ctx, q)
	if err != nil || a.Error != "" {
		t.Fatal(a, err)
	}
	cl := c.client()
	for range 16 {
		if err := cl.Put(ctx, "other", "abcdef"); err != nil {
			t.Fatal(err)
		}
	}
	_, _, base, _ := c.nodes[leader].Raft.Status()
	if base < 2 {
		t.Fatal("no compaction")
	}
	c.net.Partition()
	eventually(t, func() bool { _, _, b, _ := c.nodes[lag].Raft.Status(); return b >= base })
	for i := range c.nodes {
		c.stop(i)
	}
	for i := range c.nodes {
		c.start(i, nil)
	}
	a, err = c.nodes[c.leader(-1)].Append(ctx, q)
	if err != nil || a.Error != "" {
		t.Fatal(a, err)
	}
	if v, err := cl.Get(ctx, "k"); v != "x" || err != nil {
		t.Fatal(v, err)
	}
}
