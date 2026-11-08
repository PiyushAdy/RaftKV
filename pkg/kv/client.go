package kv

import (
	"context"
	"crypto/rand"
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"raftkv/pkg/raft"
	pb "raftkv/proto"
)

// A session permits one outstanding operation. Use distinct sessions for parallelism.
type Client struct {
	id     string
	seq    uint64
	peers  []*grpc.ClientConn
	leader int
	gate   chan struct{}
}

func Dial(peers []string) (*Client, error) {
	if len(peers) == 0 {
		return nil, errors.New("empty peer list")
	}
	c := &Client{id: rand.Text(), gate: make(chan struct{}, 1)}
	for _, p := range peers {
		conn, err := raft.Dial(p)
		if err != nil {
			c.Close()
			return nil, err
		}
		c.peers = append(c.peers, conn)
	}
	return c, nil
}

func (c *Client) Close() {
	for _, p := range c.peers {
		p.Close()
	}
}

func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.Do(ctx, "Put", key, value)
	return err
}

func (c *Client) Append(ctx context.Context, key, value string) error {
	_, err := c.Do(ctx, "Append", key, value)
	return err
}

func (c *Client) Get(ctx context.Context, key string) (string, error) {
	a, err := c.Do(ctx, "Get", key, "")
	return a.GetValue(), err
}

func (c *Client) Do(ctx context.Context, method, key, value string) (*pb.Result, error) {
	select {
	case c.gate <- struct{}{}:
		defer func() { <-c.gate }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	c.seq++
	q := &pb.Request{ClientId: c.id, SeqNum: c.seq, Key: key, Value: value}
	for attempt := 0; ; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rpc, cancel := context.WithTimeout(ctx, 600*time.Millisecond)
		client := pb.NewKVClient(c.peers[c.leader])
		var a *pb.Result
		var err error
		switch method {
		case "Get":
			a, err = client.Get(rpc, q)
		case "Put":
			a, err = client.Put(rpc, q)
		case "Append":
			a, err = client.Append(rpc, q)
		default:
			cancel()
			return nil, errors.New("unknown method")
		}
		cancel()
		if err == nil && a.Error == "" {
			return a, nil
		}
		if status.Code(err) == codes.InvalidArgument || status.Code(err) == codes.ResourceExhausted {
			return nil, err
		}
		next := (c.leader + 1) % len(c.peers)
		if err == nil && attempt == 0 {
			if hint := int(a.LeaderHint); hint >= 0 && hint < len(c.peers) && hint != c.leader {
				next = hint
			}
		}
		c.leader = next
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Duration(min(5+attempt*3, 35)) * time.Millisecond):
		}
	}
}
