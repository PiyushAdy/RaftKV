package raft

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const MaxMessage = 64 << 20

func Dial(addr string, extra ...grpc.DialOption) (*grpc.ClientConn, error) {
	return grpc.NewClient("passthrough:///"+addr, append(extra, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxMessage)))...)
}

type Network struct {
	mu     sync.Mutex
	groups map[int]int
	loss   float64
	delay  time.Duration
}

func (n *Network) Partition(groups ...[]int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.groups = map[int]int{}
	for g, ids := range groups {
		for _, id := range ids {
			n.groups[id] = g + 1
		}
	}
}

func (n *Network) Faults(loss float64, delay time.Duration) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.loss = loss
	n.delay = delay
}

func (n *Network) interceptor(from, to int) grpc.DialOption {
	return grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, res any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if n != nil {
			n.mu.Lock()
			blocked := n.groups[from] != n.groups[to] || rand.Float64() < n.loss
			delay := n.delay
			n.mu.Unlock()
			if blocked {
				return status.Error(codes.Unavailable, "dropped")
			}
			if delay > 0 {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(rand.N(delay)):
				}
			}
		}
		return invoke(ctx, method, req, res, cc, opts...)
	})
}
