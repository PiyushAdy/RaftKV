package kv

import (
	"bytes"
	"context"
	"encoding/gob"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"raftkv/pkg/raft"
	pb "raftkv/proto"
)

const ErrWrongLeader = "ErrWrongLeader"

type record struct {
	Seq   uint64
	Value string
}

type machine struct {
	Data map[string]string
	Last map[string]record
}

func (m *machine) Apply(data []byte) []byte {
	c := new(pb.Command)
	if err := proto.Unmarshal(data, c); err != nil {
		panic(err)
	}
	q := c.Request
	prev := m.Last[q.ClientId]
	if q.SeqNum < prev.Seq {
		return nil
	}
	if q.SeqNum == prev.Seq {
		return append([]byte{0}, prev.Value...)
	}
	var value string
	switch c.Method {
	case "Put":
		m.Data[q.Key] = q.Value
	case "Append":
		m.Data[q.Key] += q.Value
	case "Get":
		value = m.Data[q.Key]
	}
	m.Last[q.ClientId] = record{q.SeqNum, value}
	return append([]byte{0}, value...)
}

func (m *machine) Snapshot() []byte {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(m); err != nil {
		panic(err)
	}
	return b.Bytes()
}

func (m *machine) Restore(data []byte) {
	var restored machine
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&restored); err != nil {
		panic(err)
	}
	*m = restored
}

type Server struct {
	pb.UnimplementedKVServer
	Raft *raft.Raft
}

func New(c raft.Config) (*Server, *grpc.Server, error) {
	r, err := raft.New(c, &machine{map[string]string{}, map[string]record{}})
	if err != nil {
		return nil, nil, err
	}
	s := &Server{Raft: r}
	g := grpc.NewServer(grpc.MaxRecvMsgSize(raft.MaxMessage))
	pb.RegisterRaftServer(g, r)
	pb.RegisterKVServer(g, s)
	return s, g, nil
}

func (s *Server) Put(ctx context.Context, q *pb.Request) (*pb.Result, error) {
	return s.do(ctx, "Put", q)
}

func (s *Server) Append(ctx context.Context, q *pb.Request) (*pb.Result, error) {
	return s.do(ctx, "Append", q)
}

func (s *Server) Get(ctx context.Context, q *pb.Request) (*pb.Result, error) {
	return s.do(ctx, "Get", q)
}

func (s *Server) do(ctx context.Context, method string, q *pb.Request) (*pb.Result, error) {
	if q.ClientId == "" || q.SeqNum == 0 || proto.Size(q) > 512<<10 {
		return nil, status.Error(codes.InvalidArgument, "require client ID, positive sequence and request <=512 KiB")
	}
	data, err := proto.Marshal(&pb.Command{Method: method, Request: q})
	if err != nil {
		return nil, err
	}
	ch, hint := s.Raft.Start(data)
	if ch != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case b, ok := <-ch:
			if ok && b == nil {
				return nil, status.Error(codes.InvalidArgument, "stale sequence")
			}
			if ok {
				return &pb.Result{Value: string(b[1:]), LeaderHint: int32(hint)}, nil
			}
			_, _, _, hint = s.Raft.Status()
		}
	}
	return &pb.Result{Error: ErrWrongLeader, LeaderHint: int32(hint)}, nil
}
