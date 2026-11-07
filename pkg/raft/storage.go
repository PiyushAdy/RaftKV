package raft

import (
	"os"
	"path/filepath"

	"google.golang.org/protobuf/proto"

	pb "raftkv/proto"
)

func load(dir string) (*pb.State, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	b, err := os.ReadFile(filepath.Join(dir, "raft.wal"))
	if os.IsNotExist(err) {
		return &pb.State{VotedFor: -1, Log: []*pb.Entry{{}}}, nil
	}
	if err != nil {
		return nil, err
	}
	s := new(pb.State)
	if err = proto.Unmarshal(b, s); err != nil {
		return nil, err
	}
	if len(s.Log) == 0 {
		return nil, os.ErrInvalid
	}
	return s, nil
}

// One atomic image keeps the snapshot and its log boundary inseparable.
// Fail closed on I/O failure. Continuing could acknowledge a lost vote.
func (r *Raft) persist() {
	b, err := proto.Marshal(r.s)
	must(err)
	path := filepath.Join(r.dir, "raft.wal")
	f, err := os.OpenFile(path+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	must(err)
	_, err = f.Write(b)
	must(err)
	must(f.Sync())
	must(f.Close())
	must(os.Rename(path+".tmp", path))
	d, err := os.Open(r.dir)
	must(err)
	must(d.Sync())
	must(d.Close())
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
