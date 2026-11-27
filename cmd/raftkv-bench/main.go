// Runs only against disposable children spawned by this process.
package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"raftkv/internal/history"
	"raftkv/pkg/kv"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func percentile(d []time.Duration, p int) float64 {
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	return float64(d[(len(d)*p+99)/100-1]) / float64(time.Millisecond)
}

type cluster struct {
	peers     []string
	children  []*exec.Cmd
	dir, node string
}

func (c *cluster) start(i int) {
	cmd := exec.Command(c.node, "-id", fmt.Sprint(i), "-peers", strings.Join(c.peers, ","), "-dir", filepath.Join(c.dir, fmt.Sprint(i)))
	cmd.Stderr = os.Stderr
	check(cmd.Start())
	c.children[i] = cmd
}

func (c *cluster) kill(i int) error {
	cmd := c.children[i]
	if cmd == nil {
		return nil
	}
	c.children[i] = nil
	err := cmd.Process.Kill()
	cmd.Wait()
	return err
}

func (c *cluster) close() {
	for i := range c.children {
		c.kill(i)
	}
	os.RemoveAll(c.dir)
}

func run(node string, n, count, trials int) int {
	dir, err := os.MkdirTemp(".", "raftkv-bench-")
	check(err)
	c := cluster{dir: dir, node: node, children: make([]*exec.Cmd, n)}
	defer c.close()
	var listeners []net.Listener
	for range n {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		check(err)
		listeners = append(listeners, l)
		c.peers = append(c.peers, l.Addr().String())
	}
	for i, l := range listeners {
		l.Close()
		c.start(i)
	}
	clients := make([]*kv.Client, 4)
	for i := range clients {
		clients[i], err = kv.Dial(c.peers)
		check(err)
		defer clients[i].Close()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	for _, cl := range clients {
		_, err := cl.Get(ctx, "warm")
		check(err)
	}
	probe := clients[3]
	for _, method := range []string{"Put", "Get"} {
		samples := make([]time.Duration, count)
		start := time.Now()
		for i := range samples {
			value := ""
			if method == "Put" {
				value = fmt.Sprintf("%064d", i)
			}
			t := time.Now()
			a, err := probe.Do(ctx, method, "bench", value)
			check(err)
			samples[i] = time.Since(t)
			if method == "Get" && a.Value != fmt.Sprintf("%064d", count-1) {
				panic("incorrect benchmark read")
			}
		}
		rate := float64(count) / time.Since(start).Seconds()
		fmt.Printf("| %d | %s | %d | %.1f | %.3f | %.3f | %.3f | — |\n", n, method, count, rate, percentile(samples, 50), percentile(samples, 95), percentile(samples, 99))
	}
	failures, total := 0, 0
	times := make([]time.Duration, trials)
	for i := range trials {
		a, err := probe.Do(ctx, "Get", "leader", "")
		check(err)
		id := int(a.LeaderHint)
		trial, stop := context.WithTimeout(ctx, 12*time.Second)
		ops, err := history.Round(trial, clients, fmt.Sprintf("fault-%d", i), func() {
			time.Sleep(250 * time.Microsecond)
			start := time.Now()
			check(c.kill(id))
			next, err := probe.Do(trial, "Get", "leader", "")
			check(err)
			times[i] = time.Since(start)
			if next.LeaderHint == a.LeaderHint {
				panic("leader unchanged")
			}
			c.start(id)
		})
		stop()
		check(err)
		total += len(ops)
		if !history.Check(ops) {
			failures++
			fmt.Fprintln(os.Stderr, "invalid history", ops)
		}
		// Let gRPC reconnect the restarted voter before killing another.
		time.Sleep(1300 * time.Millisecond)
	}
	fmt.Printf("| %d | SIGKILL | %d | — | %.3f | %.3f | — | — |\n", n, trials, percentile(times, 50), percentile(times, 95))
	fmt.Printf("| %d | Chaos | %d | — | — | — | — | %d |\n", n, total, failures)
	return failures
}

func main() {
	exe, err := os.Executable()
	check(err)
	node := flag.String("node", filepath.Join(filepath.Dir(exe), "raftkv-node"), "path to node binary")
	count := flag.Int("ops", 1000, "operations per read or write phase")
	trials := flag.Int("trials", 10, "leader kills per size")
	flag.Parse()
	if *count < 1 || *trials < 1 {
		flag.Usage()
		os.Exit(2)
	}
	fmt.Println("| Nodes | Phase | Count | ops/s | p50 ms | p95 ms | p99 ms | Invalid histories |")
	fmt.Println("|---:|:---|---:|---:|---:|---:|---:|---:|")
	if run(*node, 3, *count, *trials)+run(*node, 5, *count, *trials) > 0 {
		os.Exit(1)
	}
}
