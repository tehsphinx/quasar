// Copyright (c) RealTyme SA. All rights reserved.

package transports

import (
	"bytes"
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/nats-io/nats.go"
	"github.com/tehsphinx/quasar/internal/frozennats"
)

// TestNATSTransport_RaftConnsSplitBySubject pins the RT-13733 connection
// assignment. nats.Conn.publish holds the connection mutex across a socket
// flush once its 32 KB write buffer fills, so heartbeats must not share a
// connection with anything that keeps crossing that threshold — nor with the
// application connection the caller passed in.
func TestNATSTransport_RaftConnsSplitBySubject(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	trans, err := makeNATSTransport(ctx, t, "test-cache", "split-server1")
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	defer trans.conn.Close()

	for _, c := range []struct {
		name string
		conn *nats.Conn
	}{{"live", trans.connLive}, {"repl", trans.connRepl}, {"bulk", trans.connBulk}} {
		if c.conn == trans.conn {
			t.Fatalf("%s connection is the caller's connection; raft must not publish on it", c.name)
		}
		if want := "quasar-test-cache-split-server1-" + c.name; c.conn.Opts.Name != want {
			t.Errorf("%s connection name = %q, want %q", c.name, c.conn.Opts.Name, want)
		}
	}
	if trans.connLive == trans.connRepl || trans.connLive == trans.connBulk || trans.connRepl == trans.connBulk {
		t.Fatal("the three raft connections must be distinct sockets")
	}

	// The receive side is where the isolation is bought: an inbound heartbeat
	// must not queue behind snapshot chunks in one TCP stream. 4 liveness
	// subjects (heartbeat, vote, prevote, timeout-now), 5 replication subjects
	// (entries.append plus the four cache RPCs), 1 bulk subject
	// (install.snapshot).
	for _, c := range []struct {
		name string
		conn *nats.Conn
		want int
	}{{"live", trans.connLive, 4}, {"repl", trans.connRepl, 5}, {"bulk", trans.connBulk, 1}} {
		if got := c.conn.NumSubscriptions(); got != c.want {
			t.Errorf("%s connection has %d subscriptions, want %d", c.name, got, c.want)
		}
	}
}

// TestNATSTransport_HeartbeatSurvivesBulkTraffic streams a snapshot and
// full-batch AppendEntries from one transport while heartbeating on it, the
// situation that cost the rt-uat cluster its leader every couple of minutes
// (RT-13733). Absolute round-trip numbers on a loopback server are far below
// any lease timeout either way, so the assertion is comparative: the same load
// is driven twice, once from a split sender and once from a sender whose three
// connections are collapsed back onto one, and the split must be materially
// faster. Collapse the assignment and this fails.
//
// Medians, not worst round trips: the worst beat of a run is one scheduler
// hiccup, which on a loaded machine lands on the split run as easily as on the
// shared one and inverts the comparison (RT-13901).
func TestNATSTransport_HeartbeatSurvivesBulkTraffic(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	receiver, err := makeNATSTransport(ctx, t, "test-cache", "bulkload-server1")
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	defer receiver.conn.Close()

	hbResp := raft.AppendEntriesResponse{Term: 10, Success: true}
	receiver.SetHeartbeatHandler(func(rpc raft.RPC) { rpc.Respond(&hbResp, nil) })

	appendResp := makeAppendRPCResponse()
	go func() {
		for {
			select {
			case rpc := <-receiver.Consumer():
				rpc.Respond(&appendResp, nil)
			case <-ctx.Done():
				return
			}
		}
	}()

	split := medianBeatUnderBulkLoad(ctx, t, receiver, "bulkload-split", false)
	shared := medianBeatUnderBulkLoad(ctx, t, receiver, "bulkload-shared", true)
	t.Logf("median heartbeat round trip under bulk load: split=%s shared=%s", split, shared)

	// A factor, not a wall-clock bound: the blocking is structural (one
	// connection mutex held across socket flushes), so the gap is large — 15 ms
	// vs 100 ms when this was written — and 2× leaves room for a noisy machine.
	const minGain = 2
	if split*minGain > shared {
		t.Fatalf("median heartbeat round trip %s is not %dx better than sharing one connection (%s) — the connection assignment is no longer isolating the beat",
			split, minGain, shared)
	}
}

// medianBeatUnderBulkLoad drives a snapshot stream and full replication batches
// at receiver from a fresh sender, and returns the median heartbeat round trip
// measured while that load runs. With collapse set, the sender publishes
// everything on one connection — the pre-RT-13733 behaviour.
func medianBeatUnderBulkLoad(ctx context.Context, t *testing.T, receiver *NATSTransport, name string, collapse bool) time.Duration {
	t.Helper()

	sender, err := makeNATSTransport(ctx, t, "test-cache", name)
	if err != nil {
		t.Fatalf("err: %v", err)
	}
	defer sender.conn.Close()
	if collapse {
		sender.connLive, sender.connRepl, sender.connBulk = sender.conn, sender.conn, sender.conn
	}

	loadCtx, stopLoad := context.WithCancel(ctx)
	defer stopLoad()

	var load sync.WaitGroup
	load.Add(2)
	// Snapshot chunks, published exactly as InstallSnapshot publishes them.
	// Nothing subscribes to the sink subject: what is under test is the
	// sender's write path, not the receiver's reassembly.
	go func() {
		defer load.Done()
		const snapshotSize = 16 * 1024 * 1024 // the 16.6 MB rt-uat snapshot
		snapshot := bytes.Repeat([]byte("s"), snapshotSize)
		for loadCtx.Err() == nil {
			if err := sender.sendSnapshot("quasar.test-cache."+name+"-sink", bytes.NewReader(snapshot)); err != nil {
				return
			}
		}
	}()
	// Replication: a full single-part batch and a multi-part one.
	go func() {
		defer load.Done()
		batch, large := makeAppendRPCFullBatch(), makeAppendRPCLarge()
		for loadCtx.Err() == nil {
			var out raft.AppendEntriesResponse
			_ = sender.AppendEntries("id1", receiver.LocalAddr(), &batch, &out)
			_ = sender.AppendEntries("id1", receiver.LocalAddr(), &large, &out)
		}
	}()

	// Beat at raft's cadence (HeartbeatTimeout/10) for long enough to overlap
	// several chunk streams.
	hbArgs := raft.AppendEntriesRequest{Term: 10, RPCHeader: raft.RPCHeader{Addr: []byte("kenny")}}
	const (
		beats   = 50
		beatGap = 10 * time.Millisecond
	)
	rtts := make([]time.Duration, 0, beats)
	for i := 0; i < beats; i++ {
		var out raft.AppendEntriesResponse
		start := time.Now()
		if err := sender.AppendEntries("id1", receiver.LocalAddr(), &hbArgs, &out); err != nil {
			t.Fatalf("heartbeat %d failed while bulk traffic was streaming: %v", i, err)
		}
		rtts = append(rtts, time.Since(start))
		time.Sleep(beatGap)
	}
	stopLoad()
	load.Wait()

	slices.Sort(rtts)
	return rtts[len(rtts)/2]
}

// makeAppendRPCFullBatch is a MaxAppendEntries=512 batch of contact-version
// sized entries: ~61 KB, the single-part replication payload the production
// config produces.
func makeAppendRPCFullBatch() raft.AppendEntriesRequest {
	const (
		entries   = 512
		entrySize = 24
	)
	logs := make([]*raft.Log, 0, entries)
	for i := 0; i < entries; i++ {
		logs = append(logs, &raft.Log{
			Index: uint64(101 + i),
			Term:  4,
			Type:  raft.LogCommand,
			Data:  []byte(strings.Repeat("c", entrySize)),
		})
	}
	return raft.AppendEntriesRequest{
		Term:              10,
		PrevLogEntry:      100,
		PrevLogTerm:       4,
		Entries:           logs,
		LeaderCommitIndex: 90,
		RPCHeader:         raft.RPCHeader{Addr: []byte("cartman")},
	}
}

// TestNATSTransport_PipelineStaysOffTheLiveConn holds RT-13772 to the RT-13733
// rule. Pipelining publishes a whole window of AppendEntries without waiting
// for a reply, so it is the loudest publisher the transport has; those bytes,
// and the subscription their replies land on, must stay on the replication
// connection. On the live connection they would sit in front of a heartbeat
// the moment the 32 KB write buffer flushes.
func TestNATSTransport_PipelineStaysOffTheLiveConn(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	stub := newStubFollower(t, "pipeline-split-follower")
	trans, err := makeNATSTransport(ctx, t, "test-cache", "pipeline-split-leader")
	if err != nil {
		t.Skipf("NATS not available: %v", err)
	}
	defer trans.conn.Close()

	liveSubs, replSubs := trans.connLive.NumSubscriptions(), trans.connRepl.NumSubscriptions()

	pipe, err := trans.AppendEntriesPipeline("id1", raft.ServerAddress(stub.address))
	if err != nil {
		t.Fatalf("AppendEntriesPipeline: %v", err)
	}
	defer func() { _ = pipe.Close() }()

	if got := trans.connLive.NumSubscriptions(); got != liveSubs {
		t.Errorf("the pipeline put %d subscriptions on the live connection", got-liveSubs)
	}
	if got := trans.connRepl.NumSubscriptions(); got != replSubs+1 {
		t.Errorf("replication connection has %d subscriptions, want %d: the pipeline's replies are elsewhere",
			got, replSubs+1)
	}

	live, repl, bulk := trans.connLive.Stats(), trans.connRepl.Stats(), trans.connBulk.Stats()

	// A full window of production-sized batches, with nobody answering.
	for i := 0; i < maxPipelineInflight; i++ {
		args := makeAppendRPCFullBatch()
		if _, err := pipe.AppendEntries(&args, new(raft.AppendEntriesResponse)); err != nil {
			t.Fatalf("AppendEntries %d: %v", i, err)
		}
	}
	if err := trans.connRepl.FlushTimeout(5 * time.Second); err != nil {
		t.Fatalf("flush: %v", err)
	}

	if got := trans.connLive.Stats().OutMsgs - live.OutMsgs; got != 0 {
		t.Errorf("the pipeline published %d messages on the live connection", got)
	}
	if got := trans.connBulk.Stats().OutMsgs - bulk.OutMsgs; got != 0 {
		t.Errorf("the pipeline published %d messages on the bulk connection", got)
	}
	if got := trans.connRepl.Stats().OutMsgs - repl.OutMsgs; got < maxPipelineInflight {
		t.Errorf("the replication connection carried %d of %d pipelined requests", got, maxPipelineInflight)
	}
}

// TestNATSTransport_RaftConnsLeaveAFrozenServer freezes the NATS server under a
// transport. Every raft connection has to notice in bounded time: the quiet
// ones by their pings, live within seconds and repl on its larger budget
// (RT-16540), and the bulk connection, which carries the cache writes and is
// kept publishing here, within seconds by the write that no longer goes
// through. The caller's connection, on the client defaults, is the control: it
// is still attached, which is what the raft connections used to be too
// (RT-15911).
func TestNATSTransport_RaftConnsLeaveAFrozenServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	srv := frozennats.Run(t)
	conn, err := nats.Connect(srv.URL())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	trans, err := NewNATSTransport(ctx, conn, "test-cache", "frozen-server1")
	if err != nil {
		t.Fatalf("NewNATSTransport: %v", err)
	}
	// The quiet repl connection leaves after (replMaxPingsOut+1) ping
	// intervals at most; the rest is scheduling slack. Checked one after the
	// other, so in the order of their bounds.
	raftConns := []struct {
		name   string
		conn   *nats.Conn
		within time.Duration
	}{
		{"live", trans.connLive, 12 * time.Second},
		{"bulk", trans.connBulk, 12 * time.Second},
		{"repl", trans.connRepl, (replMaxPingsOut+1)*replPingInterval + 5*time.Second},
	}
	for _, c := range raftConns {
		if c.conn == conn {
			t.Fatalf("the %s connection fell back to the caller's connection", c.name)
		}
	}

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		payload := make([]byte, 64<<10)
		for {
			select {
			case <-stop:
				return
			default:
				_ = trans.connBulk.Publish("load", payload)
			}
		}
	}()

	srv.Freeze()
	frozenAt := time.Now()
	for _, c := range raftConns {
		for c.conn.IsConnected() {
			if time.Since(frozenAt) > c.within {
				t.Fatalf("the %s connection is still attached to the frozen server after %s", c.name, c.within)
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Logf("the %s connection left the frozen server after %s", c.name, time.Since(frozenAt).Round(100*time.Millisecond))
	}

	if !conn.IsConnected() {
		t.Error("the caller's connection left too; it should be on its own settings")
	}
}

// TestNATSTransport_ReplAndBulkSurviveADelayedPong stalls the server's replies
// for 10 s, PONGs included, the way a catch-up burst or a short host stall
// delays them (RT-16540). The repl and bulk connections have to stay attached
// on their own ping budget. The live connection, on 2 s x 2, is the control:
// it leaves, so the stall was long enough to drop a connection on that budget.
func TestNATSTransport_ReplAndBulkSurviveADelayedPong(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	srv := frozennats.Run(t)
	conn, err := nats.Connect(srv.URL())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close()

	trans, err := NewNATSTransport(ctx, conn, "test-cache", "stall-server1")
	if err != nil {
		t.Fatalf("NewNATSTransport: %v", err)
	}
	held := []struct {
		name string
		conn *nats.Conn
	}{{"repl", trans.connRepl}, {"bulk", trans.connBulk}}
	for _, c := range held {
		if c.conn == conn {
			t.Fatalf("the %s connection fell back to the caller's connection", c.name)
		}
	}

	const stall = 10 * time.Second
	srv.Stall(stall)
	stalledAt := time.Now()
	liveLeft := false
	// Past the end of the stall by a ping interval, so the queued PONGs have
	// arrived and a connection that was about to give up would have.
	for time.Since(stalledAt) < stall+replPingInterval {
		for _, c := range held {
			if !c.conn.IsConnected() {
				t.Fatalf("the %s connection left the server %s into a %s stall",
					c.name, time.Since(stalledAt).Round(100*time.Millisecond), stall)
			}
		}
		if !trans.connLive.IsConnected() {
			liveLeft = true
		}
		time.Sleep(50 * time.Millisecond)
	}
	for _, c := range held {
		if n := c.conn.Stats().Reconnects; n != 0 {
			t.Errorf("the %s connection reconnected %d times", c.name, n)
		}
	}
	if !liveLeft {
		t.Error("the live connection stayed attached: the stall did not hold the PONGs")
	}
}

// TestLeaveSilentServer opens connections the way an application does, with
// nats.Connect and the option, against two servers. A quiet one and one that
// keeps publishing both have to leave the first server within seconds of its
// freeze and arrive on the second; a connection without the option is the
// control and stays attached (RT-15913).
func TestLeaveSilentServer(t *testing.T) {
	srv, other := frozennats.Run(t), frozennats.Run(t)
	connect := func(opts ...nats.Option) *nats.Conn {
		// In the order given, so every connection starts on srv.
		opts = append([]nats.Option{nats.DontRandomize()}, opts...)
		conn, err := nats.Connect(srv.URL()+","+other.URL(), opts...)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		t.Cleanup(conn.Close)
		if conn.ConnectedUrl() != srv.URL() {
			t.Fatalf("connected to %s, want the first server %s", conn.ConnectedUrl(), srv.URL())
		}
		return conn
	}
	control := connect()
	conns := []struct {
		name string
		conn *nats.Conn
	}{{"quiet", connect(LeaveSilentServer)}, {"publishing", connect(LeaveSilentServer)}}

	stop := make(chan struct{})
	defer close(stop)
	go func() {
		payload := make([]byte, 64<<10)
		for {
			select {
			case <-stop:
				return
			default:
				_ = conns[1].conn.Publish("load", payload)
			}
		}
	}()

	srv.Freeze()
	frozenAt := time.Now()
	const within = 15 * time.Second
	for _, c := range conns {
		for c.conn.ConnectedUrl() != other.URL() {
			if time.Since(frozenAt) > within {
				t.Fatalf("the %s connection is not on the other server %s after the freeze (connected to %q)",
					c.name, within, c.conn.ConnectedUrl())
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Logf("the %s connection was on the other server %s after the freeze", c.name, time.Since(frozenAt).Round(100*time.Millisecond))
	}

	if control.ConnectedUrl() != srv.URL() {
		t.Error("the connection without the option left too")
	}
}

// Hand-built options carry no timeout when the option runs: the dialer it
// wraps must not be left without one.
func TestLeaveSilentServer_DialTimeoutOfHandBuiltOptions(t *testing.T) {
	var opts nats.Options
	if err := LeaveSilentServer(&opts); err != nil {
		t.Fatal(err)
	}
	stall, ok := opts.CustomDialer.(stallDialer)
	if !ok {
		t.Fatalf("custom dialer is %T, want the stall dialer", opts.CustomDialer)
	}
	dialer, ok := stall.inner.(*net.Dialer)
	if !ok {
		t.Fatalf("inner dialer is %T, want a *net.Dialer", stall.inner)
	}
	if dialer.Timeout != nats.DefaultTimeout {
		t.Errorf("dial timeout %s, want the client's default %s", dialer.Timeout, nats.DefaultTimeout)
	}
}

// The raft connections copy the options of the application connection. One that
// was opened with LeaveSilentServer must not end up with a wrapper around the
// wrapper.
func TestLeaveSilentServer_AppliedTwiceWrapsOnce(t *testing.T) {
	opts := nats.GetDefaultOptions()
	for range 2 {
		if err := LeaveSilentServer(&opts); err != nil {
			t.Fatal(err)
		}
	}
	dialer, ok := opts.CustomDialer.(stallDialer)
	if !ok {
		t.Fatalf("custom dialer is %T, want the stall dialer", opts.CustomDialer)
	}
	if _, nested := dialer.inner.(stallDialer); nested {
		t.Error("the stall dialer wraps another stall dialer")
	}
}
