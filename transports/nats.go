package transports

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/armon/go-metrics"
	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/nats-io/nats.go"
	"github.com/tehsphinx/quasar/internal/inflight"
	"github.com/tehsphinx/quasar/pb/v1"
	"google.golang.org/protobuf/proto"
)

const (
	maxPkgSize        = 900 * 1024 // 900KB
	snapshotPkgTimout = 5 * time.Second
	base10            = 10

	// maxInflightCacheRPCs bounds how many RPCs one cache subject serves at
	// the same time. High enough that raft's dispatchLogs sees a real batch
	// of forwarded writes — the point of serving them concurrently — and low
	// enough to bound goroutines and in-flight applies on the leader. A cache
	// only reaches it when apply latency is already pathological. A constant
	// because no caller has needed to tune it; it becomes a NATSOption with
	// this default if one ever does.
	maxInflightCacheRPCs = 256

	// LivePingInterval and LiveMaxPingsOut make a connection give up on a NATS
	// server that stopped answering after six seconds at most, and move to the
	// next one. The nats.go defaults (2 minutes, 2 pings) leave a connection
	// attached to a frozen server for minutes: its status stays connected while
	// nothing it publishes is delivered and nothing reaches its subscriptions.
	// Members connect to a random server of the cluster. One whose liveness
	// connection sits on such a server can neither ask for a vote nor be asked:
	// two healthy nodes lose their election to a third node's NATS server
	// (RT-15911). The repl and bulk connections, which carry replication and
	// the cache writes, leave such a server on a larger budget, see
	// replPingInterval.
	//
	// The ping timer alone only covers a quiet connection. The client writes to
	// the socket under the lock the timer needs, and once the buffers towards a
	// frozen server are full every write blocks for the flusher timeout, a
	// minute by default, pings included. stallTimeout covers the busy one.
	LivePingInterval = 2 * time.Second
	LiveMaxPingsOut  = 2

	// replPingInterval and replMaxPingsOut are the ping budget of the repl and
	// bulk raft connections. The server's PONG queues behind everything it
	// still has to deliver to the connection, and on these two that can be a
	// megabyte of AppendEntries or snapshot data; a short stall of the host or
	// the link delays it the same way. On the live budget a PONG 4 s late
	// closed them, and they went stale again every 10 to 60 s during a
	// catch-up burst (RT-16540). This budget survives a PONG less than 20 s
	// late, and a connection on a frozen server leaves it within 25 s, unless
	// it writes enough to fill the socket buffers first, several MB: then
	// stallTimeout closes it after 5 s, as it does on live. Until it leaves, a
	// leader whose repl connection sits on such a server keeps its lease over
	// live and commits nothing: up to 25 s, where the live budget gave 6 s.
	// That is the price of not reconnecting every 10 to 60 s under load.
	// Votes and heartbeats ride the live connection, so elections keep the
	// live budget.
	replPingInterval = 5 * time.Second
	replMaxPingsOut  = 4

	// stallTimeout is how long a write to a raft connection may block before the
	// connection is closed, which makes the client reconnect to the next
	// server. A server that has not taken a byte for this long is not serving
	// the connection.
	stallTimeout = 5 * time.Second
)

var (
	_ Transport        = (*NATSTransport)(nil)
	_ raft.Transport   = (*NATSTransport)(nil)
	_ raft.WithPreVote = (*NATSTransport)(nil)
)

// NewNATSTransport creates a new NATS based transport.
func NewNATSTransport(ctx context.Context, conn *nats.Conn, cacheName, serverName string, opts ...NATSOption) (*NATSTransport, error) {
	config := getNATSOptions(opts)

	s := &NATSTransport{
		conn:             conn,
		logger:           config.logger,
		serverName:       serverName,
		cacheName:        cacheName,
		timeout:          config.timeout,
		heartbeatTimeout: config.heartbeatTimeout,
		maxMsgSize:       config.maxMsgSize,
		chConsume:        make(chan raft.RPC, consumerChanSize),
		chConsumeCache:   make(chan raft.RPC, consumerChanSize),
	}
	s.connLive = s.dialRaftConn(conn, "live")
	s.connRepl = s.dialRaftConn(conn, "repl")
	s.connBulk = s.dialRaftConn(conn, "bulk")
	if config.persistedQueue != nil {
		// On the bulk connection: the queue carries whole Store payloads at
		// the cache's write rate, so it is a bulk publisher by the 32 KB
		// measure below.
		q, err := newNatsPersistedQueue(s.connBulk, cacheName, *config.persistedQueue)
		if err != nil {
			return nil, err
		}
		s.queue = q
	}
	if err := s.listen(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// NATSTransport implements the transport layer for the quasar.Cache using NATS.
//
//nolint:govet // Usually initialized once. Preferring readability to struct optimization here.
type NATSTransport struct {
	// conn is the connection the caller passed in — for the services using
	// this transport that is their main application connection. No raft
	// traffic is sent on it; it is only the fallback for a raft connection
	// that could not be opened.
	conn *nats.Conn

	// Raft traffic is split across three own connections because
	// nats.Conn.publish holds the connection mutex across a socket flush as
	// soon as the pending write buffer crosses 32 KB (nats.go defaultBufSize),
	// and a wait on that mutex cannot be cut short by the caller's context.
	// One bulk publisher therefore delays every other publish on the same
	// connection — which is how a snapshot install came to starve heartbeats
	// until the leader lost its lease (RT-13733).
	//
	// The rule for connLive is a property, not a list: only traffic whose
	// aggregate byte rate cannot keep crossing 32 KB belongs on it.
	connLive *nats.Conn // heartbeats, votes, pre-votes, timeout-now
	connRepl *nats.Conn // AppendEntries and the cache RPCs
	connBulk *nats.Conn // snapshot streams, multi-part payloads, persisted queue

	// ownedConns are the connections opened by this transport, to be closed
	// on shutdown. Never contains conn.
	ownedConns []*nats.Conn

	logger hclog.Logger

	serverName       string
	cacheName        string
	timeout          time.Duration
	heartbeatTimeout time.Duration

	chConsume      chan raft.RPC
	chConsumeCache chan raft.RPC

	heartbeatFn     func(raft.RPC)
	heartbeatFnLock sync.Mutex

	requestIDCounter uint64
	maxMsgSize       int

	// queue is the optional persisted-FIFO mode binding. Set by
	// WithNATSPersistedQueue and resolved against the connection on
	// the first call to StorePersisted / StartPersistedConsumer. nil
	// when the transport was constructed without persisted-FIFO.
	queue *natsPersistedQueue
}

// dialRaftConn opens one of the raft connections from the passed connection's
// options, so it inherits its credentials, TLS config and server list. The
// lifecycle callbacks are not inherited: they belong to the application
// connection, and one that treats a disconnect as "my connection dropped"
// would misreport — or, with a ClosedCB that exits the process, do worse.
//
// A connection that cannot be opened is not fatal: sharing one connection is
// what this transport did before the split, so fall back to the passed
// connection rather than refuse to build the transport.
func (s *NATSTransport) dialRaftConn(conn *nats.Conn, role string) *nats.Conn {
	opts := conn.Opts
	// Distinct name per role, or `nats server report connections` becomes
	// unreadable with three more connections per cache member.
	opts.Name = fmt.Sprintf("quasar-%s-%s-%s", s.cacheName, s.serverName, role)
	opts.DisconnectedCB = nil
	opts.DisconnectedErrCB = func(_ *nats.Conn, err error) {
		s.logger.Warn("raft NATS connection disconnected", "role", role, "error", err)
	}
	opts.ReconnectedCB = func(_ *nats.Conn) {
		s.logger.Info("raft NATS connection reconnected", "role", role)
	}
	opts.ClosedCB = func(_ *nats.Conn) {
		s.logger.Info("raft NATS connection closed", "role", role)
	}
	opts.AsyncErrorCB = raftConnErrorHandler(s.logger, role)
	opts.DiscoveredServersCB = nil
	opts.LameDuckModeHandler = nil
	_ = LeaveSilentServer(&opts)
	if role != "live" {
		opts.PingInterval = replPingInterval
		opts.MaxPingsOut = replMaxPingsOut
	}

	nc, err := opts.Connect()
	if err != nil {
		s.logger.Error("failed to open dedicated raft NATS connection, falling back to the shared connection",
			"role", role, "error", err)
		return conn
	}
	s.ownedConns = append(s.ownedConns, nc)
	return nc
}

// LeaveSilentServer is a nats.Option that makes a connection give up on a NATS
// server that stopped answering, the way the live raft connection does: pings every
// LivePingInterval, and a write that blocks for 5 s (stallTimeout) closes the socket.
// It is exported for the connections of the embedding application, which are
// exposed in the same way: everything they publish to a frozen server is lost
// while their status stays connected (RT-15913).
//
// It wraps the dialer the options hold, so it goes after the options that set
// a dialer or the connect timeout. Options that already carry it, like those
// the raft connections copy from an application connection, are not wrapped a
// second time.
//
// What a connection gives up for it:
//   - The 5 s bound on every write to the socket replaces the client's own
//     write deadline, a FlusherTimeout included.
//   - The client splits the connect timeout between the addresses of a host
//     name only for its own dialer. Through this one every address gets the
//     whole timeout.
//   - A dialer that does the TLS handshake itself hands back a connection the
//     client no longer recognizes as TLS (TLSConnectionState).
func LeaveSilentServer(opts *nats.Options) error {
	opts.PingInterval = LivePingInterval
	opts.MaxPingsOut = LiveMaxPingsOut
	if _, wrapped := opts.CustomDialer.(stallDialer); !wrapped {
		opts.CustomDialer = stallDialer{inner: dialerOf(opts)}
	}
	return nil
}

// dialerOf returns the dialer a connection with these options is opened with.
func dialerOf(opts *nats.Options) nats.CustomDialer {
	if opts.CustomDialer != nil {
		return opts.CustomDialer
	}
	if opts.Dialer != nil {
		return opts.Dialer
	}
	// What Connect fills in when the caller left both nil. Hand-built options
	// get their default timeout only in Connect, after the option ran; without
	// one a dial would wait for the operating system to give up.
	timeout := opts.Timeout
	if timeout == 0 {
		timeout = nats.DefaultTimeout
	}
	return &net.Dialer{Timeout: timeout}
}

// stallDialer dials connections that are closed when a write to them blocks for
// stallTimeout. Closing is what gets the client out: the blocked writer returns
// and releases the connection lock, the read loop fails and the client
// reconnects. A write timeout alone leaves it attached, with every later write
// blocking for the timeout again.
type stallDialer struct {
	inner nats.CustomDialer
}

// Dial implements nats.CustomDialer.
func (d stallDialer) Dial(network, address string) (net.Conn, error) {
	conn, err := d.inner.Dial(network, address)
	if err != nil {
		return nil, err
	}
	return &stallConn{Conn: conn}, nil
}

// SkipTLSHandshake passes on what the wrapped dialer says: a dialer that already
// did the TLS handshake tells the client so through this method.
func (d stallDialer) SkipTLSHandshake() bool {
	skipper, ok := d.inner.(interface{ SkipTLSHandshake() bool })
	return ok && skipper.SkipTLSHandshake()
}

type stallConn struct {
	net.Conn
}

func (c *stallConn) Write(p []byte) (int, error) {
	_ = c.Conn.SetWriteDeadline(time.Now().Add(stallTimeout))
	n, err := c.Conn.Write(p)
	if errors.Is(err, os.ErrDeadlineExceeded) {
		_ = c.Conn.Close()
	}
	return n, err
}

// raftConnErrorHandler is the AsyncErrorCB of the dedicated raft connections.
// The nats client passes a nil subscription for connection-level errors (a
// failed flush, for one) — only subscription-level errors like a slow
// consumer carry one — so the subject must not be read unguarded (RT-13934).
func raftConnErrorHandler(logger hclog.Logger, role string) func(*nats.Conn, *nats.Subscription, error) {
	return func(_ *nats.Conn, sub *nats.Subscription, err error) {
		subject := ""
		if sub != nil {
			subject = sub.Subject
		}
		logger.Error("raft NATS connection error", "role", role, "subject", subject, "error", err)
	}
}

func (s *NATSTransport) listen(ctx context.Context) error {
	subjPrefix := fmt.Sprintf("quasar.%s.%s", s.cacheName, s.serverName)
	// fmt.Println("server =", s.serverName, " subjPrefix =", subjPrefix)

	// The receive side is where the isolation is bought: NATS routes by
	// subject regardless of which connection published, so an inbound
	// heartbeat sits behind snapshot chunks unless the two subscriptions are
	// on different sockets. Send paths pick their connection to match.
	subEntries, err := s.connRepl.Subscribe(subjPrefix+".entries.append", s.handleEntries(ctx))
	if err != nil {
		return err
	}
	subHeartbeat, err := s.connLive.Subscribe(subjPrefix+".entries.heartbeat", s.handleHeartbeat(ctx))
	if err != nil {
		return err
	}
	subVote, err := s.connLive.Subscribe(subjPrefix+".request.vote", s.handleVote(ctx))
	if err != nil {
		return err
	}
	subPreVote, err := s.connLive.Subscribe(subjPrefix+".request.prevote", s.handlePreVote(ctx))
	if err != nil {
		return err
	}
	// One semaphore per cache subject, not one shared across them: a burst of
	// forwarded Stores must not shed the cache.uid.latest probes peers use to
	// detect quorum, nor a cache.reset that rebuilds raft.
	subjStore := subjPrefix + ".cache.store"
	subStore, err := s.connRepl.Subscribe(subjStore,
		s.handleStore(ctx, inflight.NewRPC(s.logger, subjStore, maxInflightCacheRPCs)))
	if err != nil {
		return err
	}
	subjResetCache := subjPrefix + ".cache.reset"
	subResetCache, err := s.connRepl.Subscribe(subjResetCache,
		s.handleResetCache(ctx, inflight.NewRPC(s.logger, subjResetCache, maxInflightCacheRPCs)))
	if err != nil {
		return err
	}
	subjRemoveServer := subjPrefix + ".cache.server.remove"
	subRemoveServer, err := s.connRepl.Subscribe(subjRemoveServer,
		s.handleRemoveServer(ctx, inflight.NewRPC(s.logger, subjRemoveServer, maxInflightCacheRPCs)))
	if err != nil {
		return err
	}
	subjLatestUID := subjPrefix + ".cache.uid.latest"
	subLatestUID, err := s.connRepl.Subscribe(subjLatestUID,
		s.handleLatestUID(ctx, inflight.NewRPC(s.logger, subjLatestUID, maxInflightCacheRPCs)))
	if err != nil {
		return err
	}
	subInstallSnapshot, err := s.connBulk.Subscribe(subjPrefix+".install.snapshot", s.handleInstallSnapshot(ctx))
	if err != nil {
		return err
	}
	subTimeoutNow, err := s.connLive.Subscribe(subjPrefix+".timeout.now", s.handleTimeoutNow(ctx))
	if err != nil {
		return err
	}

	// Subscribe only queues the SUB on the local connection, so the server may
	// not know about these subjects yet. Every send path publishes on another
	// connection, and a member that announces itself the moment the transport
	// is built has its first requests answered by nobody unless the SUBs are
	// registered first (RT-13901).
	for _, nc := range []*nats.Conn{s.connLive, s.connRepl, s.connBulk} {
		if err := nc.Flush(); err != nil {
			return err
		}
	}

	go func() {
		<-ctx.Done()
		_ = subEntries.Unsubscribe()
		_ = subHeartbeat.Unsubscribe()
		_ = subVote.Unsubscribe()
		_ = subPreVote.Unsubscribe()
		_ = subStore.Unsubscribe()
		_ = subResetCache.Unsubscribe()
		_ = subRemoveServer.Unsubscribe()
		_ = subLatestUID.Unsubscribe()
		_ = subInstallSnapshot.Unsubscribe()
		_ = subTimeoutNow.Unsubscribe()
		// Only the connections opened here; the caller owns the one it passed in.
		for _, nc := range s.ownedConns {
			nc.Close()
		}
	}()
	return nil
}

// CacheConsumer returns the cache consumer channel to which all incoming cache commands are sent.
func (s *NATSTransport) CacheConsumer() <-chan raft.RPC {
	return s.chConsumeCache
}

// rpcHandler builds the NATS subscription callback for one cache- or raft-RPC.
// The cache handlers (Store, ResetCache, RemoveServer, LatestUID) and raft
// handlers (Vote, PreVote, TimeoutNow, AppendEntries) all share the same body —
// decode the payload, push a raft.RPC onto a consumer channel, await the
// response and reply — and previously differed only in proto request type,
// whether the decoded message is Convert()ed to a raft struct, which consumer
// channel they feed, and the CommandResponse oneof wrapper (RT-13042 S1).
//
// newReq allocates a fresh request message; toCommand turns it into the
// raft.RPC command (identity for cache RPCs, Convert() for raft RPCs); toResp
// wraps the consumer's response in the matching CommandResponse oneof. When
// assembler is non-nil the payload is first reassembled from multi-part NATS
// messages (Store, AppendEntries); otherwise msg.Data is single-part.
//
// sem decides whether the RPC is answered on the callback goroutine or on its
// own. nil — every raft RPC — keeps the callback blocked until the answer is
// sent: raft drains chConsume serially anyway and depends on the arrival order
// per peer. Non-nil — the cache RPCs — replies from a goroutine admitted by
// sem, because awaiting the answer there is awaiting a full raft commit and
// apply, and nats.go serves one async subscription from a single goroutine. A
// leader would otherwise serve every forwarded write in the cluster strictly
// one at a time while its own local writes go through raft.Apply concurrently
// (RT-13899). Reassembly, decoding and the hand-off onto ch stay on the
// callback goroutine either way, so the order RPCs enter the consumer channel
// is unchanged.
func rpcHandler[Req proto.Message](
	s *NATSTransport,
	ctx context.Context,
	ch chan raft.RPC,
	sem *inflight.Sem,
	assembler *multipartAssembler,
	newReq func() Req,
	toCommand func(Req) interface{},
	toResp func(interface{}) *pb.CommandResponse,
) func(*nats.Msg) {
	return func(msg *nats.Msg) {
		data := msg.Data
		if assembler != nil {
			var (
				complete bool
				err      error
			)
			if data, complete, err = assembler.handle(msg); err != nil {
				s.handleError(msg, fmt.Errorf("failed to handle multi-part message: %w", err))
				return
			}
			if !complete {
				return
			}
		}

		req := newReq()
		if r := proto.Unmarshal(data, req); r != nil {
			s.handleError(msg, fmt.Errorf("failed to decode incoming command: %w", r))
			return
		}

		// Admission happens before the enqueue: an RPC that is enqueued but
		// shed would still be applied, with nobody left to answer it.
		if sem != nil && !sem.Acquire() {
			s.replyOverload(msg)
			return
		}

		// The send must give way to shutdown like the other transports': a
		// full channel nobody drains would otherwise park this subscription's
		// dispatcher past the transport's lifetime (RT-14146). The slot is
		// released here because no goroutine was started to release it.
		chResp := make(chan raft.RPCResponse, 1)
		select {
		case ch <- raft.RPC{RespChan: chResp, Command: toCommand(req)}:
		case <-ctx.Done():
			if sem != nil {
				sem.Release()
			}
			s.handleError(msg, raft.ErrTransportShutdown)
			return
		}

		if sem == nil {
			s.serveResponse(ctx, msg, chResp, toResp)
			return
		}
		go func() {
			defer sem.Release()

			s.serveResponse(ctx, msg, chResp, toResp)
		}()
	}
}

// serveResponse waits for the consumer's answer to one enqueued RPC and
// replies to the requester.
func (s *NATSTransport) serveResponse(
	ctx context.Context,
	msg *nats.Msg,
	chResp <-chan raft.RPCResponse,
	toResp func(interface{}) *pb.CommandResponse,
) {
	bts, err := s.awaitResponse(ctx, chResp, toResp)
	if err != nil {
		s.handleError(msg, fmt.Errorf("failed to consume message: %w", err))
		return
	}
	if r := msg.Respond(bts); r != nil {
		s.logger.Error("failed to send response", "error", r)
	}
}

// replyOverload answers an RPC that was not admitted, so the caller fails
// immediately and attributably instead of waiting out its request timeout.
// It does not log: the semaphore logs the overload as a state transition.
func (s *NATSTransport) replyOverload(msg *nats.Msg) {
	resp := &pb.CommandResponse{
		Error: fmt.Sprintf("leader overloaded: too many cache RPCs in flight on %q", msg.Subject),
	}
	bts, err := proto.Marshal(resp)
	if err != nil {
		s.logger.Error("failed to marshal overload response", "error", err, "subject", msg.Subject)
		return
	}
	if r := msg.Respond(bts); r != nil {
		s.logger.Error("failed to send overload response", "error", r, "subject", msg.Subject)
	}
}

// Store asks the master to apply a change command to the raft cluster.
func (s *NATSTransport) Store(ctx context.Context, _ raft.ServerID, address raft.ServerAddress, request *pb.Store) (*pb.StoreResponse, error) {
	// The round trip spans the leader's full commit and apply, so this timer
	// is the caller-side view of leader write latency (RT-13902).
	defer metrics.MeasureSince([]string{"quasar", "cache", "store", "forward"}, time.Now())

	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}

	subj := fmt.Sprintf("quasar.%s.%s.cache.store", s.cacheName, address)

	var protoResp pb.CommandResponse
	if _, err := s.request(ctx, subj, request, &protoResp); err != nil {
		return nil, err
	}
	if errStr := protoResp.GetError(); errStr != "" {
		return nil, errors.New(errStr)
	}
	return protoResp.GetStore(), nil
}

func (s *NATSTransport) handleStore(ctx context.Context, sem *inflight.Sem) func(*nats.Msg) {
	// Reassembly is keyed by the sender-qualified request_id: unlike
	// AppendEntries (one leader, sequential), ANY node — and multiple
	// goroutines per node — may forward large Stores to this subject
	// concurrently, so interleaved parts must not share one buffer
	// (RT-13042 M3).
	return rpcHandler(s, ctx, s.chConsumeCache, sem, newMultipartAssembler(),
		func() *pb.Store { return &pb.Store{} },
		func(r *pb.Store) interface{} { return r },
		func(i interface{}) *pb.CommandResponse {
			resp, _ := i.(*pb.StoreResponse)
			return &pb.CommandResponse{Resp: &pb.CommandResponse_Store{Store: resp}}
		})
}

// ResetCache asks the master to reset the cache.
func (s *NATSTransport) ResetCache(ctx context.Context, _ raft.ServerID, address raft.ServerAddress,
	request *pb.ResetCache,
) (*pb.ResetCacheResponse, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}

	subj := fmt.Sprintf("quasar.%s.%s.cache.reset", s.cacheName, address)

	var protoResp pb.CommandResponse
	if err := s.requestSmall(ctx, s.connRepl, subj, request, &protoResp); err != nil {
		return nil, err
	}
	if errStr := protoResp.GetError(); errStr != "" {
		return nil, errors.New(errStr)
	}

	return protoResp.GetResetCache(), nil
}

// RemoveServer asks the leader to remove a server from the raft configuration.
func (s *NATSTransport) RemoveServer(ctx context.Context, _ raft.ServerID, address raft.ServerAddress,
	request *pb.RemoveServer,
) (*pb.RemoveServerResponse, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}

	subj := fmt.Sprintf("quasar.%s.%s.cache.server.remove", s.cacheName, address)

	var protoResp pb.CommandResponse
	if err := s.requestSmall(ctx, s.connRepl, subj, request, &protoResp); err != nil {
		return nil, err
	}
	if errStr := protoResp.GetError(); errStr != "" {
		return nil, errors.New(errStr)
	}

	return protoResp.GetRemoveServer(), nil
}

func (s *NATSTransport) handleResetCache(ctx context.Context, sem *inflight.Sem) func(*nats.Msg) {
	return rpcHandler(s, ctx, s.chConsumeCache, sem, nil,
		func() *pb.ResetCache { return &pb.ResetCache{} },
		func(r *pb.ResetCache) interface{} { return r },
		func(i interface{}) *pb.CommandResponse {
			resp, _ := i.(*pb.ResetCacheResponse)
			return &pb.CommandResponse{Resp: &pb.CommandResponse_ResetCache{ResetCache: resp}}
		})
}

func (s *NATSTransport) handleRemoveServer(ctx context.Context, sem *inflight.Sem) func(*nats.Msg) {
	return rpcHandler(s, ctx, s.chConsumeCache, sem, nil,
		func() *pb.RemoveServer { return &pb.RemoveServer{} },
		func(r *pb.RemoveServer) interface{} { return r },
		func(i interface{}) *pb.CommandResponse {
			resp, _ := i.(*pb.RemoveServerResponse)
			return &pb.CommandResponse{Resp: &pb.CommandResponse_RemoveServer{RemoveServer: resp}}
		})
}

// LatestUID asks the master to return its latest known / generated uid.
func (s *NATSTransport) LatestUID(ctx context.Context, _ raft.ServerID, address raft.ServerAddress,
	request *pb.LatestUid,
) (*pb.LatestUidResponse, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.timeout)
		defer cancel()
	}

	subj := fmt.Sprintf("quasar.%s.%s.cache.uid.latest", s.cacheName, address)

	var protoResp pb.CommandResponse
	if err := s.requestSmall(ctx, s.connRepl, subj, request, &protoResp); err != nil {
		return nil, err
	}
	if errStr := protoResp.GetError(); errStr != "" {
		return nil, errors.New(errStr)
	}
	return protoResp.GetLatestUid(), nil
}

func (s *NATSTransport) handleLatestUID(ctx context.Context, sem *inflight.Sem) func(*nats.Msg) {
	return rpcHandler(s, ctx, s.chConsumeCache, sem, nil,
		func() *pb.LatestUid { return &pb.LatestUid{} },
		func(r *pb.LatestUid) interface{} { return r },
		func(i interface{}) *pb.CommandResponse {
			resp, _ := i.(*pb.LatestUidResponse)
			return &pb.CommandResponse{Resp: &pb.CommandResponse_LatestUid{LatestUid: resp}}
		})
}

// Consumer returns a channel that can be used to
// consume and respond to RPC requests.
func (s *NATSTransport) Consumer() <-chan raft.RPC {
	return s.chConsume
}

// LocalAddr is used to return our local address to distinguish from our peers.
func (s *NATSTransport) LocalAddr() raft.ServerAddress {
	return raft.ServerAddress(s.serverName)
}

// AppendEntries sends the appropriate RPC to the target node.
func (s *NATSTransport) AppendEntries(_ raft.ServerID, address raft.ServerAddress, request *raft.AppendEntriesRequest,
	resp *raft.AppendEntriesResponse,
) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	if isHeartbeat(request) {
		// Try the dedicated heartbeat subject first so the round-trip
		// can't be blocked by a slow chConsume push on entries.append.
		//
		// Bound this attempt by heartbeatTimeout (≈ raft's HeartbeatTimeout)
		// rather than the full request timeout: a peer can be subscribed to
		// entries.heartbeat yet never answer -- e.g. its heartbeat fast-path
		// (raft SetHeartbeatHandler) is wired to a raft instance that was
		// torn down during a reinit/quorum-recovery, so processHeartbeat
		// returns on a closed shutdownCh without responding. On ANY failure
		// -- ErrNoResponders (older peer without the subject) or a
		// timeout/transport error -- fall through to entries.append, which is
		// serviced by the live raft's consumer loop and answers normally.
		// Without this fall-through the leader would log "failed to heartbeat"
		// every beat forever and the follower would never converge, even
		// though replication on entries.append is healthy (RT-13010).
		hbCtx, hbCancel := ctx, context.CancelFunc(func() {})
		if s.heartbeatTimeout > 0 {
			hbCtx, hbCancel = context.WithTimeout(ctx, s.heartbeatTimeout)
		}
		hbSubj := fmt.Sprintf("quasar.%s.%s.entries.heartbeat", s.cacheName, address)
		var protoResp pb.CommandResponse
		err := s.requestSmall(hbCtx, s.connLive, hbSubj, pb.ToAppendEntriesRequest(request), &protoResp)
		hbCancel()
		if err == nil {
			payload, rErr := checkRaftResponse(&protoResp, (*pb.CommandResponse).GetAppendEntries)
			if rErr == nil {
				*resp = *payload.Convert()
				return nil
			}
			// Payload-level failure on the heartbeat subject: fall back to
			// entries.append like any other heartbeat failure.
			err = rErr
		}
		if !errors.Is(err, nats.ErrNoResponders) {
			// Subscribed but unanswered: don't surface this at error level
			// (it would just re-create the per-beat log flood). Fall back to
			// entries.append below.
			s.logger.Debug("heartbeat subject did not answer; falling back to entries.append",
				"error", err, "peer", address)
		}
	}

	subj := fmt.Sprintf("quasar.%s.%s.entries.append", s.cacheName, address)

	var protoResp pb.CommandResponse
	if size, err := s.request(ctx, subj, pb.ToAppendEntriesRequest(request), &protoResp); err != nil {
		s.logger.Error("failed to send append entries request", "error", err, "size", size, "entries", len(request.Entries))
		return err
	}
	payload, err := checkRaftResponse(&protoResp, (*pb.CommandResponse).GetAppendEntries)
	if err != nil {
		return err
	}
	*resp = *payload.Convert()
	return nil
}

func (s *NATSTransport) handleEntries(ctx context.Context) func(*nats.Msg) {
	return rpcHandler(s, ctx, s.chConsume, nil, newMultipartAssembler(),
		func() *pb.AppendEntriesRequest { return &pb.AppendEntriesRequest{} },
		func(r *pb.AppendEntriesRequest) interface{} { return r.Convert() },
		func(i interface{}) *pb.CommandResponse {
			resp, _ := i.(*raft.AppendEntriesResponse)
			return &pb.CommandResponse{Resp: &pb.CommandResponse_AppendEntries{AppendEntries: pb.ToAppendEntriesResponse(resp)}}
		})
}

// isHeartbeat reports whether req is a hashicorp/raft heartbeat
// AppendEntries — i.e. one carrying no log entries and no probe-back state.
// Mirrors the check in hashicorp/raft's net_transport.go.
func isHeartbeat(req *raft.AppendEntriesRequest) bool {
	leaderAddr := req.RPCHeader.Addr
	if len(leaderAddr) == 0 {
		//nolint:staticcheck // backwards compatibility with the deprecated Leader field.
		leaderAddr = req.Leader
	}
	return req.Term != 0 && leaderAddr != nil &&
		req.PrevLogEntry == 0 && req.PrevLogTerm == 0 &&
		len(req.Entries) == 0 && req.LeaderCommitIndex == 0
}

// handleHeartbeat handles AppendEntries delivered on the dedicated heartbeat
// subscription. Because this is a distinct NATS subscription, callbacks run
// on a goroutine separate from handleEntries — so a slow chConsume push for
// regular entries cannot stall heartbeat round-trips.
func (s *NATSTransport) handleHeartbeat(ctx context.Context) func(*nats.Msg) {
	return func(msg *nats.Msg) {
		var protoMsg pb.AppendEntriesRequest
		if r := proto.Unmarshal(msg.Data, &protoMsg); r != nil {
			s.handleError(msg, fmt.Errorf("failed to decode incoming command: %w", r))
			return
		}

		chResp := make(chan raft.RPCResponse, 1)
		rpc := raft.RPC{
			RespChan: chResp,
			Command:  protoMsg.Convert(),
		}

		// One deadline bounds the hand-off and the response wait together, so
		// the whole callback stays within the heartbeat window (RT-14146).
		waitCtx, cancel := s.respCtx(ctx)
		defer cancel()

		s.heartbeatFnLock.Lock()
		fn := s.heartbeatFn
		s.heartbeatFnLock.Unlock()
		if fn != nil {
			fn(rpc)
		} else {
			// No live raft is bound: either initial wiring before the first
			// raft registers, or the window between a reinit's Shutdown and the
			// new raft's rebind. Route to the consumer so the beat reaches the
			// live raft (once it drains Consumer()) instead of being dropped.
			// With the consumer full and nobody draining it, give up when the
			// sender has: it falls back to entries.append after the same window.
			select {
			case s.chConsume <- rpc:
			case <-waitCtx.Done():
				s.handleError(msg, fmt.Errorf("no raft bound to drain heartbeat: %w", waitCtx.Err()))
				return
			}
		}

		bts, err := s.awaitResponse(waitCtx, chResp, func(i interface{}) *pb.CommandResponse {
			resp, _ := i.(*raft.AppendEntriesResponse)
			return &pb.CommandResponse{Resp: &pb.CommandResponse_AppendEntries{
				AppendEntries: pb.ToAppendEntriesResponse(resp),
			}}
		})
		if err != nil {
			s.handleError(msg, fmt.Errorf("failed to consume message: %w", err))
			return
		}
		if r := msg.Respond(bts); r != nil {
			s.logger.Error("failed to send response", "error", r)
		}
	}
}

func (s *NATSTransport) respCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	// Bound the response wait. Callbacks on this subscription run serially
	// on a single NATS dispatcher goroutine, and raft's processHeartbeat
	// returns WITHOUT responding once its shutdownCh is closed — so a beat
	// handed to a raft torn down mid-reinit would otherwise park the
	// dispatcher forever, permanently wedging the heartbeat subject for
	// this transport instance (RT-13042). A heartbeat that can't be
	// answered within the heartbeat window is worthless anyway: the sender
	// has already fallen back to entries.append.
	waitTimeout := s.heartbeatTimeout
	if waitTimeout <= 0 {
		waitTimeout = s.timeout
	}
	if waitTimeout > 0 {
		return context.WithTimeout(ctx, waitTimeout)
	}
	return ctx, func() {}
}

// RequestVote sends the appropriate RPC to the target node.
func (s *NATSTransport) RequestVote(_ raft.ServerID, address raft.ServerAddress, request *raft.RequestVoteRequest,
	resp *raft.RequestVoteResponse,
) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	subj := fmt.Sprintf("quasar.%s.%s.request.vote", s.cacheName, address)

	var protoResp pb.CommandResponse
	if err := s.requestSmall(ctx, s.connLive, subj, pb.ToRequestVoteRequest(request), &protoResp); err != nil {
		return err
	}

	payload, err := checkRaftResponse(&protoResp, (*pb.CommandResponse).GetRequestVote)
	if err != nil {
		return err
	}
	*resp = *payload.Convert()
	return nil
}

// RequestPreVote sends the appropriate RPC to the target node.
//
// Implements raft.WithPreVote.
func (s *NATSTransport) RequestPreVote(_ raft.ServerID, address raft.ServerAddress, request *raft.RequestPreVoteRequest,
	resp *raft.RequestPreVoteResponse,
) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	subj := fmt.Sprintf("quasar.%s.%s.request.prevote", s.cacheName, address)

	var protoResp pb.CommandResponse
	if err := s.requestSmall(ctx, s.connLive, subj, pb.ToRequestPreVoteRequest(request), &protoResp); err != nil {
		return err
	}

	payload, err := checkRaftResponse(&protoResp, (*pb.CommandResponse).GetRequestPreVote)
	if err != nil {
		return err
	}
	*resp = *payload.Convert()
	return nil
}

func (s *NATSTransport) handlePreVote(ctx context.Context) func(*nats.Msg) {
	return rpcHandler(s, ctx, s.chConsume, nil, nil,
		func() *pb.RequestPreVoteRequest { return &pb.RequestPreVoteRequest{} },
		func(r *pb.RequestPreVoteRequest) interface{} { return r.Convert() },
		func(i interface{}) *pb.CommandResponse {
			resp, _ := i.(*raft.RequestPreVoteResponse)
			return &pb.CommandResponse{Resp: &pb.CommandResponse_RequestPreVote{RequestPreVote: pb.ToRequestPreVoteResponse(resp)}}
		})
}

func (s *NATSTransport) handleVote(ctx context.Context) func(*nats.Msg) {
	return rpcHandler(s, ctx, s.chConsume, nil, nil,
		func() *pb.RequestVoteRequest { return &pb.RequestVoteRequest{} },
		func(r *pb.RequestVoteRequest) interface{} { return r.Convert() },
		func(i interface{}) *pb.CommandResponse {
			resp, _ := i.(*raft.RequestVoteResponse)
			return &pb.CommandResponse{Resp: &pb.CommandResponse_RequestVote{RequestVote: pb.ToRequestVoteResponse(resp)}}
		})
}

// EncodePeer is used to serialize a peer's address.
func (s *NATSTransport) EncodePeer(_ raft.ServerID, addr raft.ServerAddress) []byte {
	return []byte(addr)
}

// DecodePeer is used to deserialize a peer's address.
func (s *NATSTransport) DecodePeer(bytes []byte) raft.ServerAddress {
	return raft.ServerAddress(bytes)
}

// SetHeartbeatHandler is used to setup a heartbeat handler
// as a fast-pass. This is to avoid head-of-line blocking from
// disk IO. If a transport does not support this, it can simply
// ignore the call, and push the heartbeat onto the Consumer channel.
//
// Implements raft.Transport.
func (s *NATSTransport) SetHeartbeatHandler(cb func(rpc raft.RPC)) {
	s.heartbeatFnLock.Lock()
	defer s.heartbeatFnLock.Unlock()
	s.heartbeatFn = cb
}

// TimeoutNow is used to start a leadership transfer to the target node.
func (s *NATSTransport) TimeoutNow(_ raft.ServerID, address raft.ServerAddress, request *raft.TimeoutNowRequest,
	resp *raft.TimeoutNowResponse,
) error {
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()

	subj := fmt.Sprintf("quasar.%s.%s.timeout.now", s.cacheName, address)

	var protoResp pb.CommandResponse
	if err := s.requestSmall(ctx, s.connLive, subj, pb.ToTimeoutNowRequest(request), &protoResp); err != nil {
		return err
	}

	payload, err := checkRaftResponse(&protoResp, (*pb.CommandResponse).GetTimeoutNow)
	if err != nil {
		return err
	}
	*resp = *payload.Convert()
	return nil
}

// SupportsPersisted reports whether this NATSTransport instance has been
// configured with a persisted-FIFO mode via WithNATSPersistedQueue. When
// false, the cache uses the synchronous Store RPC path; missing leader
// returns ErrNoLeader. When true, every Store flows through the JS
// work-queue stream and the queue itself handles leaderless windows.
func (s *NATSTransport) SupportsPersisted() bool {
	return s.queue != nil
}

// StorePersisted publishes a Store command into the JS work-queue stream
// and waits for the leader's reply via a NATS request-reply inbox.
// Returns ErrPersistedNotSupported when the transport wasn't constructed
// with WithNATSPersistedQueue.
func (s *NATSTransport) StorePersisted(ctx context.Context, command *pb.Store, opts PersistedStoreOpts) (*pb.StoreResponse, error) {
	if s.queue == nil {
		return nil, ErrPersistedNotSupported
	}
	return s.queue.publish(ctx, command, opts)
}

// StartPersistedConsumer begins draining the persisted-FIFO stream on this
// node, applying each shard's items on that shard's own puller goroutine.
// Called by the cache when this node becomes leader.
func (s *NATSTransport) StartPersistedConsumer(ctx context.Context, apply PersistedApplyFunc,
) (<-chan struct{}, error) {
	if s.queue == nil {
		return nil, ErrPersistedNotSupported
	}
	return s.queue.startConsumer(ctx, apply)
}

// StopPersistedConsumer stops the consumer started by
// StartPersistedConsumer and NAKs the in-flight item so the next leader
// picks it up without waiting for AckWait to elapse.
func (s *NATSTransport) StopPersistedConsumer() error {
	if s.queue == nil {
		return nil
	}
	return s.queue.stopConsumer()
}

func (s *NATSTransport) handleTimeoutNow(ctx context.Context) func(*nats.Msg) {
	return rpcHandler(s, ctx, s.chConsume, nil, nil,
		func() *pb.TimeoutNowRequest { return &pb.TimeoutNowRequest{} },
		func(r *pb.TimeoutNowRequest) interface{} { return r.Convert() },
		func(i interface{}) *pb.CommandResponse {
			resp, _ := i.(*raft.TimeoutNowResponse)
			return &pb.CommandResponse{Resp: &pb.CommandResponse_TimeoutNow{TimeoutNow: pb.ToTimeoutNowResponse(resp)}}
		})
}

// request sends msg on subj, splitting it across multiple NATS messages if
// it exceeds s.maxMsgSize. Use this for RPCs whose payload can grow large
// (AppendEntries, Store).
func (s *NATSTransport) request(ctx context.Context, subj string, msg, protoResp proto.Message) (int, error) {
	bts, err := proto.Marshal(msg)
	if err != nil {
		return 0, err
	}

	conn := s.connRepl
	if s.maxMsgSize < len(bts) {
		// A multi-part payload is bulk traffic, so it goes on connBulk — parts
		// AND the final part that carries the request. Both must use the same
		// connection: the receiving assembler rejects a part that does not
		// follow the previous one, and only a single TCP stream orders them.
		conn = s.connBulk
	}

	reqMsg, err := s.buildRequestMsg(conn, subj, bts)
	if err != nil {
		return 0, err
	}

	// Send the prepared message — NOT the raw bytes. The final part of a
	// multi-part request carries the request_id / pkg_part headers set
	// above; sending raw bytes would strip them, so the receiver could
	// neither validate the final part against the assembly nor detect a
	// lost middle part (RT-13042 M2).
	response, err := conn.RequestMsgWithContext(ctx, reqMsg)
	if err != nil {
		return len(reqMsg.Data), err
	}

	err = proto.Unmarshal(response.Data, protoResp)
	// fmt.Println("response data:", fmt.Sprintf("%+v", protoResp))
	return len(reqMsg.Data), err
}

// buildRequestMsg prepares the message that carries a request on subj: bts
// itself when it fits, otherwise the final part of a multi-part payload whose
// earlier parts this call has already published on conn. Both the parts and
// the returned message must be sent on the same connection — the receiving
// assembler rejects a part that does not follow the previous one, and only a
// single stream orders them.
func (s *NATSTransport) buildRequestMsg(conn *nats.Conn, subj string, bts []byte) (*nats.Msg, error) {
	reqMsg := nats.NewMsg(subj)
	if len(bts) <= s.maxMsgSize {
		reqMsg.Data = bts
		return reqMsg, nil
	}

	lastPart, requestIDStr, lastPartIndex, err := s.publishMultiPart(conn, subj, bts)
	if err != nil {
		return nil, err
	}
	reqMsg.Header.Set("request_id", requestIDStr)
	reqMsg.Header.Set("pkg_part", strconv.Itoa(lastPartIndex))
	reqMsg.Data = lastPart

	return reqMsg, nil
}

// checkRaftResponse validates the CommandResponse envelope of a raft RPC and
// returns its concrete payload. Handlers reply with CommandResponse{Error: …}
// on decode / multipart / consume failures; the raft RPC callers used to
// ignore that envelope and convert the nil oneof into a zero-valued response
// (e.g. AppendEntriesResponse{Term: 0, Success: false}) — surfacing a
// payload-level failure as an endless nextIndex-decrement retry loop, or as
// a fabricated "vote not granted at term 0", instead of an explicit
// transport error (RT-13042 M6).
func checkRaftResponse[T any](protoResp *pb.CommandResponse, get func(*pb.CommandResponse) *T) (*T, error) {
	if errStr := protoResp.GetError(); errStr != "" {
		return nil, errors.New(errStr)
	}
	payload := get(protoResp)
	if payload == nil {
		return nil, errors.New("raft rpc response missing expected payload")
	}
	return payload, nil
}

// requestSmall sends msg on conn as a single NATS message. Use this for RPCs
// whose payload is bounded by a few small fields (RequestVote, TimeoutNow,
// LatestUid, ResetCache, RemoveServer, heartbeat AppendEntries) — the
// multi-part path in request is dead code for them. conn is connLive for the
// liveness RPCs and connRepl for the cache RPCs.
func (s *NATSTransport) requestSmall(ctx context.Context, conn *nats.Conn, subj string, msg, protoResp proto.Message) error {
	bts, err := proto.Marshal(msg)
	if err != nil {
		return err
	}
	response, err := conn.RequestWithContext(ctx, subj, bts)
	if err != nil {
		return err
	}
	return proto.Unmarshal(response.Data, protoResp)
}

func (s *NATSTransport) awaitResponse(
	ctx context.Context,
	ch <-chan raft.RPCResponse,
	toProto func(interface{}) *pb.CommandResponse,
) ([]byte, error) {
	select {
	case resp := <-ch:
		protoResp := &pb.CommandResponse{}
		if resp.Response != nil {
			protoResp = toProto(resp.Response)
		}
		if resp.Error != nil {
			protoResp.Error = resp.Error.Error()
		}

		// fmt.Printf("outgoing response: %+v\n", protoResp)
		bts, err := proto.Marshal(protoResp)
		if err != nil {
			return nil, err
		}

		return bts, nil
	case <-ctx.Done():
		return nil, raft.ErrTransportShutdown
	}
}

func (s *NATSTransport) handleError(msg *nats.Msg, err error) {
	if err == nil {
		s.logger.Error("handleError: no error to handle")
		return
	}

	s.logger.Error("failed to handle request", "error", err, "subject", msg.Subject)

	resp := &pb.CommandResponse{Error: err.Error()}
	bts, err := proto.Marshal(resp)
	if err != nil {
		s.logger.Error("failed to marshal error response", "error", err, "subject", msg.Subject)
		return
	}
	if r := msg.Respond(bts); r != nil {
		s.logger.Error("failed to send error response", "error", r, "subject", msg.Subject)
		return
	}
	return
}
