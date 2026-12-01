package nsqd

import (
	"fmt"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nsqio/nsq/internal/http_api"
	"github.com/nsqio/nsq/internal/test"
	"github.com/nsqio/nsq/nsqlookupd"
)

// connectFailLogger records nsqd logs and signals lookup connect failures.
type connectFailLogger struct {
	t           *testing.T
	mu          sync.Mutex
	failed      chan struct{}
	topic       string
	topicFailed chan struct{}
}

func newConnectFailLogger(t *testing.T) *connectFailLogger {
	return &connectFailLogger{t: t, failed: make(chan struct{})}
}

func (l *connectFailLogger) Output(_ int, s string) error {
	l.t.Log(s)
	l.mu.Lock()
	defer l.mu.Unlock()
	if strings.Contains(s, "failed to start connection") {
		closeOpen(l.failed)
	}
	if l.topic != "" && strings.HasPrefix(s, "ERROR:") && strings.Contains(s, "REGISTER "+l.topic) {
		closeOpen(l.topicFailed)
	}
	return nil
}

func closeOpen(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

func (l *connectFailLogger) rearm() {
	l.mu.Lock()
	l.failed = make(chan struct{})
	l.mu.Unlock()
}

func (l *connectFailLogger) waitConnect(t *testing.T) {
	l.mu.Lock()
	ch := l.failed
	l.mu.Unlock()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the initial lookupd connection to fail")
	}
}

func (l *connectFailLogger) armTopic(topic string) {
	l.mu.Lock()
	l.topic = topic
	l.topicFailed = make(chan struct{})
	l.mu.Unlock()
}

func (l *connectFailLogger) waitTopic(t *testing.T) {
	l.mu.Lock()
	ch := l.topicFailed
	l.mu.Unlock()
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the pre-lookupd REGISTER to fail")
	}
}

// dropListener owns a TCP port and closes every accepted connection so the
// dial fails before IDENTIFY. Holding the port keeps another test from binding
// it while nsqd records the failed peer and creates its topic.
type dropListener struct {
	ln   net.Listener
	done chan struct{}
	once sync.Once
}

func listenDrop(t *testing.T) *dropListener {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	test.Nil(t, err)
	d := &dropListener{ln: ln, done: make(chan struct{})}
	go func() {
		defer close(d.done)
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	return d
}

func (d *dropListener) Addr() string { return d.ln.Addr().String() }

func (d *dropListener) Close() {
	d.once.Do(func() {
		_ = d.ln.Close()
		<-d.done
	})
}

func retargetLookupd(n *NSQD, addr string) {
	cur := *n.getOpts()
	cur.NSQLookupdTCPAddresses = []string{addr}
	n.swapOpts(&cur)
	n.triggerOptsNotification()
}

// TestLookupdRetryInitialConnect starts nsqd before nsqlookupd is listening.
// The topic is created while that dial still fails, so GetTopic does not read
// lp.Info during the reconnect's json.Unmarshal, and the later connect
// re-REGISTERs the topic.
func TestLookupdRetryInitialConnect(t *testing.T) {
	logger := newConnectFailLogger(t)
	opts := NewOptions()
	opts.Logger = logger
	opts.TCPAddress = "127.0.0.1:0"
	opts.HTTPAddress = "127.0.0.1:0"
	opts.HTTPSAddress = "127.0.0.1:0"
	opts.BroadcastAddress = "127.0.0.1"
	tmpDir, err := os.MkdirTemp("", "nsq-test-")
	test.Nil(t, err)
	opts.DataPath = tmpDir
	defer func() { _ = os.RemoveAll(opts.DataPath) }()

	nsqd, err := New(opts)
	test.Nil(t, err)
	defer nsqd.Exit()

	held := listenDrop(t)
	defer func() { held.Close() }()
	opts.NSQLookupdTCPAddresses = []string{held.Addr()}
	nsqd.swapOpts(opts)

	go func() {
		if err := nsqd.Main(); err != nil {
			panic(err)
		}
	}()

	logger.waitConnect(t)
	waitForLookupPeers(t, nsqd, 1)

	topicName := fmt.Sprintf("lookupretry%d", time.Now().UnixNano())
	logger.armTopic(topicName)
	topic := nsqd.GetTopic(topicName)
	logger.waitTopic(t)

	lookupd := startLookupd(t, nsqd, logger, &held)
	defer lookupd.Exit()

	waitUntilAccept(t, lookupd.RealTCPAddr().String())

	client := http_api.NewClient(nil, ConnectTimeout, RequestTimeout)
	endpoint := fmt.Sprintf("http://%s/lookup?topic=%s", lookupd.RealHTTPAddr(), topicName)
	var lr struct {
		Producers []struct {
			BroadcastAddress string `json:"broadcast_address"`
			TCPPort          int    `json:"tcp_port"`
		} `json:"producers"`
	}
	deadline := time.Now().Add(2 * time.Second)
	var lastErr error
	for {
		lastErr = client.GETV1(endpoint, &lr)
		if lastErr == nil && len(lr.Producers) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("nsqd did not register %s with nsqlookupd after the initial connect failed: last error: %v producers: %d",
				topicName, lastErr, len(lr.Producers))
		}
		// REGISTER reconnects the peer left disconnected by the failed dial
		// and re-sends the topic that was created while lookupd was down.
		nsqd.Notify(topic, false)
		time.Sleep(10 * time.Millisecond)
	}
	test.Equal(t, "127.0.0.1", lr.Producers[0].BroadcastAddress)
	test.Equal(t, nsqd.RealTCPAddr().(*net.TCPAddr).Port, lr.Producers[0].TCPPort)
}

func waitForLookupPeers(t *testing.T, nsqd *NSQD, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		peers := nsqd.lookupPeers.Load().([]*lookupPeer)
		if len(peers) == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("lookup peer count = %d, want %d", len(peers), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func waitUntilAccept(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, 50*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("nsqlookupd did not accept connections: %s", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// startLookupd releases the dropping listener and binds nsqlookupd there.
// If that port was taken, nsqd is pointed at a fresh port and the dial is
// allowed to fail again before the next bind.
func startLookupd(t *testing.T, n *NSQD, logger *connectFailLogger, held **dropListener) *nsqlookupd.NSQLookupd {
	t.Helper()
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		if attempt > 0 {
			*held = listenDrop(t)
			logger.rearm()
			retargetLookupd(n, (*held).Addr())
			logger.waitConnect(t)
		}
		addr := (*held).Addr()
		(*held).Close()

		lopts := nsqlookupd.NewOptions()
		lopts.Logger = test.NewTestLogger(t)
		lopts.BroadcastAddress = "127.0.0.1"
		lopts.TCPAddress = addr
		lopts.HTTPAddress = "127.0.0.1:0"
		lookupd, err := nsqlookupd.New(lopts)
		if err == nil {
			go func() {
				if err := lookupd.Main(); err != nil {
					panic(err)
				}
			}()
			return lookupd
		}
		lastErr = err
		t.Logf("nsqlookupd bind %s failed: %s", addr, err)
	}
	t.Fatalf("nsqlookupd did not start: %s", lastErr)
	return nil
}
