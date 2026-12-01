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

// connectFailLogger records nsqd logs and signals when the first lookupd
// connection attempt has failed.
type connectFailLogger struct {
	t      *testing.T
	failed chan struct{}
	once   sync.Once
}

func (l *connectFailLogger) Output(_ int, s string) error {
	l.t.Log(s)
	if strings.Contains(s, "failed to start connection") {
		l.once.Do(func() { close(l.failed) })
	}
	return nil
}

// TestLookupdRetryInitialConnect starts nsqd against a lookupd address that is
// not listening, then starts nsqlookupd and expects nsqd to register. The peer
// stays in the lookup set so the next REGISTER (or heartbeat) reconnects, as
// v1.3.0 did.
func TestLookupdRetryInitialConnect(t *testing.T) {
	opts := NewOptions()
	opts.Logger = &connectFailLogger{t: t, failed: make(chan struct{})}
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

	// Reserve the lookupd port only after nsqd has bound its own listeners so
	// the address stays closed until lookupd is started below.
	lookupLn, err := net.Listen("tcp", "127.0.0.1:0")
	test.Nil(t, err)
	lookupAddr := lookupLn.Addr().String()
	test.Nil(t, lookupLn.Close())

	opts.NSQLookupdTCPAddresses = []string{lookupAddr}
	nsqd.swapOpts(opts)

	go func() {
		if err := nsqd.Main(); err != nil {
			panic(err)
		}
	}()

	logger := opts.Logger.(*connectFailLogger)
	select {
	case <-logger.failed:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for the initial lookupd connection to fail")
	}

	lopts := nsqlookupd.NewOptions()
	lopts.Logger = test.NewTestLogger(t)
	lopts.BroadcastAddress = "127.0.0.1"
	lopts.TCPAddress = lookupAddr
	lopts.HTTPAddress = "127.0.0.1:0"
	lookupd, err := nsqlookupd.New(lopts)
	test.Nil(t, err)
	defer lookupd.Exit()
	go func() {
		if err := lookupd.Main(); err != nil {
			panic(err)
		}
	}()

	// Wait until lookupd is accepting TCP before asking nsqd to register, so the
	// REGISTER reconnect is not racing lookupd startup. The probe is closed
	// immediately; nsqd opens its own connection afterwards.
	deadline := time.Now().Add(2 * time.Second)
	for {
		conn, dialErr := net.DialTimeout("tcp", lookupAddr, 50*time.Millisecond)
		if dialErr == nil {
			_ = conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("nsqlookupd did not accept connections: %s", dialErr)
		}
		time.Sleep(10 * time.Millisecond)
	}

	topicName := fmt.Sprintf("lookupretry%d", time.Now().UnixNano())
	topic := nsqd.GetTopic(topicName)

	client := http_api.NewClient(nil, ConnectTimeout, RequestTimeout)
	endpoint := fmt.Sprintf("http://%s/lookup?topic=%s", lookupd.RealHTTPAddr(), topicName)
	var lr struct {
		Producers []struct {
			BroadcastAddress string `json:"broadcast_address"`
			TCPPort          int    `json:"tcp_port"`
		} `json:"producers"`
	}
	deadline = time.Now().Add(2 * time.Second)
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
		// REGISTER is what reconnects a peer left disconnected by the failed
		// initial dial. Retry it on a short interval instead of waiting for
		// the 15s heartbeat.
		nsqd.Notify(topic, false)
		time.Sleep(10 * time.Millisecond)
	}
	test.Equal(t, "127.0.0.1", lr.Producers[0].BroadcastAddress)
	test.Equal(t, nsqd.RealTCPAddr().(*net.TCPAddr).Port, lr.Producers[0].TCPPort)
}
