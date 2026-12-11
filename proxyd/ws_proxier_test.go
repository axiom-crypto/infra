package proxyd

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/log"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

type syncLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type capturedLogRecord struct {
	Level string `json:"level"`
	Msg   string `json:"msg"`
	Err   string `json:"err"`
}

func captureLogs(t *testing.T, level slog.Level) *syncLogBuffer {
	t.Helper()
	var buf syncLogBuffer
	prev := log.Root()
	log.SetDefault(log.NewLogger(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: level})))
	t.Cleanup(func() {
		log.SetDefault(prev)
	})
	return &buf
}

func parseLogRecords(t *testing.T, raw string) []capturedLogRecord {
	t.Helper()
	var records []capturedLogRecord
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		if line == "" {
			continue
		}
		var rec capturedLogRecord
		require.NoError(t, json.Unmarshal([]byte(line), &rec), "line: %s", line)
		records = append(records, rec)
	}
	return records
}

func dialWSPair(t *testing.T) (client, server *websocket.Conn) {
	t.Helper()
	upgrader := websocket.Upgrader{}
	serverConnCh := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		serverConnCh <- conn
	}))
	t.Cleanup(srv.Close)

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	clientConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil) // nolint:bodyclose
	require.NoError(t, err)
	t.Cleanup(func() { _ = clientConn.Close() })

	serverConn := <-serverConnCh
	t.Cleanup(func() { _ = serverConn.Close() })
	return clientConn, serverConn
}

func TestWSProxierClientDisconnectClassification(t *testing.T) {
	cases := []struct {
		name   string
		action func(t *testing.T, clientPeer, backendPeer *websocket.Conn)
	}{
		{
			name: "normal close 1000",
			action: func(t *testing.T, clientPeer, _ *websocket.Conn) {
				require.NoError(t, clientPeer.WriteMessage(
					websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
				))
				_ = clientPeer.Close()
			},
		},
		{
			name: "going away 1001",
			action: func(t *testing.T, clientPeer, _ *websocket.Conn) {
				require.NoError(t, clientPeer.WriteMessage(
					websocket.CloseMessage,
					websocket.FormatCloseMessage(websocket.CloseGoingAway, ""),
				))
				_ = clientPeer.Close()
			},
		},
		{
			name: "abrupt disconnect",
			action: func(t *testing.T, clientPeer, _ *websocket.Conn) {
				_ = clientPeer.Close()
			},
		},
		{
			name: "client gone while backend pushes message",
			action: func(t *testing.T, clientPeer, backendPeer *websocket.Conn) {
				_ = clientPeer.Close()
				_ = backendPeer.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","method":"eth_subscription","params":{}}`))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			warnLogs := captureLogs(t, slog.LevelWarn)

			clientPeer, proxierClientConn := dialWSPair(t)
			proxierBackendConn, backendPeer := dialWSPair(t)

			// Keep backendPeer reading so it echoes close frames back to proxyd,
			// exercising the concurrent backendPump shutdown race.
			go func() {
				for {
					if _, _, err := backendPeer.ReadMessage(); err != nil {
						return
					}
				}
			}()

			proxier := NewWSProxier(
				&Backend{Name: "test-backend"},
				proxierClientConn,
				proxierBackendConn,
				NewStringSetFromStrings([]string{"eth_subscribe"}),
				nil,
			)

			errCh := make(chan error, 1)
			go func() {
				errCh <- proxier.Proxy(context.Background())
			}()

			tc.action(t, clientPeer, backendPeer)

			select {
			case err := <-errCh:
				require.Error(t, err)
				require.True(t, isWSClientError(err), "expected client error, got: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("Proxy did not return")
			}

			// Give the peer pump a moment to unwind before checking for spurious error logs.
			time.Sleep(50 * time.Millisecond)
			require.Empty(t, warnLogs.String())
		})
	}
}

func TestWSProxierAsyncRPCClientDisconnect(t *testing.T) {
	warnLogs := captureLogs(t, slog.LevelWarn)

	clientPeer, proxierClientConn := dialWSPair(t)
	proxierBackendConn, backendPeer := dialWSPair(t)
	go func() {
		for {
			if _, _, err := backendPeer.ReadMessage(); err != nil {
				return
			}
		}
	}()

	started := make(chan struct{})
	release := make(chan struct{})
	doneRPC := make(chan struct{})

	proxier := NewWSProxier(
		&Backend{Name: "test-backend"},
		proxierClientConn,
		proxierBackendConn,
		NewStringSetFromStrings([]string{"eth_blockNumber"}),
		nil,
	)
	proxier.requestHandler = func(req *RPCReq) bool { return true }
	proxier.requestProcessor = func(ctx context.Context, req *RPCReq) *RPCRes {
		close(started)
		<-release
		defer close(doneRPC)
		return NewRPCRes(req.ID, "0x1")
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- proxier.Proxy(context.Background())
	}()

	require.NoError(t, clientPeer.WriteMessage(
		websocket.TextMessage,
		[]byte(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`),
	))
	<-started

	// Client disconnects before the async RPC finishes.
	_ = clientPeer.Close()

	select {
	case err := <-errCh:
		require.Error(t, err)
		require.True(t, isWSClientError(err), "expected client error, got: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("Proxy did not return")
	}

	// Let processClientRPC attempt to write its response onto the closed clientConn.
	close(release)
	<-doneRPC
	time.Sleep(50 * time.Millisecond)
	require.Empty(t, warnLogs.String())
}

func TestWSProxierBackendFailureClassification(t *testing.T) {
	t.Run("backend abrupt disconnect", func(t *testing.T) {
		warnLogs := captureLogs(t, slog.LevelWarn)

		clientPeer, proxierClientConn := dialWSPair(t)
		proxierBackendConn, backendPeer := dialWSPair(t)
		go func() {
			for {
				if _, _, err := clientPeer.ReadMessage(); err != nil {
					return
				}
			}
		}()

		proxier := NewWSProxier(
			&Backend{Name: "test-backend"},
			proxierClientConn,
			proxierBackendConn,
			NewStringSetFromStrings([]string{"eth_subscribe"}),
			nil,
		)

		errCh := make(chan error, 1)
		go func() {
			errCh <- proxier.Proxy(context.Background())
		}()

		_ = backendPeer.Close()

		select {
		case err := <-errCh:
			require.Error(t, err)
			require.False(t, isWSClientError(err), "expected backend error, got client error: %v", err)
		case <-time.After(5 * time.Second):
			t.Fatal("Proxy did not return")
		}

		time.Sleep(50 * time.Millisecond)
		require.Empty(t, warnLogs.String())
	})

	t.Run("backend disconnect when client close write also fails", func(t *testing.T) {
		warnLogs := captureLogs(t, slog.LevelWarn)

		_, proxierClientConn := dialWSPair(t)
		proxierBackendConn, backendPeer := dialWSPair(t)

		proxier := NewWSProxier(
			&Backend{Name: "test-backend"},
			proxierClientConn,
			proxierBackendConn,
			NewStringSetFromStrings([]string{"eth_subscribe"}),
			nil,
		)

		// Close clientConn first so finishBackendErr's close-frame write fails;
		// the initiating backend error must still be returned unwrapped with no
		// spurious error log from writing the close frame.
		errC := make(chan error, 1)
		_ = proxierClientConn.Close()
		_ = backendPeer.Close()
		proxier.backendPump(context.Background(), errC)

		err := <-errC
		require.Error(t, err)
		require.False(t, isWSClientError(err), "expected backend error, got client error: %v", err)
		require.Empty(t, warnLogs.String())
	})
}

func TestHandleWSDisconnectLogging(t *testing.T) {
	upgrader := websocket.Upgrader{}
	backendConns := make(chan *websocket.Conn, 8)
	wsBackend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		backendConns <- conn
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	}))
	defer wsBackend.Close()

	wsBackendURL := "ws" + strings.TrimPrefix(wsBackend.URL, "http")
	backend := NewBackend("test-backend", wsBackend.URL, wsBackendURL, semaphore.NewWeighted(10))
	backendGroup := &BackendGroup{
		Name:     "test-group",
		Backends: []*Backend{backend},
	}

	proxydServer, err := NewServer(
		map[string]*BackendGroup{"test-group": backendGroup},
		backendGroup,
		NewStringSetFromStrings([]string{"eth_subscribe"}),
		map[string]string{},
		1024*1024,
		map[string]string{},
		false,
		5*time.Second,
		10,
		false,
		&NoopRPCCache{},
		RateLimitConfig{},
		SenderRateLimitConfig{},
		SenderRateLimitConfig{},
		false,
		0,
		100,
		func(dur time.Duration, max int, prefix string) FrontendRateLimiter {
			return NoopFrontendRateLimiter
		},
		InteropValidationConfig{},
		NewFirstFilterStrategy([]string{}),
		false,
		nil,
		TxValidationMiddlewareConfig{},
		10*time.Second,
		defaultMaxConcurrentWSRPCs,
	)
	require.NoError(t, err)

	frontend := httptest.NewServer(http.HandlerFunc(proxydServer.HandleWS))
	defer frontend.Close()
	frontendWSURL := "ws" + strings.TrimPrefix(frontend.URL, "http")

	t.Run("client abrupt disconnect logs info only", func(t *testing.T) {
		logs := captureLogs(t, slog.LevelInfo)

		conn, _, err := websocket.DefaultDialer.Dial(frontendWSURL, nil) // nolint:bodyclose
		require.NoError(t, err)
		<-backendConns

		require.NoError(t, conn.Close())

		require.Eventually(t, func() bool {
			return strings.Contains(logs.String(), `"WS connection closed"`)
		}, 5*time.Second, 10*time.Millisecond)

		time.Sleep(50 * time.Millisecond)
		for _, rec := range parseLogRecords(t, logs.String()) {
			require.NotEqual(t, slog.LevelError.String(), rec.Level, "unexpected error log: %+v", rec)
			require.NotEqual(t, slog.LevelWarn.String(), rec.Level, "unexpected warn log: %+v", rec)
		}
	})

	t.Run("backend disconnect logs error", func(t *testing.T) {
		logs := captureLogs(t, slog.LevelInfo)

		conn, _, err := websocket.DefaultDialer.Dial(frontendWSURL, nil) // nolint:bodyclose
		require.NoError(t, err)
		defer conn.Close()
		backendConn := <-backendConns

		require.NoError(t, backendConn.Close())

		require.Eventually(t, func() bool {
			return strings.Contains(logs.String(), `"error proxying websocket"`)
		}, 5*time.Second, 10*time.Millisecond)

		var foundError bool
		for _, rec := range parseLogRecords(t, logs.String()) {
			if rec.Msg == "error proxying websocket" {
				require.Equal(t, slog.LevelError.String(), rec.Level)
				foundError = true
			}
		}
		require.True(t, foundError, "expected error proxying websocket log, got: %s", logs.String())
	})
}
