package proxyd

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/log"
	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

func TestStripXFF(t *testing.T) {
	tests := []struct {
		in, out string
	}{
		{"1.2.3, 4.5.6, 7.8.9", "1.2.3"},
		{"1.2.3,4.5.6", "1.2.3"},
		{" 1.2.3 , 4.5.6 ", "1.2.3"},
	}

	for _, test := range tests {
		actual := stripXFF(test.in)
		assert.Equal(t, test.out, actual)
	}
}

func TestLimitedHTTPClientDoLimited(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	t.Run("unlimited requests", func(t *testing.T) {
		client := &LimitedHTTPClient{
			Client:      http.Client{},
			sem:         nil,
			backendName: "test-unlimited",
		}

		req, err := http.NewRequest("GET", server.URL, nil)
		require.NoError(t, err)

		resp, err := client.DoLimited(req)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		resp.Body.Close()
	})

	t.Run("limited requests", func(t *testing.T) {
		sem := semaphore.NewWeighted(1)
		client := &LimitedHTTPClient{
			Client:      http.Client{},
			sem:         sem,
			backendName: "test-limited",
		}

		req, err := http.NewRequest("GET", server.URL, nil)
		require.NoError(t, err)

		resp, err := client.DoLimited(req)
		if resp != nil {
			defer resp.Body.Close()
		}
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)

		// Exhaust semaphore
		require.True(t, sem.TryAcquire(1))

		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		req, err = http.NewRequestWithContext(ctx, "GET", server.URL, nil)
		require.NoError(t, err)

		resp, err = client.DoLimited(req)
		if resp != nil {
			defer resp.Body.Close()
		}
		require.Error(t, err)
		require.Contains(t, err.Error(), "too many requests")
		require.Nil(t, resp)
	})
}

func TestWSProxierRequestSlotLimit(t *testing.T) {
	w := &WSProxier{requestSem: semaphore.NewWeighted(1)}

	require.True(t, w.acquireRequestSlot())
	require.False(t, w.acquireRequestSlot())

	w.releaseRequestSlot()
	require.True(t, w.acquireRequestSlot())
	w.releaseRequestSlot()
}

func TestBackendProxyWSReleasesSlotOnDialFailure(t *testing.T) {
	b := &Backend{
		Name:   "bad-ws",
		wsURL:  "://invalid",
		dialer: websocket.DefaultDialer,
		wsSem:  semaphore.NewWeighted(1),
	}

	_, err := b.ProxyWS(nil, NewStringSetFromStrings([]string{"eth_subscribe"}), 0)
	require.Error(t, err)
	require.True(t, b.wsSem.TryAcquire(1))
	b.wsSem.Release(1)
}

func TestShouldHandleWSRPCTxValidationOnlyMethod(t *testing.T) {
	srv := &Server{
		enableTxValidation:  true,
		txValidationMethods: NewTxValidationMethodSet([]string{"eth_call"}),
	}

	require.True(t, srv.shouldHandleWSRPC(&RPCReq{Method: "eth_call"}))
}

func TestClientDisconnectionFlow499(t *testing.T) {
	initialCount := getHttpResponseCodeCount("499")

	backendServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
			// Context cancelled - return immediately to simulate backend detecting cancellation
			return
		case <-time.After(100 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":"0x1","id":1}`))
		}
	}))
	defer backendServer.Close()

	backend := NewBackend("test-backend", backendServer.URL, "", semaphore.NewWeighted(1))
	require.Equal(t, []int{400, 413}, backend.allowedStatusCodes) // default allowed status codes
	backendGroup := &BackendGroup{
		Name:     "test-group",
		Backends: []*Backend{backend},
	}

	rpcMethodMappings := map[string]string{
		"eth_blockNumber": "test-group",
	}

	proxydServer, err := NewServer(
		map[string]*BackendGroup{"test-group": backendGroup},
		backendGroup,
		NewStringSetFromStrings([]string{"eth_blockNumber"}),
		rpcMethodMappings,
		1024*1024,               // maxBodySize
		map[string]string{},     // authenticatedPaths
		false,                   // publicAccess
		5*time.Second,           // timeout - longer than our test
		10,                      // maxUpstreamBatchSize
		false,                   // enableServedByHeader
		&NoopRPCCache{},         // cache
		RateLimitConfig{},       // rateLimitConfig
		SenderRateLimitConfig{}, // senderRateLimitConfig
		SenderRateLimitConfig{}, // interopSenderRateLimitConfig
		false,                   // enableRequestLog
		0,                       // maxRequestBodyLogLen
		100,                     // maxBatchSize
		func(dur time.Duration, max int, prefix string) FrontendRateLimiter {
			return NoopFrontendRateLimiter
		}, // limiterFactory
		InteropValidationConfig{},          // interopValidatingConfig
		NewFirstFilterStrategy([]string{}), // interopStrategy
		false,                              // enableTxHashLogging
		nil,                                // limExemptKeys
		TxValidationMiddlewareConfig{},     // txValidationConfig
		10*time.Second,                     // gracefulShutdownDuration
		defaultMaxConcurrentWSRPCs,         // maxConcurrentWSRPCs
	)
	require.NoError(t, err)

	reqBody := `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`

	httpReq := httptest.NewRequest("POST", "/", strings.NewReader(reqBody))
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("X-Forwarded-For", "127.0.0.1")

	ctx, cancel := context.WithCancel(httpReq.Context())
	httpReq = httpReq.WithContext(ctx)

	rr := httptest.NewRecorder()

	// Start the request in a goroutine and cancel it immediately to simulate client disconnection
	done := make(chan bool)
	go func() {
		defer func() { done <- true }()
		proxydServer.HandleRPC(rr, httpReq)
	}()

	cancel()
	<-done

	t.Logf("Response status code: %d", rr.Code)

	finalCount := getHttpResponseCodeCount("499")

	assert.Greater(t, finalCount, initialCount, "httpResponseCodesTotal should be incremented for 499 status code")
}

func TestAllowedStatusCodes(t *testing.T) {
	unhealthyBackendServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","error":{"code":-32000,"message":"backend has a foo problem"},"id":1}`))
	}))
	defer unhealthyBackendServer.Close()

	healthyBackendServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","result":"0x1","id":1}`))
	}))
	defer healthyBackendServer.Close()

	unhealthyBackend := NewBackend("test-backend-healthy", unhealthyBackendServer.URL, "", semaphore.NewWeighted(1))
	healthyBackend := NewBackend("test-backend-unhealthy", healthyBackendServer.URL, "", semaphore.NewWeighted(1))

	require.Equal(t, []int{400, 413}, healthyBackend.allowedStatusCodes) // default allowed status codes

	healthyBackend.allowedStatusCodes = []int{} // no need to explicitly allow 200
	res, err := healthyBackend.doForward(context.Background(), []*RPCReq{{ID: []byte("1"), Method: "eth_blockNumber"}}, false)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.Nil(t, res[0].Error) // denoting a successful RPC response

	res, err = unhealthyBackend.doForward(context.Background(), []*RPCReq{{ID: []byte("1"), Method: "eth_blockNumber"}}, false)
	require.Error(t, err)
	require.Nil(t, res)
	require.ErrorContains(t, err, "response code 503")

	unhealthyBackend.allowedStatusCodes = []int{503}
	res, err = unhealthyBackend.doForward(context.Background(), []*RPCReq{{ID: []byte("1"), Method: "eth_blockNumber"}}, false)
	require.NoError(t, err)
	require.NotNil(t, res)
	// denotes the RPC response holding the error
	require.NotNil(t, res[0].Error)
	require.Equal(t, -32000, res[0].Error.Code)
	require.Equal(t, "backend has a foo problem", res[0].Error.Message)
	require.Equal(t, http.StatusServiceUnavailable, res[0].Error.HTTPErrorCode)
}

func getHttpResponseCodeCount(statusCode string) float64 {
	metricFamilies, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		return 0
	}

	for _, mf := range metricFamilies {
		if mf.GetName() == "proxyd_http_response_codes_total" {
			for _, metric := range mf.GetMetric() {
				for _, label := range metric.GetLabel() {
					if label.GetName() == "status_code" && label.GetValue() == statusCode {
						return metric.GetCounter().GetValue()
					}
				}
			}
		}
	}
	return 0
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestWSProxierDisconnectLogging(t *testing.T) {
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

	backend := NewBackend("test-backend", wsBackend.URL, "ws"+strings.TrimPrefix(wsBackend.URL, "http"), semaphore.NewWeighted(10))
	group := &BackendGroup{Name: "test-group", Backends: []*Backend{backend}}
	srv, err := NewServer(
		map[string]*BackendGroup{"test-group": group}, group,
		NewStringSetFromStrings([]string{"eth_subscribe"}), map[string]string{},
		1024*1024, map[string]string{}, false, 5*time.Second, 10, false, &NoopRPCCache{},
		RateLimitConfig{}, SenderRateLimitConfig{}, SenderRateLimitConfig{},
		false, 0, 100, func(time.Duration, int, string) FrontendRateLimiter { return NoopFrontendRateLimiter },
		InteropValidationConfig{}, NewFirstFilterStrategy(nil), false, nil,
		TxValidationMiddlewareConfig{}, 10*time.Second, defaultMaxConcurrentWSRPCs,
	)
	require.NoError(t, err)

	frontend := httptest.NewServer(http.HandlerFunc(srv.HandleWS))
	defer frontend.Close()
	frontendWSURL := "ws" + strings.TrimPrefix(frontend.URL, "http")

	capture := func(t *testing.T) *syncBuffer {
		var buf syncBuffer
		prev := log.Root()
		log.SetDefault(log.NewLogger(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
		t.Cleanup(func() { log.SetDefault(prev) })
		return &buf
	}

	t.Run("client abrupt disconnect logs info without errors", func(t *testing.T) {
		logs := capture(t)
		conn, _, err := websocket.DefaultDialer.Dial(frontendWSURL, nil) // nolint:bodyclose
		require.NoError(t, err)
		<-backendConns
		require.NoError(t, conn.Close())

		require.Eventually(t, func() bool {
			return strings.Contains(logs.String(), `"msg":"WS connection closed"`)
		}, 5*time.Second, 10*time.Millisecond)
		time.Sleep(50 * time.Millisecond)
		require.NotContains(t, logs.String(), `"level":"ERROR"`)
		require.NotContains(t, logs.String(), `"level":"WARN"`)
	})

	t.Run("backend disconnect logs error and does not send normal close", func(t *testing.T) {
		logs := capture(t)
		conn, _, err := websocket.DefaultDialer.Dial(frontendWSURL, nil) // nolint:bodyclose
		require.NoError(t, err)
		defer conn.Close()
		backendConn := <-backendConns
		require.NoError(t, backendConn.Close())

		_, _, readErr := conn.ReadMessage()
		require.Error(t, readErr)
		require.False(t, websocket.IsCloseError(readErr, websocket.CloseNormalClosure), "got normal close: %v", readErr)

		require.Eventually(t, func() bool {
			return strings.Contains(logs.String(), `"level":"ERROR"`) &&
				strings.Contains(logs.String(), `"msg":"error proxying websocket"`)
		}, 5*time.Second, 10*time.Millisecond)
	})

	t.Run("backend write failure returns backend error without normal close", func(t *testing.T) {
		serverConnCh := make(chan *websocket.Conn, 1)
		pairSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if c, err := upgrader.Upgrade(w, r, nil); err == nil {
				serverConnCh <- c
			}
		}))
		defer pairSrv.Close()
		wsURL := "ws" + strings.TrimPrefix(pairSrv.URL, "http")

		clientPeer, _, err := websocket.DefaultDialer.Dial(wsURL, nil) // nolint:bodyclose
		require.NoError(t, err)
		defer clientPeer.Close()
		proxierClientConn := <-serverConnCh

		proxierBackendConn, _, err := websocket.DefaultDialer.Dial(wsURL, nil) // nolint:bodyclose
		require.NoError(t, err)
		backendPeer := <-serverConnCh
		defer backendPeer.Close()

		proxier := NewWSProxier(backend, proxierClientConn, proxierBackendConn, NewStringSetFromStrings([]string{"eth_subscribe"}), nil)
		_ = proxierBackendConn.Close()

		errC := make(chan error, 1)
		go proxier.clientPump(context.Background(), errC)
		require.NoError(t, clientPeer.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`)))

		proxyErr := <-errC
		proxier.close()
		var clientErr *wsClientError
		require.False(t, errors.As(proxyErr, &clientErr), "expected backend error, got: %v", proxyErr)

		_, _, readErr := clientPeer.ReadMessage()
		require.Error(t, readErr)
		require.False(t, websocket.IsCloseError(readErr, websocket.CloseNormalClosure), "got normal close: %v", readErr)
	})
}
