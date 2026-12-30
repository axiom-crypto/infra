package proxyd

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

func TestLogRangeBatch(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var req RPCReq
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Method != "eth_getHeaderByNumber" || string(req.Params) != `["latest"]` {
			t.Errorf("unexpected tag lookup %q: %v", req.Method, err)
		}
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":{"number":"0x2710"}}`)
	}))
	defer srv.Close()
	bg := BackendGroup{Backends: []*Backend{NewBackend("geth", srv.URL, "", semaphore.NewWeighted(1))}, maxGetLogsBlocks: 10000}
	logReq := func(id, params string) *RPCReq {
		return &RPCReq{Method: "eth_getLogs", ID: json.RawMessage(id), Params: json.RawMessage(params)}
	}
	head := &RPCReq{Method: "eth_blockNumber", ID: json.RawMessage("2")}
	hash := logReq("5", `[{"blockHash":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]`)
	forward, rejected := bg.limitLogRanges(context.Background(), []*RPCReq{
		logReq("1", `[{"fromBlock":"0x0","toBlock":"latest"}]`),
		head,
		logReq("3", `[{"fromBlock":"0x1","topics":[null]}]`),
		logReq("4", `[{"fromBlock":"0x1","FROMBLOCK":"0x0","toBlock":"0x2710"}]`),
		hash,
	})
	require.EqualValues(t, 1, calls.Load())
	require.Len(t, forward, 3)
	require.Same(t, head, forward[0])
	require.JSONEq(t, `[{"fromBlock":"0x1","toBlock":"0x2710","topics":[null]}]`, string(forward[1].Params))
	require.Same(t, hash, forward[2])
	require.Len(t, rejected, 2)
	for i, index := range []int{0, 3} {
		require.Equal(t, index, rejected[i].index)
		require.Equal(t, fmt.Sprint(index+1), string(rejected[i].res.ID))
		require.EqualValues(t, -32602, rejected[i].res.Error.Code)
	}
}

func TestLogRangeRejectsInvalidFilters(t *testing.T) {
	bg := BackendGroup{maxGetLogsBlocks: 10000}
	for _, params := range []string{`[]`, `[null]`, `[{},{}]`, `[{"fromBlock":"0x2","toBlock":"0x1"}]`, `[{"fromBlock":"pending"}]`, `[{"blockHash":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","toBlock":"0x1"}]`} {
		req := &RPCReq{Method: "eth_getLogs", Params: json.RawMessage(params)}
		forward, rejected := bg.limitLogRanges(context.Background(), []*RPCReq{req})
		require.Empty(t, forward, params)
		require.Len(t, rejected, 1, params)
		require.EqualValues(t, -32602, rejected[0].res.Error.Code)
	}
}

func TestLogRangeLookupError(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"unavailable header"}}`)
	}))
	defer srv.Close()
	bg := BackendGroup{Backends: []*Backend{NewBackend("geth", srv.URL, "", semaphore.NewWeighted(1))}, maxGetLogsBlocks: 10000}
	req := &RPCReq{Method: "eth_getLogs", Params: json.RawMessage(`[{"fromBlock":"0x1","toBlock":"safe"}]`)}
	forward, rejected := bg.limitLogRanges(context.Background(), []*RPCReq{req, req})
	require.EqualValues(t, 1, calls.Load())
	require.Empty(t, forward)
	require.Len(t, rejected, 2)
	for _, r := range rejected {
		require.EqualValues(t, -32000, r.res.Error.Code)
	}
}
