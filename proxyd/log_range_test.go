package proxyd

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/semaphore"
)

func TestLogRangeBatch(t *testing.T) {
	const hash = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		if calls.Add(1) == 1 {
			assert.JSONEq(t, `{"jsonrpc":"2.0","id":1,"method":"eth_getHeaderByNumber","params":["latest"]}`, string(body))
			fmt.Fprint(w, `{"jsonrpc":"2.0","id":1,"result":{"number":"0x2710"}}`)
			return
		}
		assert.JSONEq(t, `[
            {"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]},
            {"jsonrpc":"2.0","id":3,"method":"eth_getLogs","params":[{"fromBlock":"0x1","toBlock":"0x2710","topics":[null]}]},
            {"jsonrpc":"2.0","id":5,"method":"eth_getLogs","params":[{"blockHash":"`+hash+`"}]}
        ]`, string(body))
		fmt.Fprint(w, `[{"jsonrpc":"2.0","id":2,"result":"0x2710"},{"jsonrpc":"2.0","id":3,"result":[]},{"jsonrpc":"2.0","id":5,"result":[]}]`)
	}))
	defer srv.Close()
	bg := BackendGroup{Backends: []*Backend{NewBackend("geth", srv.URL, "", semaphore.NewWeighted(1))}, maxGetLogsBlocks: 10000}
	var batch []*RPCReq
	require.NoError(t, json.Unmarshal([]byte(`[
        {"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x0","toBlock":"latest"}]},
        {"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]},
        {"jsonrpc":"2.0","id":3,"method":"eth_getLogs","params":[{"fromBlock":"0x1","topics":[null]}]},
        {"jsonrpc":"2.0","id":4,"method":"eth_getLogs","params":[{"fromBlock":"0x1","FROMBLOCK":"0x0","toBlock":"0x2710"}]},
        {"jsonrpc":"2.0","id":5,"method":"eth_getLogs","params":[{"blockHash":"`+hash+`"}]}
    ]`), &batch))
	responses, _, err := bg.Forward(context.Background(), batch, true)
	require.NoError(t, err)
	require.EqualValues(t, 2, calls.Load())
	require.Len(t, responses, len(batch))
	for i, res := range responses {
		require.Equal(t, batch[i].ID, res.ID)
		if i == 0 || i == 3 {
			require.NotNil(t, res.Error)
			require.EqualValues(t, -32602, res.Error.Code)
		} else {
			require.Nil(t, res.Error)
		}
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
