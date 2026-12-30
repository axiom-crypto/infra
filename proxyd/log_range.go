package proxyd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/rpc"
)

// Pin each tag once per upstream batch, including failed lookups. Sending numeric
// bounds prevents a moving head from widening a range after admission.
func (bg *BackendGroup) limitLogRanges(ctx context.Context, reqs []*RPCReq) ([]*RPCReq, []*indexedReqRes) {
	type result struct {
		number rpc.BlockNumber
		err    error
	}
	tags := make(map[rpc.BlockNumber]result)
	resolve := func(bound *rpc.BlockNumber) (rpc.BlockNumber, error) {
		tag := rpc.LatestBlockNumber
		if bound != nil {
			tag = *bound
		}
		if tag >= 0 {
			return tag, nil
		}
		if tag == rpc.PendingBlockNumber {
			return 0, ErrInvalidParams("pending logs are unsupported")
		}
		r, ok := tags[tag]
		if !ok {
			r.number, r.err = bg.Backends[0].logBlockNumber(ctx, tag)
			tags[tag] = r
		}
		return r.number, r.err
	}
	forward := make([]*RPCReq, 0, len(reqs))
	var rejected []*indexedReqRes
	for i, req := range reqs {
		if req.Method == "eth_getLogs" {
			if err := limitLogRange(req, bg.maxGetLogsBlocks, resolve); err != nil {
				rejected = append(rejected, &indexedReqRes{index: i, req: req, res: NewRPCErrorRes(req.ID, err)})
				continue
			}
		}
		forward = append(forward, req)
	}
	return forward, rejected
}

func (b *Backend) logBlockNumber(ctx context.Context, tag rpc.BlockNumber) (rpc.BlockNumber, error) {
	var res RPCRes
	if err := b.ForwardRPC(ctx, &res, "1", "eth_getHeaderByNumber", tag); err != nil {
		var rpcErr *RPCErr
		if errors.As(err, &rpcErr) {
			return 0, rpcErr
		}
		forwardErrorLog(err)("error resolving log range", "tag", tag, "err", err)
		return 0, ErrBackendOffline
	}
	block, _ := res.Result.(map[string]any)
	raw, _ := block["number"].(string)
	n, err := hexutil.DecodeUint64(raw)
	if err != nil || n > math.MaxInt64 {
		return 0, ErrBackendBadResponse
	}
	return rpc.BlockNumber(n), nil
}

func limitLogRange(req *RPCReq, maxBlocks uint64, resolve func(*rpc.BlockNumber) (rpc.BlockNumber, error)) error {
	// Decode the same fields as Geth, including case-insensitive JSON aliases.
	var params []*struct {
		BlockHash *common.Hash     `json:"blockHash,omitempty"`
		From      *rpc.BlockNumber `json:"fromBlock,omitempty"`
		To        *rpc.BlockNumber `json:"toBlock,omitempty"`
		Address   json.RawMessage  `json:"address,omitempty"`
		Topics    json.RawMessage  `json:"topics,omitempty"`
	}
	if err := json.Unmarshal(req.Params, &params); err != nil || len(params) != 1 || params[0] == nil {
		return ErrInvalidParams("expected one log filter")
	}
	filter := params[0]
	if filter.BlockHash != nil {
		if filter.From != nil || filter.To != nil {
			return ErrInvalidParams("blockHash cannot be combined with a block range")
		}
		return nil
	}
	from, err := resolve(filter.From)
	if err != nil {
		return err
	}
	to, err := resolve(filter.To)
	if err != nil {
		return err
	}
	if to < from {
		return ErrInvalidParams("invalid block range")
	}
	if uint64(to-from) >= maxBlocks {
		return ErrInvalidParams(fmt.Sprintf("eth_getLogs covers at most %d blocks per request", maxBlocks))
	}
	filter.From, filter.To = &from, &to
	req.Params = mustMarshalJSON(params)
	return nil
}
