// Copyright 2026 The go-ethereum Authors
// This file is part of the go-ethereum library.
//
// The go-ethereum library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The go-ethereum library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the go-ethereum library. If not, see <http://www.gnu.org/licenses/>.

package miner

import (
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/types"
)

func TestPendingSnapshotFeedPublishesZeroLogRevertAtomically(t *testing.T) {
	stateDB, err := state.New(types.EmptyRootHash, state.NewDatabaseForTesting())
	if err != nil {
		t.Fatal(err)
	}
	to := common.HexToAddress("0x1001")
	tx := types.NewTx(&types.LegacyTx{
		Nonce: 1, GasPrice: big.NewInt(1), Gas: 100_000, To: &to,
	})
	receipt := &types.Receipt{
		Type: tx.Type(), Status: types.ReceiptStatusFailed, TxHash: tx.Hash(), Logs: nil,
	}
	env := &environment{
		header: &types.Header{
			ParentHash: common.HexToHash("0x1234"), Number: big.NewInt(100), GasLimit: 30_000_000,
		},
		txs:      []*types.Transaction{tx},
		receipts: types.Receipts{receipt},
		state:    stateDB,
	}
	w := new(worker)
	updates := make(chan struct{}, 1)
	sub := w.pendingSnapshotFeed.Subscribe(updates)
	defer sub.Unsubscribe()

	w.updateSnapshot(env)
	select {
	case <-updates:
	case <-time.After(time.Second):
		t.Fatal("zero-log reverted snapshot did not publish a doorbell")
	}

	block, receipts, _ := w.pending()
	if block == nil || len(block.Transactions()) != 1 || block.Transactions()[0].Hash() != tx.Hash() {
		t.Fatalf("pending block was not atomically visible: %#v", block)
	}
	if len(receipts) != 1 || receipts[0].TxHash != tx.Hash() || receipts[0].Status != types.ReceiptStatusFailed || len(receipts[0].Logs) != 0 {
		t.Fatalf("pending receipts were not atomically visible: %+v", receipts)
	}
}
