package server

import (
	"crypto/ecdsa"
	"encoding/json"
	"math/big"
	"strings"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/crypto/kzg4844"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/trie"
	"github.com/holiman/uint256"
)

func TestBuildPendingSnapshotPreservesCandidateOrderAndOutcomes(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	to := common.HexToAddress("0x1001")
	legacy := signPendingTestTx(t, key, types.NewTx(&types.LegacyTx{
		Nonce: 1, GasPrice: big.NewInt(25), Gas: 100_000, To: &to, Value: big.NewInt(1),
	}))
	dynamic := signPendingTestTx(t, key, types.NewTx(&types.DynamicFeeTx{
		ChainID: params.TestChainConfig.ChainID, Nonce: 2, GasTipCap: big.NewInt(3),
		GasFeeCap: big.NewInt(40), Gas: 100_000, To: &to, Value: big.NewInt(2),
	}))
	contractCreation := signPendingTestTx(t, key, types.NewTx(&types.LegacyTx{
		Nonce: 3, GasPrice: big.NewInt(30), Gas: 150_000, Data: []byte{1, 2, 3},
	}))

	pool := common.HexToAddress("0x2002")
	receipts := types.Receipts{
		pendingTestReceipt(legacy, types.ReceiptStatusSuccessful),
		pendingTestReceipt(dynamic, types.ReceiptStatusFailed),
		pendingTestReceipt(contractCreation, types.ReceiptStatusSuccessful, &types.Log{
			Address: pool,
			Topics:  []common.Hash{uniswapV2SyncTopicHash},
			Data:    make([]byte, 64),
			TxHash:  common.HexToHash("0xdead"),
		}),
	}
	receipts[0].GasUsed = 21_000
	receipts[0].EffectiveGasPrice = big.NewInt(25)
	receipts[1].GasUsed = 42_000
	receipts[1].EffectiveGasPrice = big.NewInt(13)
	receipts[2].GasUsed = 60_000
	receipts[2].EffectiveGasPrice = big.NewInt(30)
	block := pendingTestBlock([]*types.Transaction{legacy, dynamic, contractCreation}, receipts)
	msg, err := buildPendingSnapshot(block, receipts, params.TestChainConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	if msg.ProtocolVersion != 1 || msg.FrameKind != "replace" {
		t.Fatalf("protocol = (%d, %q)", msg.ProtocolVersion, msg.FrameKind)
	}
	if msg.ParentHash != strings.ToLower(block.ParentHash().Hex()) || msg.ParentNumber != 99 || msg.BlockNumber != 100 {
		t.Fatalf("block identity = parent %s/%d candidate %d", msg.ParentHash, msg.ParentNumber, msg.BlockNumber)
	}
	if len(msg.Transactions) != 3 {
		t.Fatalf("transactions = %d, want 3 (including no-log and failed)", len(msg.Transactions))
	}
	for i, tx := range []*types.Transaction{legacy, dynamic, contractCreation} {
		meta := msg.Transactions[i]
		if meta.Hash != strings.ToLower(tx.Hash().Hex()) {
			t.Fatalf("transaction %d hash = %s, want %s", i, meta.Hash, tx.Hash())
		}
		raw, err := hexutil.Decode(meta.Raw)
		if err != nil {
			t.Fatalf("transaction %d raw: %v", i, err)
		}
		var decoded types.Transaction
		if err := decoded.UnmarshalBinary(raw); err != nil {
			t.Fatalf("transaction %d decode: %v", i, err)
		}
		if decoded.Hash() != tx.Hash() {
			t.Fatalf("transaction %d raw hash = %s, want %s", i, decoded.Hash(), tx.Hash())
		}
	}
	if msg.Transactions[0].GasPrice != "0x19" || msg.Transactions[0].MaxFeePerGas != "0x19" || msg.Transactions[0].MaxPriorityFeePerGas != "0x19" {
		t.Fatalf("legacy gas fields = %+v", msg.Transactions[0])
	}
	if msg.Transactions[0].Type != types.LegacyTxType || msg.Transactions[0].Gas != 100_000 || msg.Transactions[0].Value != "0x1" || msg.Transactions[0].ChainID != "0x1" || msg.Transactions[0].To == nil || *msg.Transactions[0].To != strings.ToLower(to.Hex()) {
		t.Fatalf("legacy typed metadata = %+v", msg.Transactions[0])
	}
	if msg.Transactions[0].From != strings.ToLower(crypto.PubkeyToAddress(key.PublicKey).Hex()) || msg.Transactions[0].Nonce != 1 || msg.Transactions[0].Status != types.ReceiptStatusSuccessful || msg.Transactions[0].GasUsed != 21_000 || msg.Transactions[0].EffectiveGasPrice != "0x19" {
		t.Fatalf("legacy sender/receipt metadata = %+v", msg.Transactions[0])
	}
	if msg.Transactions[1].GasPrice != "0x28" || msg.Transactions[1].MaxFeePerGas != "0x28" || msg.Transactions[1].MaxPriorityFeePerGas != "0x3" {
		t.Fatalf("dynamic gas fields = %+v", msg.Transactions[1])
	}
	if msg.Transactions[1].Status != types.ReceiptStatusFailed || msg.Transactions[1].GasUsed != 42_000 || msg.Transactions[1].EffectiveGasPrice != "0xd" {
		t.Fatalf("reverted transaction receipt metadata = %+v", msg.Transactions[1])
	}
	if msg.Transactions[2].To != nil {
		t.Fatalf("contract creation to = %v, want null", msg.Transactions[2].To)
	}
	if len(msg.TxHashes) != 1 || msg.TxHashes[0] != contractCreation.Hash().Hex() || msg.Addresses[0] != pool.Hex() {
		t.Fatalf("modeled rows = hashes %v addresses %v", msg.TxHashes, msg.Addresses)
	}
	if msg.Topics[0] != uniswapV2SyncTopicHash.Hex() || len(msg.AllTopics[0]) != 1 || msg.AllTopics[0][0] != uniswapV2SyncTopicHash.Hex() || len(msg.Datas[0]) != 2+64*2 || msg.Removed[0] {
		t.Fatalf("modeled row wire fields = topic %v allTopics %v data %v removed %v", msg.Topics, msg.AllTopics, msg.Datas, msg.Removed)
	}
	if len(msg.SnapshotID) != 66 || !strings.HasPrefix(msg.SnapshotID, "0x") {
		t.Fatalf("snapshotId = %q", msg.SnapshotID)
	}
	again, err := buildPendingSnapshot(block, receipts, params.TestChainConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	if again.SnapshotID != msg.SnapshotID {
		t.Fatalf("snapshot IDs differ for identical content: %s != %s", again.SnapshotID, msg.SnapshotID)
	}
}

func TestBuildPendingSnapshotExportsPerTransactionGuards(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	to := common.HexToAddress("0x1001")
	tx := signPendingTestTx(t, key, types.NewTx(&types.LegacyTx{
		Nonce: 1, GasPrice: big.NewInt(25), Gas: 500_000, To: &to,
	}))
	v3Pool := common.HexToAddress("0x3003")
	curvePool := common.HexToAddress("0x4004")
	balancerV2Pool := common.HexToAddress("0x4504")
	balancerV3Pool := common.HexToAddress("0x4604")
	balancerPoolID := common.HexToHash("0x5005000000000000000000000000000000000000000000000000000000000001")
	receipt := pendingTestReceipt(tx, types.ReceiptStatusSuccessful,
		pendingTestLog(tx, v3Pool, "Mint(address,address,int24,int24,uint128,uint256,uint256)"),
		pendingTestLog(tx, curvePool, "TokenExchange(address,int128,uint256,int128,uint256)"),
		&types.Log{
			Address: balancerV2Vault,
			Topics:  []common.Hash{balancerV2SwapTopicHash, balancerPoolID},
			Data:    make([]byte, 128),
			TxHash:  tx.Hash(),
		},
		pendingTestLog(tx, balancerV2Vault, "PausedStateChanged(bool)"),
		pendingTestLog(tx, balancerV2Pool, "SwapFeePercentageChanged(uint256)"),
		&types.Log{
			Address: balancerV3Vault,
			Topics: []common.Hash{
				eventTopicHash("LiquidityAdded(address,address,uint8,uint256,uint256[],uint256[])"),
				common.BytesToHash(balancerV3Pool.Bytes()),
			},
			TxHash: tx.Hash(),
		},
	)
	receipts := types.Receipts{receipt}
	msg, err := buildPendingSnapshot(pendingTestBlock([]*types.Transaction{tx}, receipts), receipts, params.TestChainConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	keyHash := strings.ToLower(tx.Hash().Hex())
	for _, want := range []string{
		strings.ToLower(v3Pool.Hex()), strings.ToLower(curvePool.Hex()), strings.ToLower(balancerPoolID.Hex()),
		strings.ToLower(balancerV2Pool.Hex()), strings.ToLower(balancerV3Pool.Hex()),
	} {
		if !containsFoldedString(msg.BlockedPoolIDsByTx[keyHash], want) {
			t.Fatalf("blocked pools %v missing %s", msg.BlockedPoolIDsByTx[keyHash], want)
		}
	}
	if got := msg.BlockedExchangeLikesByTx[keyHash]; len(got) != 1 || got[0] != strings.ToLower(balancerV2ExchangeLike) {
		t.Fatalf("blocked exchange families = %v", got)
	}
	if len(msg.TxHashes) != 1 || msg.TxHashes[0] != tx.Hash().Hex() {
		t.Fatalf("Balancer swap modeled row hashes = %v", msg.TxHashes)
	}
	if got := msg.AllTopics[0]; len(got) != 2 || !strings.EqualFold(got[1], balancerPoolID.Hex()) {
		t.Fatalf("Balancer modeled topics = %v", got)
	}
}

func TestPendingRawSignedTransactionRequiresBlobSidecar(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	var blob kzg4844.Blob
	commitment, err := kzg4844.BlobToCommitment(&blob)
	if err != nil {
		t.Fatal(err)
	}
	proof, err := kzg4844.ComputeBlobProof(&blob, commitment)
	if err != nil {
		t.Fatal(err)
	}
	sidecar := types.NewBlobTxSidecar(
		types.BlobSidecarVersion0,
		[]kzg4844.Blob{blob},
		[]kzg4844.Commitment{commitment},
		[]kzg4844.Proof{proof},
	)
	blobTx := types.MustSignNewTx(key, types.NewCancunSigner(big.NewInt(1)), &types.BlobTx{
		ChainID:    uint256.NewInt(1),
		Nonce:      1,
		GasTipCap:  uint256.NewInt(2),
		GasFeeCap:  uint256.NewInt(20),
		Gas:        100_000,
		To:         common.HexToAddress("0x9000"),
		Value:      uint256.NewInt(0),
		BlobFeeCap: uint256.NewInt(3),
		BlobHashes: sidecar.BlobHashes(),
	})
	if _, err := pendingRawSignedTransaction(blobTx, nil); err == nil {
		t.Fatal("blob transaction without a pool lookup was accepted")
	}
	if _, err := pendingRawSignedTransaction(blobTx, func(common.Hash) *types.Transaction { return blobTx }); err == nil {
		t.Fatal("sidecar-stripped pool transaction was accepted")
	}
	poolTx := blobTx.WithBlobTxSidecar(sidecar)
	raw, err := pendingRawSignedTransaction(blobTx, func(hash common.Hash) *types.Transaction {
		if hash != blobTx.Hash() {
			t.Fatalf("lookup hash = %s, want %s", hash, blobTx.Hash())
		}
		return poolTx
	})
	if err != nil {
		t.Fatal(err)
	}
	var decoded types.Transaction
	if err := decoded.UnmarshalBinary(raw); err != nil {
		t.Fatal(err)
	}
	if decoded.Hash() != blobTx.Hash() || decoded.BlobTxSidecar() == nil {
		t.Fatalf("decoded blob raw = %s sidecar=%p", decoded.Hash(), decoded.BlobTxSidecar())
	}
	receipt := pendingTestReceipt(blobTx, types.ReceiptStatusSuccessful)
	receipt.GasUsed = 50_000
	receipt.EffectiveGasPrice = big.NewInt(5)
	receipt.BlobGasUsed = blobTx.BlobGas()
	receipt.BlobGasPrice = big.NewInt(4)
	blobConfig := *params.TestChainConfig
	blobConfig.ShanghaiBlock = big.NewInt(0)
	blobConfig.CancunBlock = big.NewInt(0)
	msg, err := buildPendingSnapshot(
		pendingTestBlock([]*types.Transaction{blobTx}, types.Receipts{receipt}),
		types.Receipts{receipt},
		&blobConfig,
		func(common.Hash) *types.Transaction { return poolTx },
	)
	if err != nil {
		t.Fatal(err)
	}
	meta := msg.Transactions[0]
	if meta.MaxFeePerBlobGas != "0x3" || meta.BlobGas != blobTx.BlobGas() || meta.BlobGasUsed != blobTx.BlobGas() || meta.BlobGasPrice != "0x4" || meta.EffectiveGasPrice != "0x5" {
		t.Fatalf("blob fee/receipt metadata = %+v", meta)
	}
}

func TestPendingSnapshotTopicSignatures(t *testing.T) {
	tests := []struct {
		got  common.Hash
		want string
	}{
		{solidlyV2SyncTopicHash, "0xcf2aa50876cdfbb541206f89af0ee78d44a2abf8d328e37fa4917f982149848a"},
		{pancakeV3SwapTopicHash, "0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83"},
		{eventTopicHash("SwapFeePercentageChanged(uint256)"), "0xa9ba3ffe0b6c366b81232caab38605a0699ad5398d6cce76f91ee809e322dafc"},
		{eventTopicHash("PausedStateChanged(bool)"), "0x9e3a5e37224532dea67b89face185703738a228a6e8a23dee546960180d3be64"},
	}
	for _, test := range tests {
		if test.got != common.HexToHash(test.want) {
			t.Errorf("topic = %s, want %s", test.got, test.want)
		}
	}
}

func TestBuildPendingSnapshotRejectsMisalignedReceipts(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	to := common.HexToAddress("0x1001")
	tx := signPendingTestTx(t, key, types.NewTx(&types.LegacyTx{
		Nonce: 1, GasPrice: big.NewInt(25), Gas: 100_000, To: &to,
	}))
	valid := pendingTestReceipt(tx, types.ReceiptStatusSuccessful)
	block := pendingTestBlock([]*types.Transaction{tx}, types.Receipts{valid})
	tests := []struct {
		name     string
		receipts types.Receipts
	}{
		{name: "missing receipt", receipts: nil},
		{name: "wrong hash", receipts: types.Receipts{{Type: tx.Type(), Status: 1, TxHash: common.HexToHash("0xdead")}}},
		{name: "removed log", receipts: types.Receipts{{
			Type: tx.Type(), Status: 1, TxHash: tx.Hash(),
			Logs: []*types.Log{{TxHash: tx.Hash(), Removed: true}},
		}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := buildPendingSnapshot(block, tt.receipts, params.TestChainConfig, nil); err == nil {
				t.Fatal("expected malformed snapshot to fail closed")
			}
		})
	}
}

func TestBuildPendingSnapshotRejectsStateSyncTransaction(t *testing.T) {
	stateSyncTx := types.NewTx(&types.StateSyncTx{StateSyncData: []*types.StateSyncData{{
		ID:       1,
		Contract: common.HexToAddress("0x1001"),
		Data:     []byte{1, 2, 3},
		TxHash:   common.HexToHash("0x2002"),
	}}})
	receipt := &types.Receipt{
		Type: stateSyncTx.Type(), Status: types.ReceiptStatusSuccessful, TxHash: stateSyncTx.Hash(),
	}
	block := pendingTestBlock([]*types.Transaction{stateSyncTx}, types.Receipts{receipt})
	if _, err := buildPendingSnapshot(block, types.Receipts{receipt}, params.TestChainConfig, nil); err == nil || !strings.Contains(err.Error(), "unsupported state-sync transaction") {
		t.Fatalf("state-sync transaction did not fail the complete replacement: %v", err)
	}
}

func TestPendingSnapshotResetJSONUsesEmptyReplacementArrays(t *testing.T) {
	parent := &types.Header{Number: big.NewInt(77), Time: 123, Extra: []byte("parent")}
	msg, err := newPendingSnapshotMessage(parent)
	if err != nil {
		t.Fatal(err)
	}
	if err := setPendingSnapshotID(msg); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"transactions":[]`, `"txHashes":[]`, `"addresses":[]`, `"datas":[]`} {
		if !strings.Contains(string(payload), want) {
			t.Fatalf("reset payload %s missing %s", payload, want)
		}
	}
	if msg.ParentHash != strings.ToLower(parent.Hash().Hex()) || msg.ParentNumber != 77 || msg.BlockNumber != 78 {
		t.Fatalf("reset identity = %+v", msg)
	}
	emptyBlock := types.NewBlockWithHeader(&types.Header{
		ParentHash: parent.Hash(), Number: big.NewInt(78), Time: 124,
	})
	fromCandidate, err := buildPendingSnapshot(emptyBlock, types.Receipts{}, params.TestChainConfig, nil)
	if err != nil {
		t.Fatal(err)
	}
	if fromCandidate.SnapshotID != msg.SnapshotID {
		t.Fatalf("empty candidate/reset IDs differ: %s != %s", fromCandidate.SnapshotID, msg.SnapshotID)
	}
}

func signPendingTestTx(t *testing.T, key *ecdsa.PrivateKey, tx *types.Transaction) *types.Transaction {
	t.Helper()
	signer := types.MakeSigner(params.TestChainConfig, big.NewInt(100), 123)
	signed, err := types.SignTx(tx, signer, key)
	if err != nil {
		t.Fatal(err)
	}
	return signed
}

func pendingTestReceipt(tx *types.Transaction, status uint64, logs ...*types.Log) *types.Receipt {
	return &types.Receipt{Type: tx.Type(), Status: status, TxHash: tx.Hash(), Logs: logs}
}

func pendingTestLog(tx *types.Transaction, address common.Address, signature string) *types.Log {
	return &types.Log{Address: address, Topics: []common.Hash{eventTopicHash(signature)}, TxHash: tx.Hash()}
}

func pendingTestBlock(txs []*types.Transaction, receipts types.Receipts) *types.Block {
	header := &types.Header{
		ParentHash: common.HexToHash("0xabc123"),
		Number:     big.NewInt(100),
		Time:       123,
		GasLimit:   30_000_000,
	}
	return types.NewBlock(header, &types.Body{Transactions: txs}, receipts, trie.NewStackTrie(nil))
}

func containsFoldedString(values []string, want string) bool {
	for _, value := range values {
		if strings.EqualFold(value, want) {
			return true
		}
	}
	return false
}
