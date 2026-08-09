package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/params"
)

const (
	pendingSnapshotProtocolVersion = 1
	pendingSnapshotFrameKind       = "replace"

	balancerV2ExchangeLike = "balancerv2"
)

var errPendingSnapshotUnavailable = errors.New("pending snapshot unavailable")

type pendingSnapshotTransaction struct {
	Hash                 string  `json:"hash"`
	Raw                  string  `json:"raw"`
	From                 string  `json:"from"`
	To                   *string `json:"to"`
	Nonce                uint64  `json:"nonce"`
	Type                 uint8   `json:"type"`
	Gas                  uint64  `json:"gas"`
	GasPrice             string  `json:"gasPrice"`
	MaxFeePerGas         string  `json:"maxFeePerGas"`
	MaxPriorityFeePerGas string  `json:"maxPriorityFeePerGas"`
	MaxFeePerBlobGas     string  `json:"maxFeePerBlobGas,omitempty"`
	BlobGas              uint64  `json:"blobGas,omitempty"`
	Value                string  `json:"value"`
	ChainID              string  `json:"chainId"`
	Status               uint64  `json:"status"`
	GasUsed              uint64  `json:"gasUsed"`
	EffectiveGasPrice    string  `json:"effectiveGasPrice,omitempty"`
	BlobGasUsed          uint64  `json:"blobGasUsed,omitempty"`
	BlobGasPrice         string  `json:"blobGasPrice,omitempty"`
}

// pendingSnapshotMessage is a complete replacement for one candidate block.
// Transactions includes entries without modeled rows so consumers can replay
// the exact prefix on top of ParentHash.
type pendingSnapshotMessage struct {
	ProtocolVersion uint   `json:"protocolVersion"`
	FrameKind       string `json:"frameKind"`
	ParentHash      string `json:"parentHash"`
	ParentNumber    uint64 `json:"parentNumber"`
	BlockNumber     uint64 `json:"blockNumber"`
	SnapshotID      string `json:"snapshotId,omitempty"`

	Transactions []pendingSnapshotTransaction `json:"transactions"`
	Topics       []string                     `json:"topics"`
	AllTopics    [][]string                   `json:"allTopics"`
	TxHashes     []string                     `json:"txHashes"`
	Addresses    []string                     `json:"addresses"`
	Datas        []string                     `json:"datas"`
	Removed      []bool                       `json:"removed"`

	BlockedPoolIDsByTx       map[string][]string `json:"blockedPoolIdsByTx,omitempty"`
	BlockedExchangeLikesByTx map[string][]string `json:"blockedExchangeLikesByTx,omitempty"`
}

func newPendingSnapshotMessage(parent *types.Header) (*pendingSnapshotMessage, error) {
	if parent == nil || parent.Number == nil || !parent.Number.IsUint64() || parent.Number.Uint64() == math.MaxUint64 {
		return nil, errPendingSnapshotUnavailable
	}
	return newPendingSnapshotEnvelope(parent.Hash(), parent.Number.Uint64(), parent.Number.Uint64()+1), nil
}

func newPendingSnapshotEnvelope(parentHash common.Hash, parentNumber, blockNumber uint64) *pendingSnapshotMessage {
	return &pendingSnapshotMessage{
		ProtocolVersion: pendingSnapshotProtocolVersion,
		FrameKind:       pendingSnapshotFrameKind,
		ParentHash:      strings.ToLower(parentHash.Hex()),
		ParentNumber:    parentNumber,
		BlockNumber:     blockNumber,
		Transactions:    make([]pendingSnapshotTransaction, 0),
		Topics:          make([]string, 0),
		AllTopics:       make([][]string, 0),
		TxHashes:        make([]string, 0),
		Addresses:       make([]string, 0),
		Datas:           make([]string, 0),
		Removed:         make([]bool, 0),
	}
}

func buildPendingSnapshot(block *types.Block, receipts types.Receipts, chainConfig *params.ChainConfig, lookup func(common.Hash) *types.Transaction) (*pendingSnapshotMessage, error) {
	if block == nil || block.NumberU64() == 0 || chainConfig == nil {
		return nil, errPendingSnapshotUnavailable
	}
	txs := block.Transactions()
	if len(receipts) != len(txs) {
		return nil, fmt.Errorf("pending snapshot transaction/receipt count mismatch: %d != %d", len(txs), len(receipts))
	}
	msg := newPendingSnapshotEnvelope(block.ParentHash(), block.NumberU64()-1, block.NumberU64())
	msg.Transactions = make([]pendingSnapshotTransaction, 0, len(txs))
	msg.BlockedPoolIDsByTx = make(map[string][]string)
	msg.BlockedExchangeLikesByTx = make(map[string][]string)
	signer := types.MakeSigner(chainConfig, block.Number(), block.Time())
	rows := newPendingSnapshotRows()
	if err := populatePendingSnapshot(msg, &rows, txs, receipts, signer, lookup); err != nil {
		return nil, err
	}
	finalizePendingSnapshot(msg, rows)
	if err := setPendingSnapshotID(msg); err != nil {
		return nil, err
	}
	return msg, nil
}

func newPendingSnapshotRows() Message {
	return Message{
		Topics:    make([]string, 0),
		AllTopics: make([][]string, 0),
		TxHashes:  make([]string, 0),
		Addresses: make([]string, 0),
		Datas:     make([]string, 0),
		Removed:   make([]bool, 0),
	}
}

func populatePendingSnapshot(msg *pendingSnapshotMessage, rows *Message, txs types.Transactions, receipts types.Receipts, signer types.Signer, lookup func(common.Hash) *types.Transaction) error {
	for i, tx := range txs {
		if tx == nil || receipts[i] == nil {
			return fmt.Errorf("pending snapshot contains nil transaction or receipt at index %d", i)
		}
		// Bor appends StateSyncTx only during FinalizeAndAssemble, after every
		// ordinary user transaction. worker.updateSnapshot intentionally captures
		// the pre-finalization user prefix. If that invariant ever changes, fail the
		// whole replacement instead of emitting a raw system transaction that a
		// normal EVM replay client cannot authenticate or execute.
		if tx.Type() == types.StateSyncTxType {
			return fmt.Errorf("pending snapshot contains unsupported state-sync transaction at index %d", i)
		}
		txHash := tx.Hash()
		if err := validatePendingReceipt(tx, receipts[i]); err != nil {
			return fmt.Errorf("pending snapshot receipt %d: %w", i, err)
		}
		meta, err := pendingSnapshotTxMetadata(tx, receipts[i], signer, lookup)
		if err != nil {
			return fmt.Errorf("pending snapshot transaction %d: %w", i, err)
		}
		msg.Transactions = append(msg.Transactions, meta)
		if err := appendPendingReceipt(rows, msg, txHash, receipts[i]); err != nil {
			return fmt.Errorf("pending snapshot receipt %d: %w", i, err)
		}
	}
	return nil
}

func finalizePendingSnapshot(msg *pendingSnapshotMessage, rows Message) {
	msg.Topics = rows.Topics
	msg.AllTopics = rows.AllTopics
	msg.TxHashes = rows.TxHashes
	msg.Addresses = rows.Addresses
	msg.Datas = rows.Datas
	msg.Removed = rows.Removed
	if len(msg.BlockedPoolIDsByTx) == 0 {
		msg.BlockedPoolIDsByTx = nil
	}
	if len(msg.BlockedExchangeLikesByTx) == 0 {
		msg.BlockedExchangeLikesByTx = nil
	}
}

func validatePendingReceipt(tx *types.Transaction, receipt *types.Receipt) error {
	if receipt.TxHash != tx.Hash() {
		return fmt.Errorf("transaction hash mismatch: %s != %s", receipt.TxHash, tx.Hash())
	}
	return nil
}

func pendingSnapshotTxMetadata(tx *types.Transaction, receipt *types.Receipt, signer types.Signer, lookup func(common.Hash) *types.Transaction) (pendingSnapshotTransaction, error) {
	raw, err := pendingRawSignedTransaction(tx, lookup)
	if err != nil {
		return pendingSnapshotTransaction{}, fmt.Errorf("encode raw transaction: %w", err)
	}
	var decoded types.Transaction
	if err := decoded.UnmarshalBinary(raw); err != nil || decoded.Hash() != tx.Hash() {
		return pendingSnapshotTransaction{}, errors.New("raw transaction hash mismatch")
	}
	from, err := types.Sender(signer, tx)
	if err != nil {
		return pendingSnapshotTransaction{}, fmt.Errorf("recover sender: %w", err)
	}
	meta := pendingSnapshotTransaction{
		Hash:                 strings.ToLower(tx.Hash().Hex()),
		Raw:                  hexutil.Encode(raw),
		From:                 strings.ToLower(from.Hex()),
		Nonce:                tx.Nonce(),
		Type:                 tx.Type(),
		Gas:                  tx.Gas(),
		GasPrice:             encodePendingBig(tx.GasPrice()),
		MaxFeePerGas:         encodePendingBig(tx.GasFeeCap()),
		MaxPriorityFeePerGas: encodePendingBig(tx.GasTipCap()),
		BlobGas:              tx.BlobGas(),
		Value:                encodePendingBig(tx.Value()),
		ChainID:              encodePendingBig(tx.ChainId()),
		Status:               receipt.Status,
		GasUsed:              receipt.GasUsed,
		EffectiveGasPrice:    encodePendingBig(receipt.EffectiveGasPrice),
		BlobGasUsed:          receipt.BlobGasUsed,
		BlobGasPrice:         encodePendingBig(receipt.BlobGasPrice),
	}
	if to := tx.To(); to != nil {
		value := strings.ToLower(to.Hex())
		meta.To = &value
	}
	if blobFeeCap := tx.BlobGasFeeCap(); blobFeeCap != nil {
		meta.MaxFeePerBlobGas = encodePendingBig(blobFeeCap)
	}
	return meta, nil
}

func pendingRawSignedTransaction(tx *types.Transaction, lookup func(common.Hash) *types.Transaction) ([]byte, error) {
	rawTx := tx.WithoutBlobTxSidecar()
	if tx.Type() == types.BlobTxType {
		if lookup == nil {
			return nil, errors.New("blob transaction has no pool lookup")
		}
		poolTx := lookup(tx.Hash())
		if poolTx == nil || poolTx.Hash() != tx.Hash() || poolTx.BlobTxSidecar() == nil {
			return nil, errors.New("blob transaction is missing its pool sidecar")
		}
		rawTx = poolTx
	}
	return rawTx.MarshalBinary()
}

func encodePendingBig(value *big.Int) string {
	if value == nil {
		return ""
	}
	return hexutil.EncodeBig(value)
}

func appendPendingReceipt(rows *Message, msg *pendingSnapshotMessage, txHash common.Hash, receipt *types.Receipt) error {
	for _, eventLog := range receipt.Logs {
		if eventLog == nil {
			return errors.New("nil log")
		}
		if eventLog.Removed {
			return errors.New("pending receipt contains removed log")
		}
		appendPendingModeledLog(rows, eventLog, txHash)
		appendPendingSnapshotGuards(msg, eventLog, txHash)
	}
	return nil
}

func setPendingSnapshotID(msg *pendingSnapshotMessage) error {
	msg.SnapshotID = ""
	payload, err := json.Marshal(msg)
	if err != nil {
		return fmt.Errorf("encode pending snapshot identity: %w", err)
	}
	msg.SnapshotID = crypto.Keccak256Hash(payload).Hex()
	return nil
}
