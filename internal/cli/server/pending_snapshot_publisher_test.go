package server

import (
	"context"
	"encoding/json"
	"math/big"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/event"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/trie"
)

type pendingSnapshotTestBackend struct {
	mu           sync.RWMutex
	block        *types.Block
	receipts     types.Receipts
	head         *types.Header
	poolTxs      map[common.Hash]*types.Transaction
	logFeed      event.Feed
	snapshotFeed event.Feed

	subscribeOnce sync.Once
	subscribed    chan struct{}
	pendingHook   func()
}

func (b *pendingSnapshotTestBackend) Pending() (*types.Block, types.Receipts, *state.StateDB) {
	block, receipts := b.PendingBlockAndReceipts()
	return block, receipts, nil
}

func (b *pendingSnapshotTestBackend) PendingBlockAndReceipts() (*types.Block, types.Receipts) {
	if b.pendingHook != nil {
		b.pendingHook()
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.block, b.receipts
}

func (b *pendingSnapshotTestBackend) CurrentBlock() *types.Header {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.head
}

func (b *pendingSnapshotTestBackend) ChainConfig() *params.ChainConfig {
	return params.TestChainConfig
}

func (b *pendingSnapshotTestBackend) GetPoolTransaction(hash common.Hash) *types.Transaction {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.poolTxs[hash]
}

func (b *pendingSnapshotTestBackend) SubscribePendingLogsEvent(ch chan<- []*types.Log) event.Subscription {
	return b.logFeed.Subscribe(ch)
}

func (b *pendingSnapshotTestBackend) SubscribePendingSnapshotEvent(ch chan<- struct{}) event.Subscription {
	sub := b.snapshotFeed.Subscribe(ch)
	b.subscribeOnce.Do(func() {
		if b.subscribed != nil {
			close(b.subscribed)
		}
	})
	return sub
}

func (b *pendingSnapshotTestBackend) setPending(block *types.Block, receipts types.Receipts) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.block = block
	b.receipts = receipts
}

func TestPendingSnapshotPublisherPeriodicResetAndContentDedupe(t *testing.T) {
	backend, _, _ := pendingSnapshotPublisherFixture(t)
	publisher := newPendingSnapshotPublisher(backend)
	publisher.pollInterval = 10 * time.Millisecond
	publisher.settleDelay = 0
	updates, unsubscribe, ok := publisher.subscribe()
	if !ok {
		t.Fatal("subscriber rejected")
	}
	defer unsubscribe()

	ctx, cancel := context.WithCancel(context.Background())
	publisher.start(ctx)
	first := waitPendingSnapshot(t, updates)
	if len(first.Transactions) != 1 {
		t.Fatalf("initial candidate transactions = %d, want 1", len(first.Transactions))
	}
	if published, err := publisher.publishCurrent(); err != nil || published {
		t.Fatalf("identical publication = published %t err %v", published, err)
	}

	backend.setPending(nil, nil)
	reset := waitPendingSnapshot(t, updates)
	if len(reset.Transactions) != 0 || len(reset.TxHashes) != 0 {
		t.Fatalf("periodic reset retained candidate state: %+v", reset)
	}
	if reset.SnapshotID == first.SnapshotID {
		t.Fatal("candidate and reset reused a snapshot ID")
	}

	cancel()
	publisher.wait()
}

func TestPendingSnapshotDoorbellDoesNotWaitForPendingFetch(t *testing.T) {
	backend, _, _ := pendingSnapshotPublisherFixture(t)
	backend.subscribed = make(chan struct{})
	fetchStarted := make(chan struct{})
	releaseFetch := make(chan struct{})
	var fetchOnce sync.Once
	backend.pendingHook = func() {
		fetchOnce.Do(func() {
			close(fetchStarted)
			<-releaseFetch
		})
	}
	publisher := newPendingSnapshotPublisher(backend)
	publisher.pollInterval = time.Hour
	publisher.settleDelay = 0
	_, unsubscribe, ok := publisher.subscribe()
	if !ok {
		t.Fatal("subscriber rejected")
	}
	defer unsubscribe()
	ctx, cancel := context.WithCancel(context.Background())
	publisher.start(ctx)

	waitSignal(t, backend.subscribed, "pending-snapshot subscription")
	waitSignal(t, fetchStarted, "pending snapshot fetch")
	sent := make(chan struct{})
	go func() {
		backend.snapshotFeed.Send(struct{}{})
		close(sent)
	}()
	waitSignal(t, sent, "pending-snapshot doorbell while Pending is blocked")
	close(releaseFetch)
	cancel()
	publisher.wait()
}

func TestPendingSnapshotDoorbellPublishesZeroLogRevert(t *testing.T) {
	backend, tx, receipt := pendingSnapshotPublisherFixture(t)
	backend.subscribed = make(chan struct{})
	receipt.Status = types.ReceiptStatusFailed
	candidate := types.NewBlock(
		backend.block.Header(),
		&types.Body{Transactions: []*types.Transaction{tx}},
		types.Receipts{receipt},
		trie.NewStackTrie(nil),
	)
	backend.setPending(nil, nil)
	publisher := newPendingSnapshotPublisher(backend)
	publisher.pollInterval = time.Hour
	publisher.settleDelay = 0
	updates, unsubscribe, ok := publisher.subscribe()
	if !ok {
		t.Fatal("subscriber rejected")
	}
	defer unsubscribe()
	ctx, cancel := context.WithCancel(context.Background())
	publisher.start(ctx)
	defer func() {
		cancel()
		publisher.wait()
	}()

	waitSignal(t, backend.subscribed, "pending-snapshot subscription")
	reset := waitPendingSnapshot(t, updates)
	if len(reset.Transactions) != 0 {
		t.Fatalf("initial reset transactions = %d, want 0", len(reset.Transactions))
	}
	backend.setPending(candidate, types.Receipts{receipt})
	sent := make(chan struct{})
	go func() {
		backend.snapshotFeed.Send(struct{}{})
		close(sent)
	}()
	waitSignal(t, sent, "zero-log revert snapshot doorbell")
	updated := waitPendingSnapshot(t, updates)
	if len(updated.Transactions) != 1 || updated.Transactions[0].Hash != tx.Hash().Hex() || updated.Transactions[0].Status != types.ReceiptStatusFailed {
		t.Fatalf("zero-log reverted candidate = %+v", updated.Transactions)
	}
	if len(updated.TxHashes) != 0 || len(updated.Topics) != 0 {
		t.Fatalf("zero-log reverted candidate unexpectedly emitted modeled rows: %+v", updated)
	}
}

func TestPendingSnapshotPublisherRejectsSubscribersAfterClose(t *testing.T) {
	backend, _, _ := pendingSnapshotPublisherFixture(t)
	publisher := newPendingSnapshotPublisher(backend)
	publisher.closeSubscribers()
	if updates, unsubscribe, ok := publisher.subscribe(); ok || updates != nil || unsubscribe != nil {
		t.Fatal("publisher accepted a subscriber after shutdown")
	}
}

func pendingSnapshotPublisherFixture(t *testing.T) (*pendingSnapshotTestBackend, *types.Transaction, *types.Receipt) {
	t.Helper()
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	to := common.HexToAddress("0x1111")
	tx := signPendingTestTx(t, key, types.NewTx(&types.LegacyTx{
		Nonce: 1, GasPrice: big.NewInt(20), Gas: 100_000, To: &to,
	}))
	receipt := pendingTestReceipt(tx, types.ReceiptStatusSuccessful)
	head := &types.Header{Number: big.NewInt(99), Time: 122, Extra: []byte("parent")}
	candidateHeader := &types.Header{
		ParentHash: head.Hash(), Number: big.NewInt(100), Time: 123, GasLimit: 30_000_000,
	}
	block := types.NewBlock(candidateHeader, &types.Body{Transactions: []*types.Transaction{tx}}, types.Receipts{receipt}, trie.NewStackTrie(nil))
	backend := &pendingSnapshotTestBackend{
		block: block, receipts: types.Receipts{receipt}, head: head,
		poolTxs: make(map[common.Hash]*types.Transaction),
	}
	return backend, tx, receipt
}

func waitPendingSnapshot(t *testing.T, updates <-chan []byte) pendingSnapshotMessage {
	t.Helper()
	select {
	case payload, ok := <-updates:
		if !ok {
			t.Fatal("snapshot updates closed")
		}
		var msg pendingSnapshotMessage
		if err := json.Unmarshal(payload, &msg); err != nil {
			t.Fatal(err)
		}
		return msg
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for pending snapshot")
		return pendingSnapshotMessage{}
	}
}

func waitSignal(t *testing.T, signal <-chan struct{}, name string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", name)
	}
}
