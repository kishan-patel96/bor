package server

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/state"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/event"
	"github.com/ethereum/go-ethereum/params"
	"github.com/gorilla/websocket"
)

const (
	pendingSnapshotPollInterval     = time.Second
	pendingSnapshotSettleDelay      = 5 * time.Millisecond
	pendingSnapshotSubscriberCap    = 32
	pendingSnapshotSubscriberBuffer = 1
)

type pendingSnapshotBackend interface {
	Pending() (*types.Block, types.Receipts, *state.StateDB)
	CurrentBlock() *types.Header
	ChainConfig() *params.ChainConfig
	GetPoolTransaction(txHash common.Hash) *types.Transaction
	SubscribePendingLogsEvent(ch chan<- []*types.Log) event.Subscription
}

type pendingSnapshotUpdateSubscriber interface {
	SubscribePendingSnapshotEvent(ch chan<- struct{}) event.Subscription
}

type pendingSnapshotReader interface {
	PendingBlockAndReceipts() (*types.Block, types.Receipts)
}

type pendingSnapshotPublisher struct {
	backend      pendingSnapshotBackend
	pollInterval time.Duration
	settleDelay  time.Duration
	trigger      chan struct{}

	mu          sync.Mutex
	lastID      string
	latest      []byte
	subscribers map[chan []byte]struct{}
	closed      bool
	wg          sync.WaitGroup
}

func newPendingSnapshotPublisher(backend pendingSnapshotBackend) *pendingSnapshotPublisher {
	return &pendingSnapshotPublisher{
		backend:      backend,
		pollInterval: pendingSnapshotPollInterval,
		settleDelay:  pendingSnapshotSettleDelay,
		trigger:      make(chan struct{}, 1),
		subscribers:  make(map[chan []byte]struct{}),
	}
}

func (p *pendingSnapshotPublisher) start(ctx context.Context) {
	p.wg.Add(2)
	go func() {
		defer p.wg.Done()
		p.runDoorbell(ctx)
	}()
	go func() {
		defer p.wg.Done()
		defer p.closeSubscribers()
		p.runPublisher(ctx)
	}()
	p.signal()
}

func (p *pendingSnapshotPublisher) wait() {
	p.wg.Wait()
}

func (p *pendingSnapshotPublisher) runDoorbell(ctx context.Context) {
	if backend, ok := p.backend.(pendingSnapshotUpdateSubscriber); ok {
		updates := make(chan struct{}, 128)
		sub := backend.SubscribePendingSnapshotEvent(updates)
		defer sub.Unsubscribe()
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-updates:
				if !ok {
					return
				}
				p.signal()
			case err, ok := <-sub.Err():
				if ok && err != nil {
					log.Printf("Pending snapshot subscription error: %v", err)
				}
				return
			}
		}
	}

	// Older backends do not expose the atomic snapshot doorbell. Keep the
	// pending-log subscription as a compatibility wakeup; the periodic poll
	// below remains the correctness fallback for logless updates.
	logs := make(chan []*types.Log, 128)
	sub := p.backend.SubscribePendingLogsEvent(logs)
	defer sub.Unsubscribe()
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-logs:
			if !ok {
				return
			}
			p.signal()
		case err, ok := <-sub.Err():
			if ok && err != nil {
				log.Printf("Pending snapshot subscription error: %v", err)
			}
			return
		}
	}
}

func (p *pendingSnapshotPublisher) runPublisher(ctx context.Context) {
	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()
	var timer *time.Timer
	var timerC <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return
		case <-p.trigger:
			if timerC == nil {
				timer = time.NewTimer(p.settleDelay)
				timerC = timer.C
			}
		case <-timerC:
			timerC = nil
			p.logPublishError()
		case <-ticker.C:
			p.logPublishError()
		}
	}
}

func (p *pendingSnapshotPublisher) signal() {
	select {
	case p.trigger <- struct{}{}:
	default:
	}
}

func (p *pendingSnapshotPublisher) logPublishError() {
	if !p.hasSubscribers() {
		return
	}
	if _, err := p.publishCurrent(); err != nil {
		log.Printf("Pending snapshot publication failed: %v", err)
	}
}

func (p *pendingSnapshotPublisher) hasSubscribers() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.subscribers) != 0
}

func (p *pendingSnapshotPublisher) publishCurrent() (bool, error) {
	msg, err := pendingSnapshotFromBackend(p.backend)
	if err != nil {
		return false, err
	}
	payload, err := json.Marshal(msg)
	if err != nil {
		return false, fmt.Errorf("encode pending snapshot: %w", err)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if msg.SnapshotID == p.lastID {
		return false, nil
	}
	p.lastID = msg.SnapshotID
	p.latest = payload
	for updates := range p.subscribers {
		replaceBufferedSnapshot(updates, payload)
	}
	return true, nil
}

func pendingSnapshotFromBackend(backend pendingSnapshotBackend) (*pendingSnapshotMessage, error) {
	if backend == nil {
		return nil, errPendingSnapshotUnavailable
	}
	var block *types.Block
	var receipts types.Receipts
	if reader, ok := backend.(pendingSnapshotReader); ok {
		block, receipts = reader.PendingBlockAndReceipts()
	} else {
		block, receipts, _ = backend.Pending()
	}
	head := backend.CurrentBlock()
	if head == nil || head.Number == nil || !head.Number.IsUint64() || head.Number.Uint64() == math.MaxUint64 {
		return nil, errPendingSnapshotUnavailable
	}
	if block == nil || block.NumberU64() != head.Number.Uint64()+1 || block.ParentHash() != head.Hash() {
		msg, err := newPendingSnapshotMessage(head)
		if err != nil {
			return nil, err
		}
		if err := setPendingSnapshotID(msg); err != nil {
			return nil, err
		}
		return msg, nil
	}
	return buildPendingSnapshot(block, receipts, backend.ChainConfig(), backend.GetPoolTransaction)
}

func replaceBufferedSnapshot(updates chan []byte, payload []byte) {
	select {
	case updates <- payload:
		return
	default:
	}
	select {
	case <-updates:
	default:
	}
	select {
	case updates <- payload:
	default:
	}
}

func (p *pendingSnapshotPublisher) subscribe() (<-chan []byte, func(), bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || len(p.subscribers) >= pendingSnapshotSubscriberCap {
		return nil, nil, false
	}
	updates := make(chan []byte, pendingSnapshotSubscriberBuffer)
	p.subscribers[updates] = struct{}{}
	if len(p.latest) != 0 {
		updates <- p.latest
	}
	remove := func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if _, ok := p.subscribers[updates]; ok {
			delete(p.subscribers, updates)
			close(updates)
			if len(p.subscribers) == 0 {
				p.lastID = ""
				p.latest = nil
			}
		}
	}
	return updates, remove, true
}

func (p *pendingSnapshotPublisher) closeSubscribers() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	p.lastID = ""
	p.latest = nil
	for updates := range p.subscribers {
		delete(p.subscribers, updates)
		close(updates)
	}
}

func (p *pendingSnapshotPublisher) handleWebSocket(w http.ResponseWriter, r *http.Request) {
	updates, unsubscribe, ok := p.subscribe()
	if !ok {
		http.Error(w, "Pending snapshot subscriber limit reached", http.StatusServiceUnavailable)
		return
	}
	defer unsubscribe()
	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("Pending snapshot WebSocket upgrade failed: %v", err)
		return
	}
	defer ws.Close()
	ws.SetReadLimit(1024)
	p.signal()
	peerClosed := make(chan struct{})
	go func() {
		defer close(peerClosed)
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
		}
	}()
	for {
		select {
		case <-peerClosed:
			return
		case <-r.Context().Done():
			return
		case payload, ok := <-updates:
			if !ok {
				return
			}
			_ = ws.SetWriteDeadline(time.Now().Add(2 * time.Second))
			if err := ws.WriteMessage(websocket.TextMessage, payload); err != nil {
				return
			}
		}
	}
}
