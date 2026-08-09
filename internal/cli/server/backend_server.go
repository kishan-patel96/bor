package server

import (
	"context"
	"encoding/hex"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/internal/ethapi"
	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
)

var backend ethapi.Backend

var (
	uniswapV2SyncTopicHash  = common.HexToHash("0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1")
	uniswapV3SwapTopicHash  = common.HexToHash("0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67")
	uniswapV4SwapTopicHash  = common.HexToHash("0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f")
	balancerV2SwapTopicHash = common.HexToHash("0x2170c741c41531aec20e7c107c24eecfdd15e69c9bb0a8dd37b1840b9e0b207b")
	balancerV3SwapTopicHash = common.HexToHash("0x0874b2d545cb271cdbda4e093020c452328b24af12382ed62c4d00f5c26709db")

	v4PoolManagerAddress = common.HexToAddress("0x67366782805870060151383f4bbff9dab53e5cd6")
	balancerV2Vault      = common.HexToAddress("0xba12222222228d8ba445958a75a0704d566bf2c8")
	balancerV3Vault      = common.HexToAddress("0xba1333333333a1ba1108e8412f11850a5c319ba9")
)

type Message struct {
	BlockNumber uint64     `json:"blockNumber,omitempty"`
	Topics      []string   `json:"topics,omitempty"`
	AllTopics   [][]string `json:"allTopics,omitempty"`
	TxHashes    []string   `json:"txHashes,omitempty"`
	Addresses   []string   `json:"addresses,omitempty"`
	Datas       []string   `json:"datas,omitempty"`
	Removed     []bool     `json:"removed,omitempty"`
}

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin: func(_ *http.Request) bool {
		return true
	},
}

func collectAllTopics(logTopics []common.Hash) []string {
	allTopics := make([]string, 0, len(logTopics))
	for _, topic := range logTopics {
		allTopics = append(allTopics, strings.ToLower(topic.String()))
	}
	return allTopics
}

func appendMessageLog(message *Message, eventLog *types.Log, address string, includeAllTopics bool) {
	message.Topics = append(message.Topics, strings.ToLower(eventLog.Topics[0].String()))
	if includeAllTopics {
		message.AllTopics = append(message.AllTopics, collectAllTopics(eventLog.Topics))
	} else {
		message.AllTopics = append(message.AllTopics, nil)
	}
	message.Addresses = append(message.Addresses, address)
	message.Datas = append(message.Datas, "0x"+hex.EncodeToString(eventLog.Data))
	message.Removed = append(message.Removed, eventLog.Removed)
	message.TxHashes = append(message.TxHashes, eventLog.TxHash.String())
}

func appendMatchedSwapLog(message *Message, eventLog *types.Log) {
	if eventLog == nil || len(eventLog.Topics) == 0 {
		return
	}

	switch eventLog.Topics[0] {
	case uniswapV2SyncTopicHash, uniswapV3SwapTopicHash:
		appendMessageLog(message, eventLog, eventLog.Address.String(), false)
	case uniswapV4SwapTopicHash:
		if eventLog.Address == v4PoolManagerAddress && len(eventLog.Topics) > 1 {
			appendMessageLog(message, eventLog, eventLog.Topics[1].String(), false)
		}
	case balancerV2SwapTopicHash:
		if eventLog.Address == balancerV2Vault && len(eventLog.Topics) > 1 {
			poolAddress := common.BytesToAddress(eventLog.Topics[1].Bytes()[:20]).Hex()
			appendMessageLog(message, eventLog, poolAddress, true)
		}
	case balancerV3SwapTopicHash:
		if eventLog.Address == balancerV3Vault && len(eventLog.Topics) > 1 {
			poolAddress := common.BytesToAddress(eventLog.Topics[1].Bytes()[12:]).Hex()
			appendMessageLog(message, eventLog, poolAddress, true)
		}
	}
}

// extractLogData processes logs and extracts relevant data.
func extractLogData(logs []*types.Log) Message {
	message := Message{}
	for _, eventLog := range logs {
		appendMatchedSwapLog(&message, eventLog)
	}
	return message
}

func extractLogDataFromReceipts(receipts []*types.Receipt) Message {
	message := Message{}
	for _, receipt := range receipts {
		for _, eventLog := range receipt.Logs {
			appendMatchedSwapLog(&message, eventLog)
		}
	}
	return message
}

// HandleWebSockets handles WebSocket requests for pending logs.
func HandleWebSockets(w http.ResponseWriter, r *http.Request) {
	fmt.Println("Endpoint Hit: Websocket")

	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket upgrade failed: %v", err)
		http.Error(w, "Failed to upgrade WebSocket", http.StatusBadRequest)
		return
	}
	defer ws.Close()

	msgs := make(chan []*types.Log, 128)
	sub := backend.SubscribePendingLogsEvent(msgs)
	defer sub.Unsubscribe()

	for {
		select {
		case err := <-sub.Err():
			if err != nil {
				log.Printf("Pending logs subscription error: %v", err)
			}
			return
		case logs, ok := <-msgs:
			if !ok {
				return
			}

			message := extractLogData(logs)
			if len(message.Addresses) == 0 {
				continue
			}

			_ = ws.SetWriteDeadline(time.Now().Add(2 * time.Second))
			if err := ws.WriteJSON(message); err != nil {
				return
			}
		}
	}
}

// HandleNewBlocks handles WebSocket requests for new blocks.
func HandleNewBlocks(w http.ResponseWriter, r *http.Request) {
	fmt.Println("Endpoint Hit: NewBlocks")

	ws, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Printf("WebSocket upgrade failed: %v", err)
		http.Error(w, "Failed to upgrade WebSocket", http.StatusBadRequest)
		return
	}
	defer ws.Close()

	msgs := make(chan core.ChainEvent, 256)
	sub := backend.SubscribeChainEvent(msgs)
	defer sub.Unsubscribe()

	for {
		select {
		case err := <-sub.Err():
			if err != nil {
				log.Printf("Chain event subscription error: %v", err)
			}
			return
		case event, ok := <-msgs:
			if !ok {
				return
			}

			message := extractLogDataFromReceipts(event.Receipts)
			if len(message.Addresses) == 0 {
				continue
			}

			if event.Header != nil {
				message.BlockNumber = event.Header.Number.Uint64()
			}

			_ = ws.SetWriteDeadline(time.Now().Add(2 * time.Second))
			if err := ws.WriteJSON(message); err != nil {
				return
			}
		}
	}
}

// startServer initializes and starts the HTTP server.
func startServer(addr string, router *mux.Router) *http.Server {
	srv := &http.Server{
		Addr:    addr,
		Handler: router,
	}

	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %s\n", err)
		}
	}()

	log.Print("Server Started")
	return srv
}

// handleShutdown gracefully shuts down the server.
func handleShutdown(srv *http.Server, stop func()) {
	done := make(chan os.Signal, 1)
	signal.Notify(done, os.Interrupt, syscall.SIGINT, syscall.SIGTERM)

	<-done
	log.Print("Server Stopped")
	stop()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		log.Fatalf("Server Shutdown Failed:%+v", err)
	}
	log.Print("Server Exited Properly")
}

// handleRequests sets up the HTTP server and routes.
func handleRequests(_backend ethapi.Backend) {
	backend = _backend
	ctx, cancel := context.WithCancel(context.Background())
	publisher := newPendingSnapshotPublisher(_backend)
	publisher.start(ctx)

	router := mux.NewRouter()

	router.HandleFunc("/ws", HandleWebSockets)
	router.HandleFunc("/ws/v1", publisher.handleWebSocket)
	router.HandleFunc("/newblocks", HandleNewBlocks)

	srv := startServer(":10000", router)
	handleShutdown(srv, func() {
		cancel()
		publisher.wait()
	})
}
