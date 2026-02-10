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

	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/internal/ethapi"
	"github.com/gorilla/mux"
	"github.com/gorilla/websocket"
)

var backend ethapi.Backend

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
	ReadBufferSize:  1024,
	WriteBufferSize: 1024,
}

// extractLogData processes logs and extracts relevant data.
func extractLogData(logs []*types.Log) Message {
	var topics, addresses, datas, txHashes []string
	var allTopics [][]string
	var removed []bool

	// V4 PoolManager address (Polygon)
	v4PoolManager := "0x67366782805870060151383f4bbff9dab53e5cd6"
	// Balancer V2 Vault address (same on all chains)
	balancerV2Vault := "0xba12222222228d8ba445958a75a0704d566bf2c8"

	for _, log := range logs {
		if len(log.Topics) == 0 {
			continue
		}
		topic := strings.ToLower(log.Topics[0].String())
		logAddress := strings.ToLower(log.Address.String())

		// V2 Sync event || V3 Swap event
		if topic == "0x1c411e9a96e071241c2f21f7726b17ae89e3cab4c78be50e062b03a9fffbbad1" || topic == "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67" {
			topics = append(topics, topic)
			allTopics = append(allTopics, nil) // Not needed for V2/V3
			addresses = append(addresses, log.Address.String())
			datas = append(datas, "0x"+hex.EncodeToString(log.Data))
			removed = append(removed, log.Removed)
			txHashes = append(txHashes, log.TxHash.String())
		} else if topic == "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f" && logAddress == v4PoolManager && len(log.Topics) > 1 {
			// V4 Swap event - use poolId from topics[1] instead of log.Address
			topics = append(topics, topic)
			allTopics = append(allTopics, nil) // Not needed for V4
			addresses = append(addresses, log.Topics[1].String()) // poolId from topics[1]
			datas = append(datas, "0x"+hex.EncodeToString(log.Data))
			removed = append(removed, log.Removed)
			txHashes = append(txHashes, log.TxHash.String())
		} else if topic == "0x2170c741c41531aec20e7c107c24eecfdd15e69c9bb0a8dd37b1840b9e0b207b" && logAddress == balancerV2Vault && len(log.Topics) > 1 {
			// Balancer V2 Swap event - extract pool address from poolId in topics[1]
			// poolId format: poolAddress (20 bytes) + specialization (2 bytes) + nonce (10 bytes)
			// topics[1] is bytes32 (0x + 64 hex chars), pool address is first 20 bytes (0x + 40 hex chars)
			poolId := log.Topics[1].String()
			poolAddress := poolId[:42] // 0x + 40 hex chars = 20 bytes
			topics = append(topics, topic)
			// Balancer V2: include all topics for tokenIn/tokenOut extraction
			var logTopics []string
			for _, t := range log.Topics {
				logTopics = append(logTopics, strings.ToLower(t.String()))
			}
			allTopics = append(allTopics, logTopics)
			addresses = append(addresses, poolAddress)
			datas = append(datas, "0x"+hex.EncodeToString(log.Data))
			removed = append(removed, log.Removed)
			txHashes = append(txHashes, log.TxHash.String())
		}
	}

	return Message{
		Topics:    topics,
		AllTopics: allTopics,
		TxHashes:  txHashes,
		Addresses: addresses,
		Datas:     datas,
		Removed:   removed,
	}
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

	msgs := make(chan []*types.Log)
	sub := backend.SubscribePendingLogsEvent(msgs)
	defer sub.Unsubscribe()

	for logs := range msgs {
		message := extractLogData(logs)
		if len(message.Addresses) > 0 {
			log.Print("Sending a message")
			if err := ws.WriteJSON(message); err != nil {
				log.Print("Client stopped listening...")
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

	msgs := make(chan core.ChainEvent)
	sub := backend.SubscribeChainEvent(msgs)
	defer sub.Unsubscribe()

	for event := range msgs {
		// Extract logs from receipts (ChainEvent no longer carries Logs directly)
		var logs []*types.Log
		for _, receipt := range event.Receipts {
			logs = append(logs, receipt.Logs...)
		}
		message := extractLogData(logs)
		if len(message.Addresses) > 0 {
			message.BlockNumber = event.Header.Number.Uint64()
			log.Print("Sending a new block message")
			if err := ws.WriteJSON(message); err != nil {
				log.Print("Client stopped listening...")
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
func handleShutdown(srv *http.Server) {
	done := make(chan os.Signal, 1)
	signal.Notify(done, os.Interrupt, syscall.SIGINT, syscall.SIGTERM)

	<-done
	log.Print("Server Stopped")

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

	router := mux.NewRouter()

	router.HandleFunc("/ws", HandleWebSockets)
	router.HandleFunc("/newblocks", HandleNewBlocks)

	srv := startServer(":10000", router)
	handleShutdown(srv)
}
