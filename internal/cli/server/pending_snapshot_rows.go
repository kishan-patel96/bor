package server

import (
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
)

var (
	solidlyV2SyncTopicHash = eventTopicHash("Sync(uint256,uint256)")
	pancakeV3SwapTopicHash = common.HexToHash("0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83")
)

func appendPendingModeledLog(message *Message, eventLog *types.Log, txHash common.Hash) {
	if eventLog == nil || len(eventLog.Topics) == 0 {
		return
	}
	switch eventLog.Topics[0] {
	case uniswapV2SyncTopicHash, solidlyV2SyncTopicHash, uniswapV3SwapTopicHash, pancakeV3SwapTopicHash:
		appendPendingRow(message, eventLog, txHash, eventLog.Address.Hex())
	case uniswapV4SwapTopicHash:
		if eventLog.Address == v4PoolManagerAddress && len(eventLog.Topics) > 1 {
			appendPendingRow(message, eventLog, txHash, eventLog.Topics[1].Hex())
		}
	case balancerV2SwapTopicHash:
		if eventLog.Address == balancerV2Vault && len(eventLog.Topics) > 1 {
			poolAddress := common.BytesToAddress(eventLog.Topics[1].Bytes()[:20])
			appendPendingRow(message, eventLog, txHash, poolAddress.Hex())
		}
	case balancerV3SwapTopicHash:
		if eventLog.Address == balancerV3Vault && len(eventLog.Topics) > 1 {
			poolAddress := common.BytesToAddress(eventLog.Topics[1].Bytes()[12:])
			appendPendingRow(message, eventLog, txHash, poolAddress.Hex())
		}
	}
}

func appendPendingRow(message *Message, eventLog *types.Log, txHash common.Hash, address string) {
	message.Topics = append(message.Topics, strings.ToLower(eventLog.Topics[0].Hex()))
	message.AllTopics = append(message.AllTopics, collectAllTopics(eventLog.Topics))
	message.TxHashes = append(message.TxHashes, strings.ToLower(txHash.Hex()))
	message.Addresses = append(message.Addresses, strings.ToLower(address))
	message.Datas = append(message.Datas, hexutil.Encode(eventLog.Data))
	message.Removed = append(message.Removed, eventLog.Removed)
}
