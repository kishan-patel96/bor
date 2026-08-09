package server

import (
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
)

type pendingGuardIDSource uint8

const (
	pendingGuardLogAddress pendingGuardIDSource = iota + 1
	pendingGuardTopic1Hash
	pendingGuardTopic1Address
	pendingGuardPoolAddressAlias
	pendingGuardExchange
)

type pendingGuardRule struct {
	idSource         pendingGuardIDSource
	exchangeLike     string
	emitters         map[common.Address]struct{}
	excludedEmitters map[common.Address]struct{}
}

var pendingSnapshotGuardRules = buildPendingSnapshotGuardRules()

func buildPendingSnapshotGuardRules() map[common.Hash][]pendingGuardRule {
	rules := make(map[common.Hash][]pendingGuardRule)
	addGuardRules(rules, []string{
		"Mint(address,address,int24,int24,uint128,uint256,uint256)",
		"Burn(address,int24,int24,uint128,uint256,uint256)",
		"Fee(uint16)",
	}, pendingGuardRule{idSource: pendingGuardLogAddress})
	addGuardRules(rules, []string{
		"ModifyLiquidity(bytes32,address,int24,int24,int256,bytes32)",
		"DynamicLPFeeUpdated(bytes32,uint24)",
		"ProtocolFeeUpdated(bytes32,uint24)",
	}, pendingGuardRule{idSource: pendingGuardTopic1Hash, emitters: addressSet(v4PoolManagerAddress)})
	addGuardRules(rules, []string{
		"TokenExchange(address,int128,uint256,int128,uint256)",
		"AddLiquidity(address,uint256[],uint256[],uint256,uint256)",
		"RemoveLiquidity(address,uint256[],uint256[],uint256)",
		"RemoveLiquidityOne(address,int128,uint256,uint256,uint256)",
		"RemoveLiquidityImbalance(address,uint256[],uint256[],uint256,uint256)",
		"RampA(uint256,uint256,uint256,uint256)",
		"StopRampA(uint256,uint256)",
		"ApplyNewFee(uint256,uint256)",
	}, pendingGuardRule{idSource: pendingGuardLogAddress})
	addBalancerV2GuardRules(rules)
	addBalancerV3GuardRules(rules)
	return rules
}

func addBalancerV2GuardRules(rules map[common.Hash][]pendingGuardRule) {
	vault := addressSet(balancerV2Vault)
	addGuardRules(rules, []string{
		"Swap(bytes32,address,address,uint256,uint256)",
		"PoolBalanceChanged(bytes32,address,address[],int256[],uint256[])",
		"PoolBalanceManaged(bytes32,address,address,int256,int256)",
		"PoolRegistered(bytes32,address,uint8)",
		"TokensRegistered(bytes32,address[],address[])",
		"TokensDeregistered(bytes32,address[])",
	}, pendingGuardRule{idSource: pendingGuardTopic1Hash, emitters: vault})
	addGuardRules(rules, []string{"PausedStateChanged(bool)"}, pendingGuardRule{
		idSource: pendingGuardExchange, exchangeLike: balancerV2ExchangeLike, emitters: vault,
	})
	addGuardRules(rules, []string{
		"SwapFeePercentageChanged(uint256)",
		"PausedStateChanged(bool)",
		"RecoveryModeStateChanged(bool)",
		"AmpUpdateStarted(uint256,uint256,uint256,uint256)",
		"AmpUpdateStopped(uint256)",
		"PriceRateCacheUpdated(address,uint256)",
		"PriceRateProviderSet(address,address,uint256)",
		"TokenRateCacheUpdated(uint256,uint256)",
		"TokenRateProviderSet(uint256,address,uint256)",
		"GradualWeightUpdateScheduled(uint256,uint256,uint256[],uint256[])",
		"GradualSwapFeeUpdateScheduled(uint256,uint256,uint256,uint256)",
		"SwapEnabledSet(bool)",
		"CircuitBreakerSet(address,uint256,uint256,uint256)",
		"TokenAdded(address,uint256)",
		"TokenRemoved(address)",
		"TokenAdded(address,uint256,uint256)",
		"TokenRemoved(address,uint256,uint256)",
	}, pendingGuardRule{idSource: pendingGuardPoolAddressAlias, excludedEmitters: vault})
}

func addBalancerV3GuardRules(rules map[common.Hash][]pendingGuardRule) {
	vault := addressSet(balancerV3Vault)
	addGuardRules(rules, []string{
		"Swap(address,address,address,uint256,uint256,uint256,uint256)",
		"LiquidityAdded(address,address,uint8,uint256,uint256[],uint256[])",
		"LiquidityRemoved(address,address,uint8,uint256,uint256[],uint256[])",
		"SwapFeePercentageChanged(address,uint256)",
		"PoolPausedStateChanged(address,bool)",
		"PoolRecoveryModeStateChanged(address,bool)",
		"AggregateSwapFeePercentageChanged(address,uint256)",
		"AggregateYieldFeePercentageChanged(address,uint256)",
	}, pendingGuardRule{idSource: pendingGuardTopic1Address, emitters: vault})
	addGuardRules(rules, []string{"VaultPausedStateChanged(bool)"}, pendingGuardRule{
		idSource: pendingGuardExchange, exchangeLike: "balancerv3", emitters: vault,
	})
}

func eventTopicHash(signature string) common.Hash {
	return crypto.Keccak256Hash([]byte(signature))
}

func addGuardRules(rules map[common.Hash][]pendingGuardRule, signatures []string, rule pendingGuardRule) {
	for _, signature := range signatures {
		topic := eventTopicHash(signature)
		rules[topic] = append(rules[topic], rule)
	}
}

func addressSet(addresses ...common.Address) map[common.Address]struct{} {
	set := make(map[common.Address]struct{}, len(addresses))
	for _, address := range addresses {
		set[address] = struct{}{}
	}
	return set
}

func appendPendingSnapshotGuards(msg *pendingSnapshotMessage, eventLog *types.Log, txHash common.Hash) {
	if eventLog == nil || len(eventLog.Topics) == 0 {
		return
	}
	rules := pendingSnapshotGuardRules[eventLog.Topics[0]]
	key := strings.ToLower(txHash.Hex())
	for _, rule := range rules {
		if len(rule.emitters) > 0 {
			if _, ok := rule.emitters[eventLog.Address]; !ok {
				continue
			}
		}
		if _, excluded := rule.excludedEmitters[eventLog.Address]; excluded {
			continue
		}
		appendPendingSnapshotGuard(msg, eventLog, key, rule)
	}
}

func appendPendingSnapshotGuard(msg *pendingSnapshotMessage, eventLog *types.Log, key string, rule pendingGuardRule) {
	switch rule.idSource {
	case pendingGuardLogAddress, pendingGuardPoolAddressAlias:
		appendPendingGuard(&msg.BlockedPoolIDsByTx, key, eventLog.Address.Hex())
	case pendingGuardTopic1Hash:
		if len(eventLog.Topics) > 1 {
			appendPendingGuard(&msg.BlockedPoolIDsByTx, key, eventLog.Topics[1].Hex())
		}
	case pendingGuardTopic1Address:
		if len(eventLog.Topics) > 1 {
			address := common.BytesToAddress(eventLog.Topics[1].Bytes()[12:])
			appendPendingGuard(&msg.BlockedPoolIDsByTx, key, address.Hex())
		}
	case pendingGuardExchange:
		appendPendingGuard(&msg.BlockedExchangeLikesByTx, key, rule.exchangeLike)
	}
}

func appendPendingGuard(target *map[string][]string, txHash, value string) {
	txHash = strings.ToLower(txHash)
	value = strings.ToLower(value)
	if value == "" || value == strings.ToLower((common.Address{}).Hex()) || value == strings.ToLower((common.Hash{}).Hex()) {
		return
	}
	if *target == nil {
		*target = make(map[string][]string)
	}
	for _, existing := range (*target)[txHash] {
		if existing == value {
			return
		}
	}
	(*target)[txHash] = append((*target)[txHash], value)
}
