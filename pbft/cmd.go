package pbft

import (
	"blockEmulator/core"
	"blockEmulator/params"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log"
	"math/big"
)

// <REQUEST,o,t,c>
type Request struct {
	Message
	Timestamp int64
}

type Message struct {
	Content []byte
	ID      int
}

// <<PRE-PREPARE,v,n,d>,m>
type PrePrepare struct {
	RequestMessage *Request
	Digest         string
	SequenceID     int
	Type           string // BLOCK，EpochChange，AccState
	// Sign           []byte
}

// <PREPARE,v,n,d,i>
type Prepare struct {
	Digest     string
	SequenceID int
	NodeID     string
	Type       string // BLOCK，EpochChange，AccState
	// Sign       []byte
}

// <COMMIT,v,n,D(m),i>
type Commit struct {
	Digest     string
	SequenceID int
	NodeID     string
	Type       string // Block，EpochChange，AccState
	// Sign       []byte
}

type RequestBlocks struct {
	StartID  int
	EndID    int
	ServerID string
	NodeID   string
}

type SendBlocks struct {
	StartID int
	EndID   int
	Blocks  []*core.Block
	NodeID  string
}

// <REPLY,v,t,c,i,r>
type Reply struct {
	MessageID int
	NodeID    string
	Result    bool
}

type Relay struct {
	Txs     []*core.TXrelay
	ShardID string
	// Seq 用于可靠投递：接收方按 (ShardID, Seq) 去重并回 RelayAck。
	Seq uint64
}

// RelayAck 是 relay 接收方对一批 relay 的确认。
type RelayAck struct {
	Seq uint64
}

type TxFromClient struct {
	Txs []*core.Transaction
}

// preempt_escrow：客户端发送带 nonce 的交易。
// Seq 用于确认/重传：分片处理完回 EscrowClientAck，客户端未收到就重发同一 Seq，
// 分片按 Seq 去重，因此重发是幂等的。
type EscrowTxsFromClient struct {
	Seq uint64
	Txs []*core.EscrowTx
	// AckAddr 非空时表示这是分片间转发，确认发给该地址（转发方），而不是客户端。
	AckAddr string
}

// EscrowClientAck 是分片对一次注入的确认。
type EscrowClientAck struct {
	ShardID int
	Seq     uint64
}

type EscrowTerm struct {
	ShardID string
	Epoch   int
}

type EscrowStart struct {
	Epoch int
}

type EscrowBusy struct {
	ShardID string
	Epoch   int
}

// EscrowRoundDone 是分片向客户端回报的单个迁移实例完成事件。
// 仅 preempt_escrow 使用；旧 schema 不处理该命令。
type EscrowRoundDone struct {
	Epoch       int
	MigID       string
	Account     string
	SourceShard int
	DestShard   int
	Status      params.EscrowStatus
	Height      int
}

type Mig2 struct {
	TXmig2s []*core.TXmig2
	ShardID string
}

type Announce struct {
	TXanns  []*core.TXann
	ShardID string
}

type ChangeAndPending struct {
	Change     float64
	PendingTxs []*core.Transaction
}

type ChangesAndPendings struct {
	TXnss   []*core.TXns
	List    map[string]*ChangeAndPending
	ShardID string
}

type BalanceAndPending struct {
	Balance    *big.Int
	PendingTxs []*core.Transaction
}

type BalancesAndPendings struct {
	List    map[string]*BalanceAndPending
	ShardID string
}

type NaM struct {
	New_Addrs      []string
	New_Addr2shard map[string]int
}

type Txs_and_Num_of_New_State struct {
	Txs              []*core.Transaction
	BlockSize        int
	Num_of_New_State int
}

// low latency
type LL_Block struct {
	ShardID int
	Block   *core.Block
	//后半数量
	Cnum int
	//片内数量
	Nnum int
	//后半总延迟
	Clatency int
	//片内总延迟
	Nlatency int
	//片内平均手续费
	Nfee float64
	//已进入系统片内数量
	Sys_Nnum int
	//已进入系统跨分片数量
	Sys_Cnum int
}

const prefixCMDLength = 12

type command string

const (
	// cRequest    command = "request"
	cPrePrepare   command = "preprepare"
	cPrepare      command = "prepare"
	cCommit       command = "commit"
	cRequestBlock command = "requestBlock"
	cSendBlock    command = "sendBlock"
	cReply        command = "reply"

	cClient   command = "client"
	cRelay    command = "relay"
	cRelayAck command = "relayAck"
	cTXmig1   command = "txmig1"
	cAnnounce command = "announce"
	cCaP      command = "csAps"

	cStop    command = "stop"
	cLLBlock command = "LLblock"
	cLLT     command = "LLT"

	cNewMap                command = "newMap"
	cEpochCh               command = "epochchange"
	cMigrateWanted         command = "migwanted"
	cPendingTXs            command = "pendingTXs"
	cNumOfMigratedTXsAddrs command = "migTXsAddr#"
	cUnchangedState        command = "#ofUnchange"

	cBalanceAndPending command = "balance&TX"
	cSure              command = "sure"
	cSettle            command = "settle"

	// preempt_escrow 专用命令（必须 <= 12 字节）
	cEscrowClient  command = "escrowClient"
	cEscrowAck     command = "escrowAck"
	cEscrowBatch   command = "escrowBatch"
	cEscrowGapReq  command = "escrowGapReq"
	cEscrowGapResp command = "escrowGapRes"
	cEscrowQReq    command = "escrowQReq"
	cEscrowQuies   command = "escrowQuies"
	cEscrowSettle  command = "escrowSettle"
	cEscrowDebit   command = "escrowDebit"
	cEscrowActive  command = "escrowActive"
	cEscrowDeliver command = "escrowDeliv"
	cEscrowTerm    command = "escrowTerm"
	cEscrowStart   command = "escrowStart"
	cEscrowBusy    command = "escrowBusy"
	cEscrowDone    command = "escrowDone"
)

// 默认前十二位为命令名称
func jointMessage(cmd command, content []byte) []byte {
	b := make([]byte, prefixCMDLength)
	for i, v := range []byte(cmd) {
		b[i] = v
	}
	joint := make([]byte, 0)
	joint = append(b, content...)
	return joint
}

// 默认前十二位为命令名称
func splitMessage(message []byte) (cmd string, content []byte) {
	cmdBytes := message[:prefixCMDLength]
	newCMDBytes := make([]byte, 0)
	for _, v := range cmdBytes {
		if v != byte(0) {
			newCMDBytes = append(newCMDBytes, v)
		}
	}
	cmd = string(newCMDBytes)
	content = message[prefixCMDLength:]
	return
}

// 对消息详情进行摘要
func getDigest(request *Request) string {
	b, err := json.Marshal(request)
	if err != nil {
		log.Panic(err)
	}
	hash := sha256.Sum256(b)
	//进行十六进制字符串编码
	return hex.EncodeToString(hash[:])
}
