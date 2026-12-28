package pbft

import (
	"blockEmulator/account"
	"blockEmulator/algorithm"
	"blockEmulator/core"
	"blockEmulator/params"
	"blockEmulator/utils"
	"encoding/binary"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

var (
	StartTime  int64
	all_finish chan int
	// max_commit                            int
	// max_commit_lock                       sync.Mutex
	max_commit_block      int
	max_commit_block_lock sync.Mutex
	commit_tx_set         []*core.Transaction
	commit_tx_set_lock    sync.Mutex
	pending_tx_set        []*core.Transaction
	pending_tx_set_lock   sync.Mutex
	migrationlog          *csv.Writer
	injectlog             *csv.Writer
	// preempt_escrow 注入确认/重传状态（Seq -> 未确认消息）
	escrowInjectLock                      sync.Mutex
	escrowInjectSeq                       uint64
	escrowInjectPending                   map[uint64]*escrowInjectMsg
	migration_count                       int
	migration_count_lock                  sync.Mutex
	sendtxlock                            sync.Mutex
	num_of_unfinished_migration           int
	num_of_unfinished_migration_lock      sync.Mutex
	num_of_shard_not_sending_pending      int
	num_of_shard_not_sending_pending_lock sync.Mutex
	num_of_unfinished_migrated_TXs        int
	num_of_unfinished_migrated_TXs_lock   sync.Mutex
	zero_count                            int
	zero_count_lock                       sync.Mutex
	onlyOnce_lock                         sync.Mutex

	// preempt_escrow 客户端状态（旧 schema 不使用）
	escrowClientNonces  map[int]uint64
	escrowClientEpoch   int
	escrowStartTime     int64
	escrowInjectionDone bool
	escrowFinishOnce    bool
	escrowTermEpoch     map[string]int
	escrowBusyShards    map[string]bool
	escrowClientLock    sync.Mutex
)

func RunClient(path string) {
	// txs := LoadTxsWithShard(path)
	// tx_cnt := CountTx(path)
	// finished := make([]bool, tx_cnt)
	// finished_cnt := 0
	all_finish = make(chan int)
	// max_commit = params.Config.Max_Commit
	max_commit_block = params.Config.Max_Commit_Block * params.Config.Shard_num
	migration_count = 0
	num_of_unfinished_migration = 0
	num_of_unfinished_migrated_TXs = 0
	num_of_shard_not_sending_pending = params.Config.Shard_num
	zero_count = 0
	escrowClientNonces = make(map[int]uint64)
	escrowInjectPending = make(map[uint64]*escrowInjectMsg)
	startEscrowInjectRetry()
	escrowTermEpoch = make(map[string]int)
	escrowBusyShards = make(map[string]bool)
	escrowInjectionDone = false
	escrowFinishOnce = false
	escrowClientEpoch = 0
	escrowStartTime = 0
	escrowRound.resetForEpoch(0)

	account.Account2Shard = make(map[string]int)
	account.InitEscrowState()
	go listener()

	csvFile, err := os.Create("./log/" + "migration.csv")
	if err != nil {
		log.Panic(err)
	}
	// defer csvFile.Close()
	migrationlog = csv.NewWriter(csvFile)
	migrationlog.Write([]string{"timestamp", "pagerank_time"})
	migrationlog.Flush()

	// 注入台账：客户端实际交给传输层的 txid 区间，用于与 transaction.csv 对账。
	csvFile, err = os.Create("./log/" + "client_inject.csv")
	if err != nil {
		log.Panic(err)
	}
	injectlog = csv.NewWriter(csvFile)
	injectlog.Write([]string{"timestamp", "shard", "count", "min_id", "max_id"})
	injectlog.Flush()

	txs := []*core.Transaction{}
	if params.Config.ClientSendTX {
		txs = Get_Initial_Map_And_TXS(path, account.Account2Shard)
		new_addr2shard := map[string]int{}
		new_addrs := []string{}
		algorithmbegin := time.Now().UnixMilli()
		if params.Config.MigrateBeforeInject {
			if params.Config.PorC == "PageRank" {
				//pagerank
				graph, addrs := algorithm.Pagerank_Tx2graph_And_Addrs(txs)
				Numbda := 0.85
				iters := 20
				points := algorithm.Pagerank(graph, addrs, account.Account2Shard, Numbda, iters, params.Config.Shard_num)
				new_addr2shard = algorithm.Allocate(points)
				for _, acc := range addrs {
					if account.Account2Shard[acc] != new_addr2shard[acc] {
						new_addrs = append(new_addrs, acc)
					} else {
						delete(new_addr2shard, acc)
					}
				}
			}

			if params.Config.PorC == "CLPA" {
				//clpa
				clapstate := new(algorithm.CLPAState)
				belta := 0.5
				iterarion := 10
				clapstate.Init_CLPAState(belta, iterarion, params.Config.Shard_num)
				for _, tx := range txs {
					from, to := hex.EncodeToString(tx.Sender), hex.EncodeToString(tx.Recipient)
					if from == to {
						continue
					}
					s := algorithm.Vertex{Addr: from}
					r := algorithm.Vertex{Addr: to}
					clapstate.AddEdge(s, r)
				}
				addrs_modified, map_modified := clapstate.CLPA_Partition()
				for _, acc := range addrs_modified {
					if account.Account2Shard[acc] != int(map_modified[acc]) {
						new_addr2shard[acc] = int(map_modified[acc])
						new_addrs = append(new_addrs, acc)
					}
				}
			}

			if params.Config.PorC == "LBF" {
				//lbf
				lbfstate := new(algorithm.LBFState)
				alpha := 0.5
				lbfstate.Init_LBFState(alpha, params.Config.Shard_num)
				for _, tx := range txs {
					from, to := hex.EncodeToString(tx.Sender), hex.EncodeToString(tx.Recipient)
					if from == to {
						continue
					}
					s := algorithm.Vertex{Addr: from}
					r := algorithm.Vertex{Addr: to}
					if tx.IsRelay || tx.Relay_Lock {
						// 只有 r指向s，相当于r的权重+1，s不加
						lbfstate.AddEdge(s, r, 1)
					}
					lbfstate.AddEdge(s, r, 0)
				}
				addrs_modified, map_modified := lbfstate.LBF_Partition()
				for _, acc := range addrs_modified {
					if account.Account2Shard[acc] != map_modified[acc] {
						new_addr2shard[acc] = map_modified[acc]
						new_addrs = append(new_addrs, acc)
					}
				}
			}

			if params.Config.PorC == "METIS" {
				metisstate := new(algorithm.METISState)
				alpha := 0.5
				metisstate.Init_METISState(alpha, params.Config.Shard_num)
				for _, tx := range txs {
					from, to := hex.EncodeToString(tx.Sender), hex.EncodeToString(tx.Recipient)
					if from == to {
						continue
					}
					s := algorithm.Vertex{Addr: from}
					r := algorithm.Vertex{Addr: to}
					metisstate.AddEdge(s, r, 0)
				}
				addrs_modified, map_modified := metisstate.METIS_Partition()
				for _, acc := range addrs_modified {
					if account.Account2Shard[acc] != map_modified[acc] {
						new_addr2shard[acc] = map_modified[acc]
						new_addrs = append(new_addrs, acc)
					}
				}
			}
		}
		algorithmend := time.Now().UnixMilli()

		// for addr, shard := range new_addr2shard {
		// 	account.Account2Shard[addr] = shard
		// }
		SendNewAddr2Shard(new_addrs, new_addr2shard)
		s := fmt.Sprintf("%v %v", algorithmend-StartTime, algorithmend-algorithmbegin)
		migrationlog.Write(strings.Split(s, " "))
		migrationlog.Flush()
		time.Sleep(10000 * time.Millisecond)
	} else {
		Get_Initial_Map(path, account.Account2Shard)
	}

	if params.Config.IsPreemptEscrow() {
		seq := make(map[string]uint64)
		for _, tx := range txs {
			from := hex.EncodeToString(tx.Sender)
			seq[from]++
			escrowClientNonces[tx.Id] = seq[from]
		}
	}

	// //10W笔交易注入完停止
	// var counttime func(int64) = func(t int64) {
	// 	//打包所有类型交易
	// 	for time.Now().Unix()-t != int64(60*3000/params.Config.Inject_speed+10) {
	// 	}

	// 	//只打包片内交易
	// 	// for time.Now().Unix() - t != int64(400000 / params.Config.Inject_speed + 10) {
	// 	// }

	// all_finish <- 1
	// }

	// if params.Config.Algorithm {
	// 	读取前5W笔交易
	// 	用算法决定新的映射，得到 new_addr2shard，然后 'SendNewAddr2Shard(new_addr2shard)'
	// }

	time.Sleep(5000 * time.Millisecond)
	StartTime = time.Now().Unix()
	Sendtime(StartTime)
	if params.Config.ClientSendTX {
		for time.Now().Unix()-StartTime != 2 {

		}
		if params.Config.IsPreemptEscrow() {
			go func() {
				InjectEscrowTXS(txs)
				// 等注入确认（或超时）再收尾，避免重传还在路上就停机。
				if left := waitEscrowInjectAcks(15 * time.Second); left != 0 {
					fmt.Printf("preempt_escrow: 注入结束时仍有 %d 条消息未确认\n", left)
				}
				escrowClientLock.Lock()
				escrowInjectionDone = true
				escrowClientLock.Unlock()
				checkEscrowFinish()
			}()
		} else {
			go InjectTXS(txs)
		}
	}

	// go counttime(StartTime)

	// if params.Config.Stop_When_Migrating { //若迁移时要暂停
	// 	go waitread()
	// }

	<-all_finish
	for shardID, nodes := range params.NodeTable {
		for nodeID, addr := range nodes {
			fmt.Printf("客户端向分片%v的节点%v发送终止运行消息\n", shardID, nodeID)
			m := jointMessage(cStop, nil)
			utils.TcpDial(m, addr)
		}
	}

	fmt.Printf("停止时间：%v\n", time.Now().Unix()-StartTime)
	// time.Sleep(10000 * time.Millisecond)

	// time.Sleep(15 * time.Second)
	// utils.TxDelayCsv()

}

// 消息监听器
func listener() {
	listen, err := net.Listen("tcp", params.ClientAddr)
	if err != nil {
		log.Panic(err)
	}
	fmt.Printf("客户端开启监听，地址：%s\n", params.ClientAddr)
	defer listen.Close()

	for {
		conn, err := listen.Accept()
		if err != nil {
			log.Panic(err)
		}
		go connHandler(conn)
		// time.Sleep(10 * time.Millisecond)
		// b, err := ioutil.ReadAll(conn)
		// if err != nil {
		// 	log.Panic(err)
		// }
		// conn.Close()
		// handle(b)
	}
}

// // 读取连接数据
// func connHandler(conn net.Conn) {
// 	defer conn.Close()
// 	reader := bufio.NewReader(conn)
// 	for {
// 		b, err := reader.ReadBytes('\n')
// 		switch err {
// 		case nil:
// 			handle(b)
// 		case io.EOF:
// 			log.Println("client closed the connection by terminating the process")
// 			return
// 		default:
// 			log.Printf("error: %v\n", err)
// 			return
// 		}
// 	}
// }

// 读取连接数据，利用长度前缀防粘包
func connHandler(conn net.Conn) {
	defer conn.Close()
	for {
		// 创建一个字节切片来存储消息长度前缀
		lengthPrefix := make([]byte, 4)

		// 读取消息长度前缀（ReadFull：长度前缀必须读满 4 字节，否则长度解析会有偏差）
		if _, err := io.ReadFull(conn, lengthPrefix); err != nil {
			// 对端关闭 / 连接被重置属于正常断连，不能因此 log.Fatal 终止客户端。
			if err != io.EOF && !errors.Is(err, net.ErrClosed) {
				log.Println("Error reading message length prefix:", err.Error())
			}
			return
		}

		// 将消息长度前缀解析为一个无符号整数
		length := binary.BigEndian.Uint32(lengthPrefix)

		// 创建一个字节切片来存储消息内容
		message := make([]byte, length)

		// 读取消息内容
		if _, err := io.ReadFull(conn, message); err != nil {
			if err != io.EOF && !errors.Is(err, net.ErrClosed) {
				log.Println("Error reading message:", err.Error())
			}
			return
		}

		handle(message)
	}
}

// 消息处理器
func handle(data []byte) {
	cmd, content := splitMessage(data)
	switch command(cmd) {
	// case cReply:
	// 	ids := new([]int)
	// 	err := json.Unmarshal(content, ids)
	// 	if err != nil {
	// 		log.Panic(err)
	// 	}
	// 	for _, id := range *ids {
	// 		if !finished[id] {
	// 			finished[id] = true
	// 			finished_cnt += 1
	// 			//收到全部交易上链就停止
	// 			if finished_cnt == 100000 {
	// 				all_finish <- 1
	// 				break
	// 			}

	// 			// if finished_cnt == 4000 {
	// 			// 	all_finish <- 1
	// 			// 	break
	// 			// }
	// 		}
	// 	}
	case cReply:
		txs_and_numofNS := new(Txs_and_Num_of_New_State)
		err := json.Unmarshal(content, txs_and_numofNS)
		if err != nil {
			log.Panic(err)
		}
		txs := txs_and_numofNS.Txs
		blocksize := txs_and_numofNS.BlockSize

		max_commit_block_lock.Lock()
		num_of_unfinished_migration_lock.Lock()
		num_of_unfinished_migrated_TXs_lock.Lock()

		num_of_unfinished_migration -= txs_and_numofNS.Num_of_New_State
		if num_of_unfinished_migration < 0 {
			log.Panic("剩余未迁移账户数量为负数，出错啦！")
		} else if num_of_unfinished_migration == 0 && num_of_unfinished_migrated_TXs == 0 {
			fmt.Println("所有迁移都完成啦！")
			if max_commit_block < 0 {
				max_commit_block = params.Config.Max_Commit_Block * params.Config.Shard_num
			}
		}

		num_of_unfinished_migrated_TXs_lock.Unlock()
		num_of_unfinished_migration_lock.Unlock()
		max_commit_block_lock.Unlock()

		// max_commit_lock.Lock()
		// fmt.Printf("距离10W上链交易长度：%v\n\n", max_commit-len(txs))
		// max_commit_lock.Unlock()

		max_commit_block_lock.Lock()
		fmt.Printf("距离下一次迁移长度：%v\n\n", max_commit_block)
		max_commit_block_lock.Unlock()

		zero_count_lock.Lock()
		if blocksize == 0 {
			zero_count++
			if zero_count == 5*params.Config.Shard_num {
				if params.Config.IsPreemptEscrow() && !escrowInjectionDone {
					// 注入还没完成：此刻的空块不能当作停机凭据，否则会丢掉尚未注入的交易。
					fmt.Println("检测到连续空块，但注入尚未完成，继续等待 ...")
					zero_count = 0
				} else if !params.Config.IsPreemptEscrow() || migration_count == 0 {
					fmt.Println("收到每个分片连续5个空块，停止系统运行！")
					all_finish <- 1
				} else {
					fmt.Println("收到每个分片连续5个空块，等待 preempt_escrow 迁移 drain...")
					go checkEscrowFinish()
				}
			}
		} else {
			zero_count = 0
		}
		zero_count_lock.Unlock()

		// max_commit_lock.Lock()
		max_commit_block_lock.Lock()
		commit_tx_set_lock.Lock()
		num_of_unfinished_migration_lock.Lock()
		num_of_unfinished_migrated_TXs_lock.Lock()
		for _, tx := range txs {

			// max_commit--
			commit_tx_set = append(commit_tx_set, tx)
			// if max_commit == 900000 {
			// 	fmt.Printf("\n 10W啦！ \n")
			// }

			// if max_commit == 0 {
			// 	fmt.Printf("\n 100000啦！ \n")
			// 	// fmt.Printf("\n 1W啦！ \n")
			// }

			if max_commit_block == 0 {
				fmt.Printf("\n 每个分片出%d啦！ \n", params.Config.Max_Commit_Block)
				// fmt.Printf("\n 1W啦！ \n")
			}

			onlyOnce_lock.Lock()
			// if params.Config.PorC != "MONOXIDE" && params.Config.OnlyOnce > 0 && max_commit <= 0 && num_of_unfinished_migration == 0 && num_of_unfinished_migrated_TXs == 0 {
			if params.Config.PorC != "MONOXIDE" && params.Config.OnlyOnce > 0 && max_commit_block <= 0 && num_of_unfinished_migration == 0 && num_of_unfinished_migrated_TXs == 0 {
				num_of_unfinished_migration = 1
				num_of_unfinished_migrated_TXs = 1
				if !params.Config.IsPreemptEscrow() {
					// escrow 的预算在 CLPA 生成非空计划时才扣，空计划不算实际迁移。
					params.Config.OnlyOnce--
				}
				SendMigrateWanted()
			}
			onlyOnce_lock.Unlock()
		}
		max_commit_block--

		num_of_unfinished_migrated_TXs_lock.Unlock()
		num_of_unfinished_migration_lock.Unlock()
		commit_tx_set_lock.Unlock()
		// max_commit_lock.Unlock()
		max_commit_block_lock.Unlock()
	case cAnnounce:
		announce := new(Announce)
		err := json.Unmarshal(content, announce)
		if err != nil {
			log.Panic(err)
		}
		fmt.Printf("client已接收到分片%v发来通知 \n", announce.ShardID)
		sendtxlock.Lock()
		account.Account2ShardLock.Lock()
		for _, v := range announce.TXanns {
			account.Account2Shard[v.Address] = params.ShardTable[announce.ShardID]
		}
		account.Account2ShardLock.Unlock()
		sendtxlock.Unlock()
	case cPendingTXs:
		pendingtxs := []*core.Transaction{}
		err := json.Unmarshal(content, &pendingtxs)
		if err != nil {
			log.Panic(err)
		}

		escrowEmptyPlan := false
		escrowPlanCount := 0

		pending_tx_set_lock.Lock()
		num_of_shard_not_sending_pending_lock.Lock()
		// max_commit_lock.Lock()
		commit_tx_set_lock.Lock()
		num_of_unfinished_migration_lock.Lock()
		num_of_unfinished_migrated_TXs_lock.Lock()

		pending_tx_set = append(pending_tx_set, pendingtxs...)
		num_of_shard_not_sending_pending--
		if num_of_shard_not_sending_pending == 0 {
			fmt.Println("所有分片都发送了pending！\n")
			tx_set := pending_tx_set
			// tx_set := append(commit_tx_set, pending_tx_set...)
			new_addr2shard := map[string]int{}
			new_addrs := []string{}
			algorithmbegin := time.Now().UnixMilli()
			if params.Config.PorC == "PageRank" {
				//pagerank
				graph, addrs := algorithm.Pagerank_Tx2graph_And_Addrs(tx_set)
				Numbda := 0.85
				iters := 20
				points := algorithm.Pagerank(graph, addrs, account.Account2Shard, Numbda, iters, params.Config.Shard_num)
				new_addr2shard = algorithm.Allocate(points)
				for _, acc := range addrs {
					if account.Account2Shard[acc] != new_addr2shard[acc] {
						new_addrs = append(new_addrs, acc)
					} else {
						delete(new_addr2shard, acc)
					}
				}
			}

			if params.Config.PorC == "CLPA" {
				//clpa
				clapstate := new(algorithm.CLPAState)
				belta := 0.5
				iterarion := 10
				clapstate.Init_CLPAState(belta, iterarion, params.Config.Shard_num)
				for _, tx := range tx_set {
					from, to := hex.EncodeToString(tx.Sender), hex.EncodeToString(tx.Recipient)
					if from == to {
						continue
					}
					s := algorithm.Vertex{Addr: from}
					r := algorithm.Vertex{Addr: to}
					clapstate.AddEdge(s, r)
				}
				addrs_modified, map_modified := clapstate.CLPA_Partition()
				for _, acc := range addrs_modified {
					if account.Account2Shard[acc] != int(map_modified[acc]) {
						new_addr2shard[acc] = int(map_modified[acc])
						new_addrs = append(new_addrs, acc)
					}
				}
			}

			if params.Config.PorC == "LBF" {
				//lbf
				lbfstate := new(algorithm.LBFState)
				alpha := 0.5
				lbfstate.Init_LBFState(alpha, params.Config.Shard_num)
				for _, tx := range tx_set {
					from, to := hex.EncodeToString(tx.Sender), hex.EncodeToString(tx.Recipient)
					if from == to {
						continue
					}
					s := algorithm.Vertex{Addr: from}
					r := algorithm.Vertex{Addr: to}
					if tx.IsRelay || tx.Relay_Lock {
						// 只有 r指向s，相当于r的权重+1，s不加
						lbfstate.AddEdge(s, r, 1)
					}
					lbfstate.AddEdge(s, r, 0)
				}
				addrs_modified, map_modified := lbfstate.LBF_Partition()
				for _, acc := range addrs_modified {
					if account.Account2Shard[acc] != map_modified[acc] {
						new_addr2shard[acc] = map_modified[acc]
						new_addrs = append(new_addrs, acc)
					}
				}
			}

			if params.Config.PorC == "METIS" {
				metisstate := new(algorithm.METISState)
				alpha := 0.5
				metisstate.Init_METISState(alpha, params.Config.Shard_num)
				for _, tx := range tx_set {
					from, to := hex.EncodeToString(tx.Sender), hex.EncodeToString(tx.Recipient)
					if from == to {
						continue
					}
					s := algorithm.Vertex{Addr: from}
					r := algorithm.Vertex{Addr: to}
					metisstate.AddEdge(s, r, 0)
				}
				addrs_modified, map_modified := metisstate.METIS_Partition()
				for _, acc := range addrs_modified {
					if account.Account2Shard[acc] != map_modified[acc] {
						new_addr2shard[acc] = map_modified[acc]
						new_addrs = append(new_addrs, acc)
					}
				}
			}

			if params.Config.Stop_When_Migrating {
				for addr, shard := range new_addr2shard {
					account.Account2Shard[addr] = shard
				}
			}
			algorithmend := time.Now().UnixMilli()
			if params.Config.IsPreemptEscrow() {
				var srcShards map[string]int
				if len(new_addrs) != 0 {
					srcShards = make(map[string]int, len(new_addrs))
					account.Account2ShardLock.Lock()
					for _, addr := range new_addrs {
						if sid, ok := account.Account2Shard[addr]; ok {
							srcShards[addr] = sid
						}
					}
					account.Account2ShardLock.Unlock()
				}
				escrowClientLock.Lock()
				epoch := escrowClientEpoch
				if len(new_addrs) == 0 {
					escrowRound.markEmptyPlan(epoch)
					escrowEmptyPlan = true
					// 先占位，阻止 cReply 在恢复倒计数前再次触发。
					num_of_unfinished_migration = 1
					num_of_unfinished_migrated_TXs = 1
				} else if n, ok := escrowRound.registerPlan(epoch, new_addrs, new_addr2shard, srcShards); ok {
					escrowPlanCount = n
					num_of_unfinished_migration = n
					num_of_unfinished_migrated_TXs = n
				} else {
					// 不应发生（已有活动计划或 epoch 不匹配）：按空计划处理，避免挂起。
					escrowRound.markEmptyPlan(epoch)
					escrowEmptyPlan = true
					num_of_unfinished_migration = 1
					num_of_unfinished_migrated_TXs = 1
				}
				escrowClientLock.Unlock()
			} else {
				num_of_unfinished_migration = len(new_addrs)
				num_of_unfinished_migrated_TXs = len(new_addrs)
			}

			SendNewAddr2Shard(new_addrs, new_addr2shard)
			s := fmt.Sprintf("%v %v", algorithmend-StartTime, algorithmend-algorithmbegin)
			migrationlog.Write(strings.Split(s, " "))
			migrationlog.Flush()

			num_of_shard_not_sending_pending = params.Config.Shard_num
			// max_commit = params.Config.Max_Commit
			commit_tx_set = []*core.Transaction{}
			pending_tx_set = []*core.Transaction{}
		}

		num_of_unfinished_migrated_TXs_lock.Unlock()
		num_of_unfinished_migration_lock.Unlock()
		commit_tx_set_lock.Unlock()
		// max_commit_lock.Unlock()
		num_of_shard_not_sending_pending_lock.Unlock()
		pending_tx_set_lock.Unlock()

		if params.Config.IsPreemptEscrow() {
			if escrowEmptyPlan {
				finishEscrowEmptyPlan()
			} else if escrowPlanCount > 0 {
				consumeEscrowOnlyOnce()
				escrowClientLock.Lock()
				epoch := escrowClientEpoch
				escrowClientLock.Unlock()
				fmt.Printf("[escrow][round] plan epoch=%d planned=%d\n", epoch, escrowPlanCount)
			}
		}

	case cNumOfMigratedTXsAddrs:
		var NumOfMigratedTXsAddrs int
		err := json.Unmarshal(content, &NumOfMigratedTXsAddrs)
		if err != nil {
			log.Panic(err)
		}

		num_of_shard_not_sending_pending_lock.Lock()
		num_of_unfinished_migrated_TXs_lock.Lock()
		num_of_unfinished_migrated_TXs -= NumOfMigratedTXsAddrs
		if num_of_shard_not_sending_pending == 0 {
			fmt.Println("所有pending交易都迁移完成！\n")
		}
		num_of_unfinished_migrated_TXs_lock.Unlock()
		num_of_shard_not_sending_pending_lock.Unlock()

	case cUnchangedState:
		var UnchangedState int
		err := json.Unmarshal(content, &UnchangedState)
		if err != nil {
			log.Panic(err)
		}

		num_of_unfinished_migration_lock.Lock()
		num_of_unfinished_migration -= UnchangedState
		num_of_unfinished_migration_lock.Unlock()

	case cEscrowAck:
		var a EscrowClientAck
		if err := json.Unmarshal(content, &a); err == nil {
			escrowInjectLock.Lock()
			delete(escrowInjectPending, a.Seq)
			escrowInjectLock.Unlock()
		}

	case cEscrowActive:
		a := core.DecodeEscrowActivate(content)
		if a == nil {
			break
		}
		sendtxlock.Lock()
		account.Account2ShardLock.Lock()
		account.Account2Shard[a.Address] = a.DestShard
		account.Account2ShardLock.Unlock()
		sendtxlock.Unlock()
		account.SetLastNonce(a.Address, a.NuStart)

	case cEscrowTerm:
		var t EscrowTerm
		if err := json.Unmarshal(content, &t); err != nil {
			log.Panic(err)
		}
		escrowClientLock.Lock()
		if t.Epoch == escrowClientEpoch {
			escrowTermEpoch[t.ShardID] = t.Epoch
			escrowBusyShards[t.ShardID] = false
		}
		escrowClientLock.Unlock()
		checkEscrowFinish()

	case cEscrowBusy:
		var b EscrowBusy
		if err := json.Unmarshal(content, &b); err != nil {
			log.Panic(err)
		}
		escrowClientLock.Lock()
		if b.Epoch == escrowClientEpoch {
			escrowBusyShards[b.ShardID] = true
			// busy 后该 shard 的旧 terminal 不再有效
			delete(escrowTermEpoch, b.ShardID)
		}
		escrowClientLock.Unlock()

	case cEscrowDone:
		var d EscrowRoundDone
		if err := json.Unmarshal(content, &d); err != nil {
			log.Panic(err)
		}
		handleEscrowRoundDone(d)

	default:
		log.Panic()
	}

}

// func CountTx(path string) int {
// 	file, err := os.Open(path)
// 	if err != nil {
// 		log.Panic()
// 	}
// 	defer file.Close()
// 	r := csv.NewReader(file)
// 	_, err = r.Read()
// 	if err != nil {
// 		log.Panic()
// 	}
// 	cnt := 0
// 	for {
// 		_, err := r.Read()
// 		// fmt.Printf("%v %v %v\n", row[0][2:], row[1][2:], row[2])
// 		if err != nil && err != io.EOF {
// 			log.Panic()
// 		}
// 		if err == io.EOF {
// 			break
// 		}
// 		cnt += 1
// 	}
// 	return cnt
// }

func Sendtime(t int64) {
	// 将该分片的最新平均交易费用发送到所有分片
	time, err := json.Marshal(t)
	if err != nil {
		log.Panic(err)
	}
	m := jointMessage(cLLT, time)
	for _, nodes := range params.NodeTable {
		for _, node := range nodes {
			utils.TcpDial(m, node)
			fmt.Printf("客户端发送初始时间：%v\n", t)
		}
	}
	fmt.Println()
}

// func waitread() {
// 	for {
// 		reader := bufio.NewReader(os.Stdin)
// 		fmt.Println("请输入数字1发送换epoch指令，按回车结束")
// 		fmt.Print("-> ")
// 		//遇到换行符就停
// 		text, err := reader.ReadString('\n')
// 		//删除掉最后的换行符和回车
// 		text = strings.TrimSuffix(text, "\n")
// 		//在Windows中按回车会出现\r，也要删除。即使没有\r也只会返回原本的text
// 		text = strings.TrimSuffix(text, "\r")
// 		if err != nil {
// 			panic(fmt.Errorf("发生致命错误：%w \n", err))
// 		}

// 		switch text {
// 		case "1":
// 			SendEpochChange()
// 		case "2":
// 			for shardID, nodes := range params.NodeTable {
// 				for nodeID, addr := range nodes {
// 					fmt.Printf("客户端向分片%v的节点%v发送终止运行消息\n", shardID, nodeID)
// 					m := jointMessage(cStop, nil)
// 					utils.TcpDial(m, addr)
// 				}
// 			}
// 			all_finish <- 1

// 		default:
// 			fmt.Println("只能输入数字1")
// 		}
// 	}
// }

func SendEpochChange() {
	// str := "epochchange"
	// ec, err := json.Marshal(str)
	// if err != nil {
	// 	log.Panic(err)
	// }

	message := jointMessage(cEpochCh, nil)

	for k, v := range params.NodeTable {
		// if k == params.Config.ShardID {
		// 	continue
		// }
		target_leader := v["N0"]
		fmt.Printf("正在向分片%v的主节点发送epochCHANGE消息\n", k)
		go utils.TcpDial(message, target_leader)
	}
}

func SendMigrateWanted() {
	// str := "epochchange"
	// ec, err := json.Marshal(str)
	// if err != nil {
	// 	log.Panic(err)
	// }

	if params.Config.IsPreemptEscrow() {
		SendEscrowStart()
	}

	message := jointMessage(cMigrateWanted, nil)

	for k, v := range params.NodeTable {
		// if k == params.Config.ShardID {
		// 	continue
		// }
		target_leader := v["N0"]
		fmt.Printf("正在向分片%v的主节点发送MigrateWanted消息\n", k)
		go utils.TcpDial(message, target_leader)
	}
}

// SendEscrowStart 在每轮迁移开始时广播 epoch，让空闲分片也参与 terminal 统计。
func SendEscrowStart() {
	escrowClientLock.Lock()
	escrowClientEpoch++
	epoch := escrowClientEpoch
	escrowStartTime = time.Now().Unix()
	escrowTermEpoch = make(map[string]int)
	escrowBusyShards = make(map[string]bool)
	escrowRound.resetForEpoch(epoch)
	escrowClientLock.Unlock()

	b, _ := json.Marshal(EscrowStart{Epoch: epoch})
	for _, v := range params.NodeTable {
		if addr := v["N0"]; addr != "" {
			utils.TcpDial(jointMessage(cEscrowStart, b), addr)
		}
	}
}

// checkEscrowFinish 等所有分片在当前 epoch 上报 terminal 且无 busy。
func checkEscrowFinish() {
	if !params.Config.IsPreemptEscrow() {
		return
	}
	escrowClientLock.Lock()
	if escrowFinishOnce || !escrowInjectionDone {
		escrowClientLock.Unlock()
		return
	}
	// 给源分片至少一个块的时间创建 escrow/busy，避免在迁移真正开始前
	// 因空闲分片过早上报 terminal 而停止。
	if time.Now().Unix()-escrowStartTime < 2*int64(params.Config.Block_interval) {
		escrowClientLock.Unlock()
		return
	}
	if len(escrowTermEpoch) < params.Config.Shard_num {
		escrowClientLock.Unlock()
		return
	}
	for shard := range params.NodeTable {
		if escrowTermEpoch[shard] != escrowClientEpoch || escrowBusyShards[shard] {
			escrowClientLock.Unlock()
			return
		}
	}
	escrowFinishOnce = true
	escrowClientLock.Unlock()

	fmt.Println("preempt_escrow: 所有分片迁移均为 terminal，停止系统运行")
	all_finish <- 1
}

func SendNewAddr2Shard(new_addrs []string, new_addr2shard map[string]int) {
	nam := &NaM{new_addrs, new_addr2shard}
	na, err := json.Marshal(&nam)
	if err != nil {
		log.Panic(err)
	}

	message := jointMessage(cNewMap, na)
	// 空轮次（分区算法没改变任何映射）不计入迁移次数：分片不会建立 escrow 状态，
	// 也不会上报 terminal；若计数，客户端会一直等到超时也停不下来。
	// 初始映射阶段（MigrateBeforeInject 关闭时）同样是空轮次，也属于这种情况。
	if len(new_addrs) != 0 {
		migration_count++
		fmt.Printf("\n次数：%v  时间：%v\n", migration_count, time.Now().Unix()-StartTime)
	}
	for k, v := range params.NodeTable {
		target_leader := v["N0"]
		fmt.Printf("正在向分片%v的主节点发送新的映射\n", k)
		go utils.TcpDial(message, target_leader)
	}
}

func Get_Initial_Map(path string, Account2Shard map[string]int) {

	file, err := os.Open(path)
	if err != nil {
		log.Panic()
	}
	defer file.Close()

	r := csv.NewReader(file)
	_, err = r.Read()
	if err != nil {
		log.Panic()
	}
	for i := 0; i < 1000000; i++ {
		// for i := 0; i < 500000; i++ {
		row, err := r.Read()
		// fmt.Printf("%v %v %v\n", row[0][2:], row[1][2:], row[2])
		if err != nil && err != io.EOF {
			log.Panic()
		}
		if err == io.EOF {
			break
		}
		// 所有交易读入内存（不再只是读入本分片交易
		senderstr, recipientstr := row[1][2:], row[2][2:]

		//将初始账户的映射弄好
		Account2Shard[senderstr] = utils.Addr2Shard(senderstr)
		Account2Shard[recipientstr] = utils.Addr2Shard(recipientstr)
	}
}

func Get_Initial_Map_And_TXS(path string, Account2Shard map[string]int) []*core.Transaction {
	txs := make([]*core.Transaction, 0)
	txid := 0

	file, err := os.Open(path)
	if err != nil {
		log.Panic()
	}
	defer file.Close()

	r := csv.NewReader(file)
	_, err = r.Read()
	if err != nil {
		log.Panic()
	}
	for i := 0; i < 1000000; i++ {
		// for i := 0; i < 500000; i++ {
		row, err := r.Read()
		// fmt.Printf("%v %v %v\n", row[0][2:], row[1][2:], row[2])
		if err != nil && err != io.EOF {
			log.Panic()
		}
		if err == io.EOF {
			break
		}
		// 所有交易读入内存（不再只是读入本分片交易
		senderstr, recipientstr := row[1][2:], row[2][2:]
		sender, _ := hex.DecodeString(row[1][2:])
		recipient, _ := hex.DecodeString(row[2][2:])
		value := new(big.Int)
		var ok bool
		// value, ok := value.SetString(row[3], 10)
		// if !ok {
		// 	log.Panic()
		// }
		// 用 basename 判定数据集格式，允许把数据文件放在子目录（如 smoke/20W.csv），
		// 否则带目录的路径会落到错误的分支、按错误列号解析。
		if base := filepath.Base(path); base == "0to999999_BlockTransaction.csv" || base == "300W.csv" || base == "100W.csv" || base == "50W.csv" || base == "20W.csv" || base == "200W.csv" {
			if row[5] != "None" || row[6] == "1" || row[7] == "1" || len(row[4][2:]) != 40 || len(row[3][2:]) != 40 || row[4] == row[3] {
				continue
			}
			senderstr, recipientstr = row[3][2:], row[4][2:]
			sender, _ = hex.DecodeString(row[3][2:])
			recipient, _ = hex.DecodeString(row[4][2:])
			value, ok = value.SetString(row[8], 10)
			if !ok {
				log.Panic()
			}
		}

		txs = append(txs, &core.Transaction{
			Sender:             sender,
			Recipient:          recipient,
			Value:              value,
			Id:                 txid,
			RequestTime:        -1,
			Second_RequestTime: -1,
			CommitTime:         -1,
			LockTime:           -1,
			UnlockTime:         -1,
		})
		txid++

		//将初始账户的映射弄好
		Account2Shard[senderstr] = utils.Addr2Shard(senderstr)
		Account2Shard[recipientstr] = utils.Addr2Shard(recipientstr)
	}
	return txs
}

// escrowInjectMsg 是一条等待确认的注入消息。
type escrowInjectMsg struct {
	Shard int
	Addr  string
	Txs   []*core.EscrowTx
	Sent  int64
}

// sendEscrowInject 发送一条注入消息并记录待确认。
// 分片处理完会回 EscrowClientAck；未确认的消息由 startEscrowInjectRetry 重发，
// 分片按 Seq 去重，重发幂等。
func sendEscrowInject(shardID int, addr string, txs []*core.EscrowTx) {
	escrowInjectLock.Lock()
	escrowInjectSeq++
	seq := escrowInjectSeq
	if escrowInjectPending == nil {
		escrowInjectPending = make(map[uint64]*escrowInjectMsg)
	}
	escrowInjectPending[seq] = &escrowInjectMsg{Shard: shardID, Addr: addr, Txs: txs, Sent: time.Now().UnixMilli()}
	escrowInjectLock.Unlock()

	transmitEscrowInject(seq, addr, txs)
}

func transmitEscrowInject(seq uint64, addr string, txs []*core.EscrowTx) {
	b, err := json.Marshal(EscrowTxsFromClient{Seq: seq, Txs: txs})
	if err != nil {
		log.Panic(err)
	}
	utils.TcpDial(jointMessage(cEscrowClient, b), addr)
}

// startEscrowInjectRetry 定期重发未确认的注入消息。
func startEscrowInjectRetry() {
	go func() {
		for {
			time.Sleep(2 * time.Second)
			now := time.Now().UnixMilli()
			type item struct {
				seq  uint64
				addr string
				txs  []*core.EscrowTx
			}
			var resend []item
			escrowInjectLock.Lock()
			for seq, p := range escrowInjectPending {
				if now-p.Sent >= 3000 {
					p.Sent = now
					resend = append(resend, item{seq: seq, addr: p.Addr, txs: p.Txs})
				}
			}
			escrowInjectLock.Unlock()
			for _, it := range resend {
				go transmitEscrowInject(it.seq, it.addr, it.txs)
			}
		}
	}()
}

// waitEscrowInjectAcks 等所有注入被确认（或超时），返回仍未确认的条数。
func waitEscrowInjectAcks(timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for {
		escrowInjectLock.Lock()
		n := len(escrowInjectPending)
		escrowInjectLock.Unlock()
		if n == 0 || time.Now().After(deadline) {
			return n
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// logInjectRange 记录一次注入消息覆盖的 txid 区间。
// 用于对账：客户端注入的 id 总数应当等于
// 提交（transaction.csv）+ 委托（batch ntx）+ 丢弃（S*_intake.csv）+ 残留（queue_dump）。
func logInjectRange(shardID, n, lo, hi int) {
	if injectlog == nil || n == 0 {
		return
	}
	injectlog.Write([]string{
		fmt.Sprintf("%d", time.Now().UnixMilli()),
		fmt.Sprintf("%d", shardID),
		fmt.Sprintf("%d", n),
		fmt.Sprintf("%d", lo),
		fmt.Sprintf("%d", hi),
	})
	injectlog.Flush()
}

func InjectTXS(txs []*core.Transaction) {
	cnt := 0
	for {
		inject_speed := params.Config.Inject_speed
		time.Sleep(2 * time.Second)
		upperBound := utils.Min(cnt+2*inject_speed, len(txs))

		sendtxlock.Lock()
		account.Account2ShardLock.Lock()
		to_send := make([][]*core.Transaction, params.Config.Shard_num)

		for i := cnt; i < upperBound; i++ {
			addr := hex.EncodeToString(txs[i].Sender)
			senderSID := account.Account2Shard[addr]
			txs[i].RequestTime = time.Now().UnixMilli()
			txs[i].TxHash = txs[i].Hash()
			to_send[senderSID] = append(to_send[senderSID], txs[i])
		}
		account.Account2ShardLock.Unlock()
		sendtxlock.Unlock()

		for k, v := range params.NodeTable {
			ktxs := to_send[params.ShardTable[k]]
			if len(ktxs) != 0 {
				target_leader := v["N0"]
				c := TxFromClient{
					Txs: ktxs,
				}
				bc, err := json.Marshal(c)
				if err != nil {
					log.Panic(err)
				}

				// fmt.Printf("正在向分片%v的主节点发送交易\n", k)
				message := jointMessage(cClient, bc)
				logInjectRange(params.ShardTable[k], len(ktxs), ktxs[0].Id, ktxs[len(ktxs)-1].Id)
				go utils.TcpDial(message, target_leader)
			}
		}

		cnt = upperBound

		if cnt == len(txs) {
			fmt.Println()
			// fmt.Println("注入100000")
			// fmt.Println("注入10000")
			fmt.Printf("注入%v\n", cnt)
			fmt.Println()
			break
		}
	}
}

// InjectEscrowTXS 是 preempt_escrow 的客户端注入路径：按数据集顺序发送，
// 并携带每个 sender 的确定性 nonce。每个批次对各分片串行发送，避免同 sender 乱序。
func InjectEscrowTXS(txs []*core.Transaction) {
	cnt := 0
	for {
		inject_speed := params.Config.Inject_speed
		time.Sleep(2 * time.Second)
		upperBound := utils.Min(cnt+2*inject_speed, len(txs))

		sendtxlock.Lock()
		account.Account2ShardLock.Lock()
		to_send := make([][]*core.EscrowTx, params.Config.Shard_num)
		for i := cnt; i < upperBound; i++ {
			tx := txs[i]
			addr := hex.EncodeToString(tx.Sender)
			senderSID := account.Account2Shard[addr]
			tx.RequestTime = time.Now().UnixMilli()
			tx.TxHash = tx.Hash()
			nonce := escrowClientNonces[tx.Id]
			to_send[senderSID] = append(to_send[senderSID], &core.EscrowTx{Tx: tx, Nonce: nonce})
		}
		account.Account2ShardLock.Unlock()
		sendtxlock.Unlock()

		for k, v := range params.NodeTable {
			ktxs := to_send[params.ShardTable[k]]
			if len(ktxs) == 0 {
				continue
			}
			if addr := v["N0"]; addr != "" {
				logInjectRange(params.ShardTable[k], len(ktxs), ktxs[0].Tx.Id, ktxs[len(ktxs)-1].Tx.Id)
				sendEscrowInject(params.ShardTable[k], addr, ktxs)
			}
		}

		cnt = upperBound
		if cnt == len(txs) {
			fmt.Printf("注入%v\n", cnt)
			break
		}
	}
}
