package pbft

import (
	"blockEmulator/params"
	"fmt"
)

// 本文件只服务 preempt_escrow 的客户端轮次调度：
// 旧 schema 仍沿用 ANN/NS 计数；escrow 在计划生成后等待每个迁移实例的真实完成回报
// （成功 = 目的分片 Debit，超时 = 源分片 Expired 恢复终态），全部实例完成后才重新装载倒计数。
// 轮次/实例去重、空计划、预算（OnlyOnce）都在这里处理。

type escrowPlannedAccount struct {
	SourceShard int
	HasSource   bool
	DestShard   int
	HasDest     bool
	Done        bool
	Status      params.EscrowStatus
	MigID       string
}

type escrowRoundDoneInfo struct {
	Epoch       int
	MigID       string
	Account     string
	SourceShard int
	DestShard   int
	Status      params.EscrowStatus
}

type escrowRoundTracker struct {
	Epoch     int
	Active    bool
	Plan      map[string]*escrowPlannedAccount
	Settled   int
	Expired   int
	DoneCount int
}

func newEscrowRoundTracker() escrowRoundTracker {
	return escrowRoundTracker{Plan: make(map[string]*escrowPlannedAccount)}
}

var escrowRound = newEscrowRoundTracker()

func (t *escrowRoundTracker) resetForEpoch(epoch int) {
	t.Epoch = epoch
	t.Active = false
	t.Plan = make(map[string]*escrowPlannedAccount)
	t.Settled = 0
	t.Expired = 0
	t.DoneCount = 0
}

// registerPlan 注册本轮 CLPA 的非空计划。返回去重后的计划账户数。
// 只接受当前 epoch 且没有未完成计划的情况。
func (t *escrowRoundTracker) registerPlan(epoch int, addrs []string, dest map[string]int, src map[string]int) (int, bool) {
	if epoch != t.Epoch || t.Active || len(addrs) == 0 {
		return 0, false
	}
	plan := make(map[string]*escrowPlannedAccount, len(addrs))
	for _, addr := range addrs {
		if addr == "" {
			continue
		}
		if _, dup := plan[addr]; dup {
			continue
		}
		p := &escrowPlannedAccount{}
		if s, ok := src[addr]; ok {
			p.SourceShard = s
			p.HasSource = true
		}
		if d, ok := dest[addr]; ok {
			p.DestShard = d
			p.HasDest = true
		}
		plan[addr] = p
	}
	if len(plan) == 0 {
		return 0, false
	}
	t.Plan = plan
	t.Active = true
	t.Settled = 0
	t.Expired = 0
	t.DoneCount = 0
	return len(plan), true
}

// markEmptyPlan 处理空计划：不建立活动轮次，不等待完成回报。
func (t *escrowRoundTracker) markEmptyPlan(epoch int) bool {
	if epoch != t.Epoch || t.Active {
		return false
	}
	t.Plan = make(map[string]*escrowPlannedAccount)
	t.Settled = 0
	t.Expired = 0
	t.DoneCount = 0
	return true
}

// markDone 记录一个完成回报。返回 accepted（是否为当前轮次的新实例完成）与
// completed（本轮计划是否刚好全部完成）。重复/迟到/旧轮次/未知账户都忽略。
func (t *escrowRoundTracker) markDone(d escrowRoundDoneInfo) (accepted bool, completed bool) {
	if !t.Active || d.Epoch != t.Epoch {
		return false, false
	}
	p, ok := t.Plan[d.Account]
	if !ok || p.Done {
		return false, false
	}
	if d.Status != params.EscrowSettled && d.Status != params.EscrowExpired {
		return false, false
	}
	if p.HasDest && d.DestShard != p.DestShard {
		return false, false
	}
	p.Done = true
	p.Status = d.Status
	p.MigID = d.MigID
	t.DoneCount++
	if d.Status == params.EscrowSettled {
		t.Settled++
	} else {
		t.Expired++
	}
	if t.DoneCount == len(t.Plan) {
		t.Active = false
		return true, true
	}
	return true, false
}

// handleEscrowRoundDone 由客户端消息监听器调用。仅 escrow schema 生效。
func handleEscrowRoundDone(d EscrowRoundDone) {
	if !params.Config.IsPreemptEscrow() {
		return
	}
	escrowClientLock.Lock()
	accepted, completed := escrowRound.markDone(escrowRoundDoneInfo{
		Epoch: d.Epoch, MigID: d.MigID, Account: d.Account,
		SourceShard: d.SourceShard, DestShard: d.DestShard, Status: d.Status,
	})
	planned, settled, expired, epoch := 0, 0, 0, 0
	if completed {
		planned = len(escrowRound.Plan)
		settled = escrowRound.Settled
		expired = escrowRound.Expired
		epoch = escrowRound.Epoch
	}
	escrowClientLock.Unlock()
	if !accepted || !completed {
		return
	}

	// 每轮只在“计划全部实例完成”时重新装载一次倒计数。
	max_commit_block_lock.Lock()
	num_of_unfinished_migration_lock.Lock()
	num_of_unfinished_migrated_TXs_lock.Lock()
	num_of_unfinished_migration = 0
	num_of_unfinished_migrated_TXs = 0
	max_commit_block = params.Config.Max_Commit_Block * params.Config.Shard_num
	next := max_commit_block
	num_of_unfinished_migrated_TXs_lock.Unlock()
	num_of_unfinished_migration_lock.Unlock()
	max_commit_block_lock.Unlock()

	fmt.Printf("[escrow][round] complete epoch=%d planned=%d settled=%d expired=%d next_interval=%d\n",
		epoch, planned, settled, expired, next)
}

// finishEscrowEmptyPlan 在 CLPA 空计划后恢复调度：清零未完成计数并重新装载倒计数。
// 空计划不扣 OnlyOnce，也不算一次实际迁移。
func finishEscrowEmptyPlan() {
	max_commit_block_lock.Lock()
	num_of_unfinished_migration_lock.Lock()
	num_of_unfinished_migrated_TXs_lock.Lock()
	num_of_unfinished_migration = 0
	num_of_unfinished_migrated_TXs = 0
	max_commit_block = params.Config.Max_Commit_Block * params.Config.Shard_num
	next := max_commit_block
	num_of_unfinished_migrated_TXs_lock.Unlock()
	num_of_unfinished_migration_lock.Unlock()
	max_commit_block_lock.Unlock()

	escrowClientLock.Lock()
	epoch := escrowClientEpoch
	escrowClientLock.Unlock()
	fmt.Printf("[escrow][round] empty plan: not counted as migration, reload interval=%d epoch=%d\n", next, epoch)
}

func consumeEscrowOnlyOnce() {
	onlyOnce_lock.Lock()
	if params.Config.OnlyOnce > 0 {
		params.Config.OnlyOnce--
	}
	onlyOnce_lock.Unlock()
}
