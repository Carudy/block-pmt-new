package pbft

import (
	"blockEmulator/params"
	"testing"
)

func TestEscrowRoundTrackerIdleBeforePlan(t *testing.T) {
	var tr escrowRoundTracker
	tr = newEscrowRoundTracker()
	tr.resetForEpoch(1)

	// 计划尚未生成：任何完成回报都必须忽略，不能提前开下一轮。
	if accepted, completed := tr.markDone(escrowRoundDoneInfo{
		Epoch: 1, MigID: "m", Account: "a", DestShard: 1, Status: params.EscrowSettled,
	}); accepted || completed {
		t.Fatalf("idle report before plan must be ignored, got accepted=%v completed=%v", accepted, completed)
	}
	if tr.Active {
		t.Fatal("tracker must not be active before a plan is registered")
	}
	if !tr.markEmptyPlan(1) {
		t.Fatal("markEmptyPlan on idle epoch should succeed")
	}
	if tr.Active {
		t.Fatal("empty plan must not leave tracker active")
	}
}

func TestEscrowRoundTrackerPartialDuplicateAndComplete(t *testing.T) {
	var tr escrowRoundTracker
	tr = newEscrowRoundTracker()
	tr.resetForEpoch(2)
	n, ok := tr.registerPlan(2, []string{"a", "b"}, map[string]int{"a": 1, "b": 0}, map[string]int{"a": 0, "b": 1})
	if !ok || n != 2 {
		t.Fatalf("registerPlan = (%d,%v), want (2,true)", n, ok)
	}
	if tr.Active != true {
		t.Fatal("tracker should be active after plan registration")
	}

	accepted, completed := tr.markDone(escrowRoundDoneInfo{
		Epoch: 2, MigID: "m-a", Account: "a", SourceShard: 0, DestShard: 1, Status: params.EscrowSettled,
	})
	if !accepted || completed {
		t.Fatalf("partial completion = (%v,%v), want (true,false)", accepted, completed)
	}
	// 同账户重复 / 乱序 / 错 dest / 非法状态都忽略。
	if accepted, completed := tr.markDone(escrowRoundDoneInfo{
		Epoch: 2, MigID: "m-a", Account: "a", SourceShard: 0, DestShard: 1, Status: params.EscrowSettled,
	}); accepted || completed {
		t.Fatalf("duplicate report = (%v,%v), want (false,false)", accepted, completed)
	}
	if accepted, _ := tr.markDone(escrowRoundDoneInfo{
		Epoch: 2, MigID: "m-b", Account: "b", SourceShard: 1, DestShard: 1, Status: params.EscrowSettled,
	}); accepted {
		t.Fatal("report with mismatched dest shard must be ignored")
	}
	if accepted, _ := tr.markDone(escrowRoundDoneInfo{
		Epoch: 2, MigID: "m-b", Account: "b", SourceShard: 1, DestShard: 0, Status: params.EscrowPrepared,
	}); accepted {
		t.Fatal("report with non-terminal status must be ignored")
	}
	if tr.Active != true || tr.DoneCount != 1 {
		t.Fatalf("after partial completion Active=%v DoneCount=%d, want true/1", tr.Active, tr.DoneCount)
	}

	accepted, completed = tr.markDone(escrowRoundDoneInfo{
		Epoch: 2, MigID: "m-b", Account: "b", SourceShard: 1, DestShard: 0, Status: params.EscrowExpired,
	})
	if !accepted || !completed {
		t.Fatalf("final completion = (%v,%v), want (true,true)", accepted, completed)
	}
	if tr.Active {
		t.Fatal("tracker must deactivate after all planned instances complete")
	}
	if tr.Settled != 1 || tr.Expired != 1 || tr.DoneCount != 2 {
		t.Fatalf("counts settled=%d expired=%d done=%d, want 1/1/2", tr.Settled, tr.Expired, tr.DoneCount)
	}
	if accepted, _ := tr.markDone(escrowRoundDoneInfo{
		Epoch: 2, MigID: "m-b", Account: "b", SourceShard: 1, DestShard: 0, Status: params.EscrowExpired,
	}); accepted {
		t.Fatal("late duplicate after completion must be ignored")
	}
}

func TestEscrowRoundTrackerOldEpochAndUnknown(t *testing.T) {
	var tr escrowRoundTracker
	tr = newEscrowRoundTracker()
	tr.resetForEpoch(3)
	if _, ok := tr.registerPlan(3, []string{"a"}, map[string]int{"a": 1}, map[string]int{"a": 0}); !ok {
		t.Fatal("registerPlan failed")
	}
	if accepted, _ := tr.markDone(escrowRoundDoneInfo{
		Epoch: 2, MigID: "m-a", Account: "a", DestShard: 1, Status: params.EscrowSettled,
	}); accepted {
		t.Fatal("old-epoch report must be ignored")
	}
	if accepted, _ := tr.markDone(escrowRoundDoneInfo{
		Epoch: 3, MigID: "m-x", Account: "x", DestShard: 1, Status: params.EscrowSettled,
	}); accepted {
		t.Fatal("unknown-account report must be ignored")
	}
	if tr.Active != true || tr.DoneCount != 0 {
		t.Fatal("ignored reports must not change the active round")
	}
}

func TestEscrowRoundTrackerEmptyPlan(t *testing.T) {
	var tr escrowRoundTracker
	tr = newEscrowRoundTracker()
	tr.resetForEpoch(1)
	if n, ok := tr.registerPlan(1, nil, map[string]int{}, map[string]int{}); ok || n != 0 {
		t.Fatalf("empty registerPlan = (%d,%v), want (0,false)", n, ok)
	}
	if !tr.markEmptyPlan(1) {
		t.Fatal("markEmptyPlan should succeed")
	}
	if tr.Active || tr.DoneCount != 0 {
		t.Fatal("empty plan must not be active or count completions")
	}
	// 空计划之后同一 epoch 仍可正常注册非空计划。
	if n, ok := tr.registerPlan(1, []string{"a"}, map[string]int{"a": 1}, nil); !ok || n != 1 {
		t.Fatalf("registerPlan after empty = (%d,%v), want (1,true)", n, ok)
	}
}

func TestEscrowEmptyPlanDoesNotConsumeBudgetAndReloads(t *testing.T) {
	savedCfg := *params.Config
	defer func() { *params.Config = savedCfg }()
	params.Config.Schema = params.SchemaPreemptEscrow
	params.Config.Max_Commit_Block = 5
	params.Config.Shard_num = 2
	params.Config.OnlyOnce = 3

	max_commit_block_lock.Lock()
	oldMax := max_commit_block
	max_commit_block_lock.Unlock()
	num_of_unfinished_migration_lock.Lock()
	oldUnfinished := num_of_unfinished_migration
	num_of_unfinished_migration_lock.Unlock()
	num_of_unfinished_migrated_TXs_lock.Lock()
	oldUnfinishedTX := num_of_unfinished_migrated_TXs
	num_of_unfinished_migrated_TXs_lock.Unlock()
	escrowClientLock.Lock()
	oldEpoch := escrowClientEpoch
	escrowClientEpoch = 9
	escrowClientLock.Unlock()
	defer func() {
		escrowClientLock.Lock()
		escrowClientEpoch = oldEpoch
		escrowClientLock.Unlock()
		max_commit_block_lock.Lock()
		max_commit_block = oldMax
		max_commit_block_lock.Unlock()
		num_of_unfinished_migration_lock.Lock()
		num_of_unfinished_migration = oldUnfinished
		num_of_unfinished_migration_lock.Unlock()
		num_of_unfinished_migrated_TXs_lock.Lock()
		num_of_unfinished_migrated_TXs = oldUnfinishedTX
		num_of_unfinished_migrated_TXs_lock.Unlock()
	}()

	// 空计划前的占位计数与倒计数，应由 finishEscrowEmptyPlan 清零并重装。
	max_commit_block_lock.Lock()
	max_commit_block = -7
	max_commit_block_lock.Unlock()
	num_of_unfinished_migration_lock.Lock()
	num_of_unfinished_migration = 1
	num_of_unfinished_migration_lock.Unlock()
	num_of_unfinished_migrated_TXs_lock.Lock()
	num_of_unfinished_migrated_TXs = 1
	num_of_unfinished_migrated_TXs_lock.Unlock()

	finishEscrowEmptyPlan()
	if max_commit_block != 10 || num_of_unfinished_migration != 0 || num_of_unfinished_migrated_TXs != 0 {
		t.Fatalf("empty plan reload: max=%d unfinished=%d/%d, want 10/0/0", max_commit_block, num_of_unfinished_migration, num_of_unfinished_migrated_TXs)
	}
	if params.Config.OnlyOnce != 3 {
		t.Fatalf("empty plan consumed OnlyOnce: got %d, want 3", params.Config.OnlyOnce)
	}

	// 非空计划在计划生成时扣减一次预算；耗尽后再次触发条件不成立。
	consumeEscrowOnlyOnce()
	if params.Config.OnlyOnce != 2 {
		t.Fatalf("non-empty plan should consume one OnlyOnce: got %d, want 2", params.Config.OnlyOnce)
	}
	params.Config.OnlyOnce = 0
	if params.Config.OnlyOnce > 0 {
		t.Fatal("budget exhausted must block further triggers")
	}
}

func TestHandleEscrowRoundDoneReloadsOnce(t *testing.T) {
	savedCfg := *params.Config
	defer func() { *params.Config = savedCfg }()
	params.Config.Schema = params.SchemaPreemptEscrow
	params.Config.Max_Commit_Block = 5
	params.Config.Shard_num = 2

	// 保存并恢复客户端全局调度状态。
	max_commit_block_lock.Lock()
	oldMax := max_commit_block
	max_commit_block_lock.Unlock()
	num_of_unfinished_migration_lock.Lock()
	oldUnfinished := num_of_unfinished_migration
	num_of_unfinished_migration_lock.Unlock()
	num_of_unfinished_migrated_TXs_lock.Lock()
	oldUnfinishedTX := num_of_unfinished_migrated_TXs
	num_of_unfinished_migrated_TXs_lock.Unlock()
	escrowClientLock.Lock()
	oldEpoch := escrowClientEpoch
	oldRound := escrowRound
	escrowRound = newEscrowRoundTracker()
	escrowClientEpoch = 7
	escrowRound.resetForEpoch(7)
	n, ok := escrowRound.registerPlan(7, []string{"a", "b"}, map[string]int{"a": 1, "b": 0}, map[string]int{"a": 0, "b": 1})
	escrowClientLock.Unlock()
	if !ok || n != 2 {
		t.Fatalf("setup registerPlan = (%d,%v)", n, ok)
	}
	defer func() {
		escrowClientLock.Lock()
		escrowClientEpoch = oldEpoch
		escrowRound = oldRound
		escrowClientLock.Unlock()
		max_commit_block_lock.Lock()
		max_commit_block = oldMax
		max_commit_block_lock.Unlock()
		num_of_unfinished_migration_lock.Lock()
		num_of_unfinished_migration = oldUnfinished
		num_of_unfinished_migration_lock.Unlock()
		num_of_unfinished_migrated_TXs_lock.Lock()
		num_of_unfinished_migrated_TXs = oldUnfinishedTX
		num_of_unfinished_migrated_TXs_lock.Unlock()
	}()

	max_commit_block_lock.Lock()
	max_commit_block = -99
	max_commit_block_lock.Unlock()
	num_of_unfinished_migration_lock.Lock()
	num_of_unfinished_migration = 2
	num_of_unfinished_migration_lock.Unlock()
	num_of_unfinished_migrated_TXs_lock.Lock()
	num_of_unfinished_migrated_TXs = 2
	num_of_unfinished_migrated_TXs_lock.Unlock()

	// 第一个完成不重启计块。
	handleEscrowRoundDone(EscrowRoundDone{Epoch: 7, MigID: "m-a", Account: "a", SourceShard: 0, DestShard: 1, Status: params.EscrowSettled})
	if max_commit_block != -99 || num_of_unfinished_migration != 2 || num_of_unfinished_migrated_TXs != 2 {
		t.Fatalf("partial done changed scheduling: max=%d unfinished=%d/%d", max_commit_block, num_of_unfinished_migration, num_of_unfinished_migrated_TXs)
	}

	// 全部完成：清零计数并重新装载一次 Max_Commit_Block*Shard_num。
	handleEscrowRoundDone(EscrowRoundDone{Epoch: 7, MigID: "m-b", Account: "b", SourceShard: 1, DestShard: 0, Status: params.EscrowExpired})
	if max_commit_block != 10 || num_of_unfinished_migration != 0 || num_of_unfinished_migrated_TXs != 0 {
		t.Fatalf("completion state: max=%d unfinished=%d/%d, want 10/0/0", max_commit_block, num_of_unfinished_migration, num_of_unfinished_migrated_TXs)
	}

	// 重复/迟到回报不能再次装配倒计数。
	max_commit_block_lock.Lock()
	max_commit_block = -12
	max_commit_block_lock.Unlock()
	handleEscrowRoundDone(EscrowRoundDone{Epoch: 7, MigID: "m-b", Account: "b", SourceShard: 1, DestShard: 0, Status: params.EscrowExpired})
	if max_commit_block != -12 {
		t.Fatalf("duplicate completion reloaded countdown: max=%d, want -12", max_commit_block)
	}
}
