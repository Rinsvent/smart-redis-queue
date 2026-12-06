package redisqueue

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Инварианты Lua: блоки не снимаются раньше срока score-движением;
// Get не зависает на uncollectable; idle под блоком не жжёт CPU.

func redisNowMs(t *testing.T, rdb *redis.Client) int64 {
	t.Helper()
	tm, err := rdb.Time(context.Background()).Result()
	if err != nil {
		return time.Now().UnixMilli()
	}
	return tm.UnixMilli()
}

func avgEvalUsAfterGets(t *testing.T, rdb *redis.Client, consumer *Consumer, n int) float64 {
	t.Helper()
	ctx := context.Background()
	_ = rdb.Do(ctx, "CONFIG", "RESETSTAT").Err()
	for i := 0; i < n; i++ {
		got, err := consumer.Get(ctx)
		require.NoError(t, err)
		require.Empty(t, got)
	}
	stats, err := rdb.Info(ctx, "commandstats").Result()
	require.NoError(t, err)
	calls, usec := parseEvalUsec(stats)
	require.Greater(t, calls, int64(0))
	return float64(usec) / float64(calls)
}

// TestInvariant_BlockGroups_HoldsTTL — groups:blocked score не уменьшается от Get/Publish;
// до unlockAt задачи не выдаются.
func TestInvariant_BlockGroups_HoldsTTL(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	ctx := context.Background()
	q := "test-queue"
	const group = "g"
	const waitSec = 1.5

	require.NoError(t, producer.Publish(ctx,
		&Task{ID: "a", Partition: "!a", Groups: []string{group}, Payload: []byte("1"), Scheduled: time.Now().Add(-time.Second)},
		&Task{ID: "b", Partition: "!b", Groups: []string{group}, Payload: []byte("2"), Scheduled: time.Now().Add(-time.Second)},
	))
	before := redisNowMs(t, rdb)
	require.NoError(t, consumer.BlockGroups(ctx, waitSec, group))

	blockScore, err := rdb.ZScore(ctx, "queue:"+q+":groups:blocked", group).Result()
	require.NoError(t, err)
	assert.GreaterOrEqual(t, blockScore, float64(before)+waitSec*1000-50)

	for i := 0; i < 30; i++ {
		got, gerr := consumer.Get(ctx)
		require.NoError(t, gerr)
		assert.Empty(t, got, "deliver before unlockAt")
		score, serr := rdb.ZScore(ctx, "queue:"+q+":groups:blocked", group).Result()
		require.NoError(t, serr)
		assert.InDelta(t, blockScore, score, 1, "Get must not move groups:blocked score")
	}

	// Publish due во время блока не должен снять block / выдать задачу раньше срока.
	require.NoError(t, producer.Publish(ctx, &Task{
		ID: "c", Partition: "!c", Groups: []string{group}, Payload: []byte("3"), Scheduled: time.Now().Add(-time.Second),
	}))
	scoreAfterPub, err := rdb.ZScore(ctx, "queue:"+q+":groups:blocked", group).Result()
	require.NoError(t, err)
	assert.InDelta(t, blockScore, scoreAfterPub, 1, "Publish must not touch groups:blocked")

	readyC, err := rdb.ZScore(ctx, "queue:"+q+":group:"+group+":ready", "!c").Result()
	require.NoError(t, err)
	assert.GreaterOrEqual(t, readyC, blockScore-1, "publish during block must not put ready below unlockAt")

	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	assert.Empty(t, got)

	require.Eventually(t, func() bool {
		got, err := consumer.Get(ctx)
		if err != nil || len(got) == 0 {
			return false
		}
		_ = consumer.Ack(ctx, got[0].ID)
		return true
	}, 3*time.Second, 30*time.Millisecond, "after TTL must deliver")
}

// TestInvariant_BlockGroups_PublishStorm_NoIdleCPU — due-publish в заблокированную группу
// не возвращает каталог в due-обход (ready остаётся ≥ unlockAt).
func TestInvariant_BlockGroups_PublishStorm_NoIdleCPU(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	ctx := context.Background()
	const group = "storm"
	const parts = 200

	tasks := make([]*Task, parts)
	for i := 0; i < parts; i++ {
		tasks[i] = &Task{
			ID: fmt.Sprintf("s%d", i), Partition: fmt.Sprintf("!s%d", i),
			Groups: []string{group}, Payload: []byte("x"), Scheduled: time.Now().Add(-time.Second),
		}
	}
	require.NoError(t, producer.Publish(ctx, tasks...))
	require.NoError(t, consumer.BlockGroups(ctx, 60, group))

	// Шторм publish due в ту же группу.
	for i := 0; i < 50; i++ {
		require.NoError(t, producer.Publish(ctx, &Task{
			ID: fmt.Sprintf("n%d", i), Partition: fmt.Sprintf("!n%d", i),
			Groups: []string{group}, Payload: []byte("y"), Scheduled: time.Now().Add(-time.Second),
		}))
	}

	nowMs := redisNowMs(t, rdb)
	dueReady, err := rdb.ZCount(ctx, "queue:test-queue:group:"+group+":ready", "-inf", fmt.Sprintf("%d", nowMs)).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), dueReady, "ready must stay parked under active BlockGroups")

	dueCat, err := rdb.ZCount(ctx, "queue:test-queue:groups", "-inf", fmt.Sprintf("%d", nowMs)).Result()
	require.NoError(t, err)
	assert.Equal(t, int64(0), dueCat, "catalog nextDue must stay future under block")

	avg := avgEvalUsAfterGets(t, rdb, consumer, 80)
	t.Logf("idle Get avg_EVAL_us=%.0f after publish storm under BlockGroups", avg)
	assert.Less(t, avg, 250.0, "idle EVAL under group block after publish storm")
}

// TestInvariant_RejectBlockGroups_HoldsAndIdleCheap — Reject+BlockGroups держит паузу; idle дешёвый.
func TestInvariant_RejectBlockGroups_HoldsAndIdleCheap(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	ctx := context.Background()
	q := "test-queue"
	const group = "conn"

	require.NoError(t, producer.Publish(ctx, &Task{
		ID: "t1", Partition: "!p1", Groups: []string{group},
		Payload: []byte("x"), Scheduled: time.Now().Add(-time.Second),
	}))
	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Len(t, got, 1)
	before := redisNowMs(t, rdb)
	require.NoError(t, consumer.Reject(ctx, got[0].ID, WithDelay(2), WithBlockGroups(group)))

	blockScore, err := rdb.ZScore(ctx, "queue:"+q+":groups:blocked", group).Result()
	require.NoError(t, err)
	assert.GreaterOrEqual(t, blockScore, float64(before)+2000-50)

	for i := 0; i < 20; i++ {
		empty, err := consumer.Get(ctx)
		require.NoError(t, err)
		assert.Empty(t, empty)
		sc, err := rdb.ZScore(ctx, "queue:"+q+":groups:blocked", group).Result()
		require.NoError(t, err)
		assert.InDelta(t, blockScore, sc, 1)
	}

	avg := avgEvalUsAfterGets(t, rdb, consumer, 40)
	assert.Less(t, avg, 250.0, "idle under Reject+BlockGroups")
}

// TestInvariant_ExtendOnly_DoesNotShortenBlock — короткий BlockGroups не срезает длинную паузу.
func TestInvariant_ExtendOnly_DoesNotShortenBlock(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetExtendGroupBlocksOnly(true)
	ctx := context.Background()
	q := "test-queue"
	const group = "tok"

	require.NoError(t, producer.Publish(ctx, &Task{
		ID: "x", Partition: "!x", Groups: []string{group},
		Payload: []byte("1"), Scheduled: time.Now().Add(-time.Second),
	}))
	require.NoError(t, consumer.BlockGroups(ctx, 30, group))
	longScore, err := rdb.ZScore(ctx, "queue:"+q+":groups:blocked", group).Result()
	require.NoError(t, err)

	require.NoError(t, consumer.BlockGroups(ctx, 1, group))
	after, err := rdb.ZScore(ctx, "queue:"+q+":groups:blocked", group).Result()
	require.NoError(t, err)
	assert.InDelta(t, longScore, after, 1, "extendOnly must keep longer unlockAt")
}

// TestInvariant_PartitionBlock_HoldsUnderIdleGets — blocked partition score стабилен; Get пустой.
func TestInvariant_PartitionBlock_HoldsUnderIdleGets(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	admin := NewAdmin(rdb)
	consumer.SetPrefetchCount(1)
	ctx := context.Background()
	q := "test-queue"
	part := "!p"

	require.NoError(t, producer.Publish(ctx, &Task{
		ID: "k", Partition: part, Groups: []string{"g"},
		Payload: []byte("x"), Scheduled: time.Now().Add(-time.Second),
	}))
	require.NoError(t, admin.BlockPartition(ctx, q, part, 45))
	sc0, err := rdb.ZScore(ctx, "queue:"+q+":blocked", part).Result()
	require.NoError(t, err)

	for i := 0; i < 25; i++ {
		got, err := consumer.Get(ctx)
		require.NoError(t, err)
		assert.Empty(t, got)
		sc, err := rdb.ZScore(ctx, "queue:"+q+":blocked", part).Result()
		require.NoError(t, err)
		assert.InDelta(t, sc0, sc, 1)
	}
}

// TestInvariant_LockedPartitions_GetTerminates — чужие локи + budget: Get не крутится вечно.
func TestInvariant_LockedPartitions_GetTerminates(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	consumer.SetPartitionScanBudget(32)
	ctx := context.Background()
	q := "test-queue"
	const n = 80

	for i := 0; i < n; i++ {
		part := fmt.Sprintf("!L%d", i)
		require.NoError(t, producer.Publish(ctx, &Task{
			ID: fmt.Sprintf("l%d", i), Partition: part, Groups: []string{"g"},
			Payload: []byte("x"), Scheduled: time.Now().Add(-time.Second),
		}))
		require.NoError(t, rdb.Set(ctx, "queue:"+q+":partition:"+part+":lock", "other-worker", 0).Err())
	}

	start := time.Now()
	got, err := consumer.Get(ctx)
	elapsed := time.Since(start)
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.Less(t, elapsed, 500*time.Millisecond, "Get must finish under foreign locks (budget)")
	t.Logf("locked-partitions Get wall=%v", elapsed)
}

// TestInvariant_TryReadyGroup_VisitedPreventsSpin — uncollectable due не крутит while true без прогресса.
func TestInvariant_TryReadyGroup_VisitedPreventsSpin(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	consumer.SetPartitionScanBudget(-1) // без лимита — проверяем visited/offset
	ctx := context.Background()
	q := "test-queue"
	const n = 60

	for i := 0; i < n; i++ {
		part := fmt.Sprintf("!V%d", i)
		require.NoError(t, producer.Publish(ctx, &Task{
			ID: fmt.Sprintf("v%d", i), Partition: part, Groups: []string{"g"},
			Payload: []byte("x"), Scheduled: time.Now().Add(-time.Second),
		}))
		require.NoError(t, rdb.Set(ctx, "queue:"+q+":partition:"+part+":lock", "holder", 0).Err())
	}

	var maxWall time.Duration
	for i := 0; i < 10; i++ {
		start := time.Now()
		got, err := consumer.Get(ctx)
		d := time.Since(start)
		if d > maxWall {
			maxWall = d
		}
		require.NoError(t, err)
		assert.Empty(t, got)
	}
	assert.Less(t, maxWall, time.Second, "repeated Gets under locks must stay bounded")
	t.Logf("max Get wall under locks (budget=-1)=%v", maxWall)
}

// TestInvariant_SharedUniq_BlockShared_IdleCheap — shared+uniq, Block(shared): idle cheap + block score stable.
func TestInvariant_SharedUniq_BlockShared_IdleCheap(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	ctx := context.Background()
	q := "test-queue"
	const shared = "shared"
	const parts = 300

	tasks := make([]*Task, parts)
	for i := 0; i < parts; i++ {
		tasks[i] = &Task{
			ID: fmt.Sprintf("m%d", i), Partition: fmt.Sprintf("!p%d", i),
			Groups:  []string{shared, fmt.Sprintf("u%d", i)},
			Payload: []byte("x"), Scheduled: time.Now().Add(-time.Second),
		}
	}
	for i := 0; i < len(tasks); i += 100 {
		j := i + 100
		if j > len(tasks) {
			j = len(tasks)
		}
		require.NoError(t, producer.Publish(ctx, tasks[i:j]...))
	}
	require.NoError(t, consumer.BlockGroups(ctx, 120, shared))
	block0, err := rdb.ZScore(ctx, "queue:"+q+":groups:blocked", shared).Result()
	require.NoError(t, err)

	avg := avgEvalUsAfterGets(t, rdb, consumer, 60)
	t.Logf("shared+uniq idle avg_EVAL_us=%.0f", avg)
	assert.Less(t, avg, 300.0)

	block1, err := rdb.ZScore(ctx, "queue:"+q+":groups:blocked", shared).Result()
	require.NoError(t, err)
	assert.InDelta(t, block0, block1, 1)

	// publish в uniq+shared во время блока
	require.NoError(t, producer.Publish(ctx, &Task{
		ID: "extra", Partition: "!pextra", Groups: []string{shared, "uExtra"},
		Payload: []byte("z"), Scheduled: time.Now().Add(-time.Second),
	}))
	block2, err := rdb.ZScore(ctx, "queue:"+q+":groups:blocked", shared).Result()
	require.NoError(t, err)
	assert.InDelta(t, block0, block2, 1)
	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	assert.Empty(t, got)
}

// TestInvariant_MultiWorker_IdleUnderBlock_NoSpin — несколько воркеров под BlockGroups не busy-spin Redis.
func TestInvariant_MultiWorker_IdleUnderBlock_NoSpin(t *testing.T) {
	if testing.Short() {
		t.Skip("load")
	}
	cfg := RedisConfig{Addr: "localhost:6379", DB: 5}
	rdb, err := newClient(cfg)
	if err != nil {
		t.Skipf("Redis: %v", err)
	}
	ctx := context.Background()
	rdb.FlushDB(ctx)
	q := "inv-idle-block"
	producer := NewProducer(rdb, q)
	const parts = 400
	const group = "g"
	tasks := make([]*Task, parts)
	for i := 0; i < parts; i++ {
		tasks[i] = &Task{
			ID: fmt.Sprintf("i%d", i), Partition: fmt.Sprintf("!i%d", i),
			Groups: []string{group}, Payload: []byte("x"), Scheduled: time.Now().Add(-time.Second),
		}
	}
	require.NoError(t, producer.Publish(ctx, tasks...))
	c0 := NewConsumer(rdb, q, "seed")
	require.NoError(t, c0.BlockGroups(ctx, 30, group))
	c0.Close()

	_ = rdb.Do(ctx, "CONFIG", "RESETSTAT").Err()
	cpu0 := readRedisCPU(ctx, rdb)
	runCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	var gets atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c := NewConsumer(rdb, q, fmt.Sprintf("w%d", id))
			defer c.Close()
			for runCtx.Err() == nil {
				batch, gerr := c.Get(runCtx)
				if gerr != nil {
					continue
				}
				gets.Add(1)
				if len(batch) != 0 {
					t.Errorf("unexpected delivery under block")
					return
				}
				select {
				case <-runCtx.Done():
					return
				case <-time.After(2 * time.Millisecond):
				}
			}
		}(w)
	}
	wg.Wait()
	sec := 3.0
	cpu1 := readRedisCPU(ctx, rdb)
	cpuMilli := ((cpu1.sys + cpu1.user) - (cpu0.sys + cpu0.user)) / sec * 1000
	stats, _ := rdb.Info(ctx, "commandstats").Result()
	calls, usec := parseEvalUsec(stats)
	avg := 0.0
	if calls > 0 {
		avg = float64(usec) / float64(calls)
	}
	t.Logf("workers idle under block: redis_cpu=%.0fm avg_EVAL_us=%.0f gets=%d", cpuMilli, avg, gets.Load())
	assert.Less(t, avg, 250.0)
	assert.Less(t, cpuMilli, 400.0)
}
