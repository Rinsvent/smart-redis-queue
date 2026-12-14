package redisqueue

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

// Get забирает все задачи партиции и в том же вызове заходит в неё ещё раз. Группы партиции
// при этом должны дожить до Reject: без них партиция попадает в "_default" и делит
// чужой групповой лимит.

func takeWholePartition(t *testing.T, producer *Producer, consumer *Consumer, partition, group string, ids ...string) {
	t.Helper()
	ctx := context.Background()
	consumer.SetPrefetchCount(10)
	consumer.SetSamePartitionBatch(true)
	base := time.Now().Add(-time.Second)
	for i, id := range ids {
		require.NoError(t, producer.Publish(ctx, &Task{
			ID: id, Partition: partition, Groups: []string{group},
			Payload: []byte(id), Scheduled: base.Add(time.Duration(i) * time.Millisecond),
		}))
	}
	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, ids, idsOf(got))
}

func requirePartitionInGroupOnly(t *testing.T, rdb *redis.Client, partition, group string) {
	t.Helper()
	ctx := context.Background()
	groups, err := rdb.SMembers(ctx, "queue:test-queue:partition:"+partition+":groups").Result()
	require.NoError(t, err)
	require.Equal(t, []string{group}, groups)
	_, err = rdb.ZScore(ctx, "queue:test-queue:group:"+group+":ready", partition).Result()
	require.NoError(t, err, "партиция в ready своей группы")
	_, err = rdb.ZScore(ctx, "queue:test-queue:group:"+DefaultGroup+":ready", partition).Result()
	require.ErrorIs(t, err, redis.Nil, "партиция не попала в _default")
}

func requireNoPartitionIndexes(t *testing.T, rdb *redis.Client, partition, group string) {
	t.Helper()
	ctx := context.Background()
	n, err := rdb.Exists(ctx,
		"queue:test-queue:partition:"+partition+":groups",
		"queue:test-queue:partition:"+partition+":priorities",
		"queue:test-queue:partition:"+partition+":lock",
		"queue:test-queue:group:"+group+":ready",
		"queue:test-queue:group:"+DefaultGroup+":ready",
		"queue:test-queue:groups",
	).Result()
	require.NoError(t, err)
	require.Zero(t, n, "индексы партиции очищены")
	in, err := rdb.SIsMember(ctx, "queue:test-queue:partitions", partition).Result()
	require.NoError(t, err)
	require.False(t, in)
}

func TestQueue_InFlight_RejectKeepsGroup(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	ctx := context.Background()
	takeWholePartition(t, producer, consumer, "!p", "g", "t1", "t2")
	require.NoError(t, consumer.Reject(ctx, "t1", 0.05))
	require.NoError(t, consumer.Reject(ctx, "t2", 0.05))
	requirePartitionInGroupOnly(t, rdb, "!p", "g")

	// Пауза настоящей группы действует на вернувшуюся партицию.
	require.NoError(t, consumer.BlockGroups(ctx, 30, "g"))
	time.Sleep(80 * time.Millisecond)
	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Empty(t, got)
}

func TestQueue_InFlight_AckThenGetCleansIndexes(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	ctx := context.Background()
	takeWholePartition(t, producer, consumer, "!p", "g", "t1", "t2")
	require.NoError(t, consumer.Ack(ctx, "t1", 0))
	require.NoError(t, consumer.Ack(ctx, "t2", 0))
	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Empty(t, got)
	requireNoPartitionIndexes(t, rdb, "!p", "g")
}

func TestQueue_InFlight_DeadConsumerKeepsGroup(t *testing.T) {
	producer, _, rdb := setupTestQueue(t)
	ctx := context.Background()
	dead := newConsumer(rdb, "test-queue", "dead", false)
	takeWholePartition(t, producer, dead, "!p", "g", "t1", "t2")

	require.NoError(t, rdb.Del(ctx, "queue:test-queue:consumer:dead", "queue:test-queue:unlock:lock").Err())
	alive := newConsumer(rdb, "test-queue", "alive", false)
	require.NoError(t, alive.ping(ctx))

	n, err := rdb.ZCard(ctx, "queue:test-queue:partition:!p:0").Result()
	require.NoError(t, err)
	require.Equal(t, int64(2), n, "задачи вернулись в очередь")
	requirePartitionInGroupOnly(t, rdb, "!p", "g")
}

// Переполненная группа не тратит лимит соседней: после Reject чаты остаются в своих группах.
func TestQueue_InFlight_BusyGroupDoesNotSlowOther(t *testing.T) {
	producer, consumer, _ := setupTestQueue(t)
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		a, b := fmt.Sprintf("big%d-1", i), fmt.Sprintf("big%d-2", i)
		takeWholePartition(t, producer, consumer, fmt.Sprintf("!big%d", i), "big", a, b)
		require.NoError(t, consumer.Reject(ctx, a, 0.05))
		require.NoError(t, consumer.Reject(ctx, b, 0.05))
	}
	takeWholePartition(t, producer, consumer, "!small", "small", "s1", "s2")
	require.NoError(t, consumer.Reject(ctx, "s1", 0.05))
	require.NoError(t, consumer.Reject(ctx, "s2", 0.05))
	time.Sleep(80 * time.Millisecond)

	require.NoError(t, consumer.SetRateLimit(&RateLimitConfig{
		Group: &RateLimitLayer{Rates: []Rate{{time.Hour, 3}}},
	}))
	taken := map[string]int{}
	for i := 0; i < 20; i++ {
		got, err := consumer.Get(ctx)
		require.NoError(t, err)
		for _, task := range got {
			taken[task.Partition[:4]]++
			require.NoError(t, consumer.Ack(ctx, task.ID, 0))
		}
	}
	require.Equal(t, map[string]int{"!big": 3, "!sma": 2}, taken)
}

// Снятие ожидающей задачи не трогает группы, пока другая задача партиции в работе.
func TestQueue_InFlight_RemoveKeepsGroup(t *testing.T) {
	remove := map[string]func(ctx context.Context, rdb *redis.Client) error{
		"Remove": func(ctx context.Context, rdb *redis.Client) error {
			return removeScript.Run(ctx, rdb, []string{}, "test-queue", "t2").Err()
		},
		"RemoveByTag": func(ctx context.Context, rdb *redis.Client) error {
			return removeByTagScript.Run(ctx, rdb, []string{}, "test-queue", "tag", 10, "0").Err()
		},
	}
	for name, run := range remove {
		for _, outcome := range []string{"reject", "ack"} {
			t.Run(name+"/"+outcome, func(t *testing.T) {
				producer, consumer, rdb := setupTestQueue(t)
				ctx := context.Background()
				consumer.SetPrefetchCount(1)
				base := time.Now().Add(-time.Second)
				for i, id := range []string{"t1", "t2"} {
					task := &Task{ID: id, Partition: "!p", Groups: []string{"g"}, Payload: []byte(id), Scheduled: base.Add(time.Duration(i) * time.Millisecond)}
					if id == "t2" {
						task.Tags = []string{"tag"}
					}
					require.NoError(t, producer.Publish(ctx, task))
				}
				got, err := consumer.Get(ctx)
				require.NoError(t, err)
				require.Equal(t, []string{"t1"}, idsOf(got))
				require.NoError(t, run(ctx, rdb))
				n, err := rdb.Exists(ctx, "queue:test-queue:payload:t2").Result()
				require.NoError(t, err)
				require.Zero(t, n, "задача снята")

				if outcome == "reject" {
					require.NoError(t, consumer.Reject(ctx, "t1", 0.05))
					requirePartitionInGroupOnly(t, rdb, "!p", "g")
					return
				}
				require.NoError(t, consumer.Ack(ctx, "t1", 0))
				got, err = consumer.Get(ctx)
				require.NoError(t, err)
				require.Empty(t, got)
				requireNoPartitionIndexes(t, rdb, "!p", "g")
			})
		}
	}
}
