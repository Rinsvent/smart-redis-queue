package redisqueue

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func publishContinuation(t *testing.T, producer *Producer, id, partition, group string, at time.Time) {
	t.Helper()
	require.NoError(t, producer.Publish(context.Background(), &Task{
		ID:        id,
		Partition: partition,
		Groups:    []string{group},
		Payload:   []byte(id),
		Scheduled: at,
	}))
}

func TestContinuation_OffDoesNotPin(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	consumer.SetSamePartitionBatch(true)
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	publishContinuation(t, producer, "a1", "!p:a", "g", base)
	publishContinuation(t, producer, "a2", "!p:a", "g", base.Add(time.Millisecond))

	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, "a1", got[0].ID)
	n, err := rdb.Exists(ctx, "queue:test-queue:continue").Result()
	require.NoError(t, err)
	require.Equal(t, int64(0), n)
	require.NoError(t, consumer.Ack(ctx, got[0].ID, 0))
}

func TestContinuation_PrefersRemainderOverOtherChats(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	publishContinuation(t, producer, "a1", "!p:a", "g", base)
	publishContinuation(t, producer, "a2", "!p:a", "g", base.Add(time.Millisecond))

	first, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Len(t, first, 1)
	require.Equal(t, "a1", first[0].ID)
	require.NoError(t, consumer.Ack(ctx, first[0].ID, 0))
	for i := 0; i < 30; i++ {
		publishContinuation(t, producer, fmt.Sprintf("b%d", i), fmt.Sprintf("!p:b%d", i), "g", base)
	}

	second, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Len(t, second, 1)
	require.Equal(t, "a2", second[0].ID, "хвост чата берётся до остальных чатов страницы")
	require.NoError(t, consumer.Ack(ctx, second[0].ID, 0))

	_, err = rdb.ZScore(ctx, "queue:test-queue:continue", "!p:a").Result()
	require.ErrorIs(t, err, redis.Nil, "пустая партиция снимает слот")
}

func TestContinuation_CapReleasesWithoutChainFlag(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(10)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	consumer.SetContinuationCap(2)
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	for i := 1; i <= 4; i++ {
		publishContinuation(t, producer, fmt.Sprintf("a%d", i), "!p:a", "g", base.Add(time.Duration(i)*time.Millisecond))
	}

	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a1", "a2"}, idsOf(got))
	for _, task := range got {
		require.NoError(t, consumer.Ack(ctx, task.ID, 0))
	}
	_, err = rdb.ZScore(ctx, "queue:test-queue:continue", "!p:a").Result()
	require.ErrorIs(t, err, redis.Nil, "потолок снимает слот, хотя в чате ещё есть части")
	_, err = rdb.HGet(ctx, "queue:test-queue:continue:n", "!p:a").Result()
	require.ErrorIs(t, err, redis.Nil)
}

func TestContinuation_ChainFlagHoldsPastCapAndStopsAtEnd(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(10)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	consumer.SetContinuationCap(2)
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	for i, id := range []string{"a1", "a2", "a3"} {
		publishContinuation(t, producer, id, "!p:a", "g", base.Add(time.Duration(i)*time.Millisecond))
		require.NoError(t, rdb.HSet(ctx, "queue:test-queue:headers:"+id, HeaderChain, "1").Err())
	}
	publishContinuation(t, producer, "a4", "!p:a", "g", base.Add(4*time.Millisecond))
	require.NoError(t, rdb.HSet(ctx, "queue:test-queue:headers:a4", HeaderChain, "0").Err())
	publishContinuation(t, producer, "a5", "!p:a", "g", base.Add(5*time.Millisecond))

	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a1", "a2", "a3", "a4"}, idsOf(got), "chain=1 проходит потолок 2, chain=0 заканчивает пачку")
	_, err = rdb.ZScore(ctx, "queue:test-queue:continue", "!p:a").Result()
	require.ErrorIs(t, err, redis.Nil)
	left, err := rdb.ZScore(ctx, "queue:test-queue:partition:!p:a:0", "a5").Result()
	require.NoError(t, err)
	require.Greater(t, left, float64(0), "следующий шаг остаётся в партиции")
}

func TestContinuation_RejectDelayPinsUntilUnlock(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	publishContinuation(t, producer, "a1", "!p:a", "g", base)
	publishContinuation(t, producer, "a2", "!p:a", "g", base.Add(time.Millisecond))

	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, "a1", got[0].ID)
	require.NoError(t, consumer.Ack(ctx, "a1", 0))
	got, err = consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, "a2", got[0].ID)
	require.NoError(t, consumer.Reject(ctx, "a2", 30))
	publishContinuation(t, producer, "b1", "!p:b", "g", base)

	score, err := rdb.ZScore(ctx, "queue:test-queue:continue", "!p:a").Result()
	require.NoError(t, err)
	require.Greater(t, score, float64(time.Now().Add(20*time.Second).UnixMilli()))

	next, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Len(t, next, 1)
	require.Equal(t, "b1", next[0].ID, "пока чат заблокирован, допуск получает другой чат")
	require.NoError(t, consumer.Ack(ctx, next[0].ID, 0))
}

func TestContinuation_GroupLimitPinsRemainder(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(10)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	require.NoError(t, consumer.SetRateLimit(&RateLimitConfig{
		Group: &RateLimitLayer{Rates: []Rate{{time.Hour, 1}}},
	}))
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	publishContinuation(t, producer, "a1", "!p:a", "page", base)
	publishContinuation(t, producer, "a2", "!p:a", "page", base.Add(time.Millisecond))

	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a1"}, idsOf(got), "лимит группы обрывает пачку на первой части")
	score, err := rdb.ZScore(ctx, "queue:test-queue:continue", "!p:a").Result()
	require.NoError(t, err)
	require.Greater(t, score, float64(time.Now().UnixMilli()))
	require.NoError(t, consumer.Ack(ctx, got[0].ID, 0))
	publishContinuation(t, producer, "c1", "!p:c", "other", base)

	next, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"c1"}, idsOf(next), "другая группа идёт, пока страница на лимите")
	kept, err := rdb.ZScore(ctx, "queue:test-queue:continue", "!p:a").Result()
	require.NoError(t, err)
	require.Equal(t, score, kept, "отказ лимита не снимает слот")
}

func TestContinuation_BotLaneBeforePinnedBroadcast(t *testing.T) {
	producer, consumer, _ := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	publishContinuation(t, producer, "a1", "!p:a", "g", base)
	publishContinuation(t, producer, "a2", "!p:a", "g", base.Add(time.Millisecond))

	first, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, "a1", first[0].ID)
	require.NoError(t, consumer.Ack(ctx, first[0].ID, 0))

	require.NoError(t, producer.Publish(ctx, &Task{
		ID:            "bot",
		Partition:     "!p:bot",
		QueuePriority: 10_000,
		Groups:        []string{"g"},
		Payload:       []byte("bot"),
		Scheduled:     base,
	}))

	next, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Len(t, next, 1)
	require.Equal(t, "bot", next[0].ID, "lane бота разбирается раньше слота рассылки")
	require.NoError(t, consumer.Ack(ctx, next[0].ID, 0))

	rest, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, "a2", rest[0].ID)
}

func idsOf(tasks []*Task) []string {
	out := make([]string, len(tasks))
	for i, task := range tasks {
		out[i] = task.ID
	}
	return out
}

// Часть чата ещё в отправке у другого консьюмера: запись continue уже due, но lock занят.
// Такие записи не должны занимать попытки Get, иначе свободный хвост уходит в розыгрыш.
func TestContinuation_LockedChatsDoNotHideFreeRemainder(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	ctx := context.Background()
	base := time.Now().Add(-10 * time.Second)
	const key = "queue:test-queue:continue"

	// Свободный чат последний и в continue, и в ready: розыгрыш почти никогда его не даст.
	for i := 0; i < 20; i++ {
		p := fmt.Sprintf("!p:L%02d", i)
		publishContinuation(t, producer, fmt.Sprintf("L%d", i), p, "g", base)
		require.NoError(t, rdb.Set(ctx, "queue:test-queue:partition:"+p+":lock", "other-consumer", 0).Err())
		require.NoError(t, rdb.ZAdd(ctx, key, redis.Z{Score: float64(base.UnixMilli() + int64(i)), Member: p}).Err())
	}
	for i := 0; i < 100; i++ {
		publishContinuation(t, producer, fmt.Sprintf("b%d", i), fmt.Sprintf("!p:b%03d", i), "g", base)
	}
	publishContinuation(t, producer, "z2", "!p:z", "g", base)
	require.NoError(t, rdb.ZAdd(ctx, key, redis.Z{Score: float64(base.UnixMilli() + 100), Member: "!p:z"}).Err())

	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, "z2", got[0].ID)

	score, err := rdb.ZScore(ctx, key, "!p:L00").Result()
	require.NoError(t, err, "залоченный чат остаётся в слоте")
	require.Greater(t, score, float64(base.UnixMilli()+100), "score сдвинут вперёд")

	// Lock снят — чат снова берётся через слот.
	require.NoError(t, rdb.Del(ctx, "queue:test-queue:partition:!p:L00:lock").Err())
	require.NoError(t, rdb.ZAdd(ctx, key, redis.Z{Score: float64(base.UnixMilli()), Member: "!p:L00"}).Err())
	got, err = consumer.Get(ctx)
	require.NoError(t, err)
	require.Len(t, got, 1)
	require.Equal(t, "L0", got[0].ID)
}

func setChain(t *testing.T, rdb *redis.Client, values ...string) {
	t.Helper()
	for i := 0; i < len(values); i += 2 {
		require.NoError(t, rdb.HSet(context.Background(), "queue:test-queue:headers:"+values[i], HeaderChain, values[i+1]).Err())
	}
}

func requireSlot(t *testing.T, rdb *redis.Client, pref, partition string, held bool) {
	t.Helper()
	_, err := rdb.ZScore(context.Background(), "queue:test-queue:"+pref+"continue", partition).Result()
	if held {
		require.NoError(t, err, "начатый чат держит слот")
		return
	}
	require.ErrorIs(t, err, redis.Nil, "чат без ушедшей части слот не занимает")
}

// Отложили первую часть: досылать нечего, слот не нужен — ни одиночному сообщению, ни шагу
// из нескольких частей, взятому одной пачкой или по одной.
func TestContinuation_RejectOfUnstartedDoesNotPin(t *testing.T) {
	for _, tc := range []struct {
		name     string
		prefetch int
		ids      []string
		chain    []string
		reject   []string
	}{
		{"single", 10, []string{"a1"}, nil, []string{"a1"}},
		{"unlabeled tail in queue", 1, []string{"a1", "a2"}, nil, []string{"a1"}},
		{"first part, tail in queue", 1, []string{"a1", "a2"}, []string{"a1", "1", "a2", "0"}, []string{"a1"}},
		{"whole step in one batch", 10, []string{"a1", "a2"}, []string{"a1", "1", "a2", "0"}, []string{"a1", "a2"}},
		{"whole step, reverse order", 10, []string{"a1", "a2"}, []string{"a1", "1", "a2", "0"}, []string{"a2", "a1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			producer, consumer, rdb := setupTestQueue(t)
			consumer.SetPrefetchCount(tc.prefetch)
			consumer.SetSamePartitionBatch(true)
			consumer.SetContinuation(true)
			ctx := context.Background()
			base := time.Now().Add(-time.Second)
			for i, id := range tc.ids {
				publishContinuation(t, producer, id, "!p:a", "g", base.Add(time.Duration(i)*time.Millisecond))
			}
			setChain(t, rdb, tc.chain...)

			got, err := consumer.Get(ctx)
			require.NoError(t, err)
			require.Equal(t, tc.reject, sortedLike(tc.reject, idsOf(got)))
			for _, id := range tc.reject {
				require.NoError(t, consumer.Reject(ctx, id, 30))
			}
			requireSlot(t, rdb, "", "!p:a", false)
			_, err = rdb.HGet(ctx, "queue:test-queue:continue:n", "!p:a").Result()
			require.ErrorIs(t, err, redis.Nil)
		})
	}
}

// sortedLike возвращает got в порядке want, если состав совпал.
func sortedLike(want, got []string) []string {
	if len(want) != len(got) {
		return got
	}
	seen := map[string]bool{}
	for _, id := range got {
		seen[id] = true
	}
	for _, id := range want {
		if !seen[id] {
			return got
		}
	}
	return want
}

// Шаг из трёх частей взят одной пачкой, ушла первая, остальные отложены: слот держится,
// пока не уйдёт последняя часть.
func TestContinuation_RejectAfterAckInSameBatchPins(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(10)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	for i, id := range []string{"a1", "a2", "a3"} {
		publishContinuation(t, producer, id, "!p:a", "g", base.Add(time.Duration(i)*time.Millisecond))
	}
	setChain(t, rdb, "a1", "1", "a2", "1", "a3", "0")

	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a1", "a2", "a3"}, idsOf(got))
	require.NoError(t, consumer.Ack(ctx, "a1", 0))
	require.NoError(t, consumer.Reject(ctx, "a2", 0))
	require.NoError(t, consumer.Reject(ctx, "a3", 0))
	requireSlot(t, rdb, "", "!p:a", true)

	got, err = consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a2", "a3"}, idsOf(got))
	require.NoError(t, consumer.Ack(ctx, "a2", 0))
	require.NoError(t, consumer.Reject(ctx, "a3", 0))
	requireSlot(t, rdb, "", "!p:a", true)

	got, err = consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a3"}, idsOf(got))
	require.NoError(t, consumer.Ack(ctx, "a3", 0))
	requireSlot(t, rdb, "", "!p:a", false)
	n, err := rdb.Exists(ctx, "queue:test-queue:continue:started", "queue:test-queue:continue:n").Result()
	require.NoError(t, err)
	require.Zero(t, n, "после шага отметок не остаётся")
}

// Следующий шаг того же чата не наследует отметку законченного.
func TestContinuation_NextStepStartsUnpinned(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(10)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	for i, id := range []string{"a1", "a2", "b1", "b2"} {
		publishContinuation(t, producer, id, "!p:a", "g", base.Add(time.Duration(i)*time.Millisecond))
	}
	setChain(t, rdb, "a1", "1", "a2", "0", "b1", "1", "b2", "0")

	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a1", "a2"}, idsOf(got))
	require.NoError(t, consumer.Ack(ctx, "a1", 0))
	require.NoError(t, consumer.Ack(ctx, "a2", 0))

	got, err = consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"b1", "b2"}, idsOf(got))
	require.NoError(t, consumer.Reject(ctx, "b1", 0))
	require.NoError(t, consumer.Reject(ctx, "b2", 0))
	requireSlot(t, rdb, "", "!p:a", false)
}

// Отметка живёт в той же lane, что и слот.
func TestContinuation_StartedMarkIsPerLane(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	for i, id := range []string{"a1", "a2"} {
		require.NoError(t, producer.Publish(ctx, &Task{
			ID: id, Partition: "!p:a", QueuePriority: 10_000, Groups: []string{"g"},
			Payload: []byte(id), Scheduled: base.Add(time.Duration(i) * time.Millisecond),
		}))
	}
	setChain(t, rdb, "a1", "1", "a2", "0")

	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a1"}, idsOf(got))
	require.NoError(t, consumer.Ack(ctx, "a1", 0))
	got, err = consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a2"}, idsOf(got))
	require.NoError(t, consumer.Reject(ctx, "a2", 0))
	requireSlot(t, rdb, "qp10000:", "!p:a", true)
	requireSlot(t, rdb, "", "!p:a", false)
}

// Отказы не выбирают потолок частей: он считает ушедшие части, а не попытки.
func TestContinuation_RepeatedRejectDoesNotSpendCap(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(1)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	consumer.SetContinuationCap(3)
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	for i, id := range []string{"a1", "a2", "a3", "a4"} {
		publishContinuation(t, producer, id, "!p:a", "g", base.Add(time.Duration(i)*time.Millisecond))
	}
	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a1"}, idsOf(got))
	require.NoError(t, consumer.Ack(ctx, "a1", 0))
	for i := 0; i < 5; i++ {
		got, err = consumer.Get(ctx)
		require.NoError(t, err)
		require.Equal(t, []string{"a2"}, idsOf(got))
		require.NoError(t, consumer.Reject(ctx, "a2", 0))
		n, err := rdb.HGet(ctx, "queue:test-queue:continue:n", "!p:a").Int()
		require.NoError(t, err)
		require.Equal(t, 1, n)
	}
}

// Прод 14.12.2026: под лимитом страницы слот держали ~15 000 чатов, которым отправку только
// отложили, и вторая часть начатого чата ждала за ними.
func TestContinuation_StartedChatGoesBeforeRejectedUnstarted(t *testing.T) {
	producer, consumer, rdb := setupTestQueue(t)
	consumer.SetPrefetchCount(10)
	consumer.SetSamePartitionBatch(true)
	consumer.SetContinuation(true)
	ctx := context.Background()
	base := time.Now().Add(-time.Second)
	for i := 0; i < 50; i++ {
		id := fmt.Sprintf("s%02d", i)
		publishContinuation(t, producer, id+"-1", "!p:"+id, "page", base)
		publishContinuation(t, producer, id+"-2", "!p:"+id, "page", base.Add(time.Millisecond))
		setChain(t, rdb, id+"-1", "1", id+"-2", "0")
		got, err := consumer.Get(ctx)
		require.NoError(t, err)
		require.Equal(t, []string{id + "-1", id + "-2"}, idsOf(got))
		require.NoError(t, consumer.Reject(ctx, id+"-1", 1))
		require.NoError(t, consumer.Reject(ctx, id+"-2", 1))
	}
	publishContinuation(t, producer, "a1", "!p:a", "page", base)
	publishContinuation(t, producer, "a2", "!p:a", "page", base.Add(time.Millisecond))
	setChain(t, rdb, "a1", "1", "a2", "0")
	got, err := consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a1", "a2"}, idsOf(got))
	require.NoError(t, consumer.Ack(ctx, "a1", 0))
	require.NoError(t, consumer.Reject(ctx, "a2", 1))
	time.Sleep(1200 * time.Millisecond)

	got, err = consumer.Get(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"a2"}, idsOf(got), "досылка начатого чата идёт первой")
}
