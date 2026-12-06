package redisqueue

import (
	"context"
	"fmt"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// Admin предоставляет операции для обслуживания очередей
type Admin struct {
	redis *redis.Client
}

// NewAdmin создаёт админ для управления очередями
func NewAdmin(redisClient *redis.Client) *Admin {
	return &Admin{redis: redisClient}
}

// MaxListPartitions — лимит выдачи ListPartitions / ListGroups / ListTags.
const MaxListPartitions = 100

// MaxListFilterLen — макс. длина подстроки/glob-фильтра (защита от гигантского MATCH).
const MaxListFilterLen = 256

// scanMatchCount — COUNT hint для SSCAN/ZSCAN/SCAN (батч, не лимит выборки).
const scanMatchCount = 200

// PartitionStats статистика по партиции
type PartitionStats struct {
	Partition  string
	Pending    int64
	InProgress int64
	Priorities []string
	Groups     []string
	Locked     bool
	Blocked    bool
}

// GroupStats — группа очереди (ZSET groups + ready).
type GroupStats struct {
	Name    string
	Ready   int64   // ZCARD group:g:ready
	Score   float64 // unlockAt ms из groups:blocked (max по lanes); 0 / ≤ now → свободна
	Blocked bool
}

// QueueStats статистика по очереди
type QueueStats struct {
	QueueName       string
	Partitions      []PartitionStats
	Groups          []GroupStats
	TotalPending    int64
	TotalInProgress int64
	Consumers       []string
	PartitionTotal  int // сколько партиций найдено до limit (для ListPartitions)
}

// ListQueues возвращает имена очередей: индекс srq:queues ∪ SCAN partitions/consumers (legacy).
// Сортировка по имени. Depth — ListQueueIndex / QueueDepth.
func (a *Admin) ListQueues(ctx context.Context) ([]string, error) {
	seen := make(map[string]struct{})
	if zs, err := a.redis.ZRange(ctx, QueuesIndexKey, 0, -1).Result(); err == nil {
		for _, name := range zs {
			if name != "" {
				seen[name] = struct{}{}
			}
		}
	} else if err != redis.Nil {
		return nil, err
	}
	if err := a.scanQueueNames(ctx, seen); err != nil {
		return nil, err
	}
	queues := make([]string, 0, len(seen))
	for name := range seen {
		queues = append(queues, name)
	}
	sort.Strings(queues)
	return queues, nil
}

// HasQueueIndex — в srq:queues есть хотя бы одна очередь (реестр уже создавали).
func (a *Admin) HasQueueIndex(ctx context.Context) (bool, error) {
	n, err := a.redis.ZCard(ctx, QueuesIndexKey).Result()
	if err == redis.Nil {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// ListQueuesScan — только SCAN partitions/consumers (без srq:queues). Legacy fallback.
func (a *Admin) ListQueuesScan(ctx context.Context) ([]string, error) {
	seen := make(map[string]struct{})
	if err := a.scanQueueNames(ctx, seen); err != nil {
		return nil, err
	}
	queues := make([]string, 0, len(seen))
	for name := range seen {
		queues = append(queues, name)
	}
	sort.Strings(queues)
	return queues, nil
}

// scanQueueNames — SCAN legacy partitions + qpN:partitions + consumers → имена очередей.
func (a *Admin) scanQueueNames(ctx context.Context, seen map[string]struct{}) error {
	type pat struct {
		match  string
		suffix string
	}
	for _, p := range []pat{
		{"queue:*:partitions", ":partitions"},
		{"queue:*:qp*:partitions", ":partitions"},
		{"queue:*:consumers", ":consumers"},
	} {
		iter := a.redis.Scan(ctx, 0, p.match, 200).Iterator()
		for iter.Next(ctx) {
			key := iter.Val()
			if !strings.HasPrefix(key, "queue:") || !strings.HasSuffix(key, p.suffix) {
				continue
			}
			name := strings.TrimPrefix(strings.TrimSuffix(key, p.suffix), "queue:")
			// qp lane: "myq:qp5" → "myq"
			if i := strings.Index(name, ":qp"); i > 0 {
				rest := name[i+3:]
				if rest != "" && !strings.Contains(rest, ":") {
					// digits only
					if _, err := strconv.Atoi(rest); err == nil {
						name = name[:i]
					}
				}
			}
			if name != "" {
				seen[name] = struct{}{}
			}
		}
		if err := iter.Err(); err != nil {
			return err
		}
	}
	return nil
}

// ListQueueIndex — очереди из srq:queues с total (score). byDepth=true → ZREVRANGE (толстые сверху).
func (a *Admin) ListQueueIndex(ctx context.Context, byDepth bool) ([]QueueIndexEntry, error) {
	var zs []redis.Z
	var err error
	if byDepth {
		zs, err = a.redis.ZRevRangeWithScores(ctx, QueuesIndexKey, 0, -1).Result()
	} else {
		zs, err = a.redis.ZRangeWithScores(ctx, QueuesIndexKey, 0, -1).Result()
	}
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := make([]QueueIndexEntry, 0, len(zs))
	for _, z := range zs {
		name, _ := z.Member.(string)
		if name == "" {
			continue
		}
		out = append(out, QueueIndexEntry{Name: name, Total: int64(z.Score)})
	}
	if !byDepth {
		sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	}
	return out, nil
}

// QueueDepth — score очереди в srq:queues (0 если нет).
func (a *Admin) QueueDepth(ctx context.Context, queueName string) (int64, error) {
	score, err := a.redis.ZScore(ctx, QueuesIndexKey, queueName).Result()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return int64(score), nil
}

// QueueDepthIfIndexed — total и ok=true только если очередь есть в srq:queues.
func (a *Admin) QueueDepthIfIndexed(ctx context.Context, queueName string) (total int64, ok bool, err error) {
	score, err := a.redis.ZScore(ctx, QueuesIndexKey, queueName).Result()
	if err == redis.Nil {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	return int64(score), true, nil
}

// RebuildQueueDepth пересчитывает total = pending + in-progress и пишет в srq:queues.
// Медленно на больших очередях — по кнопке / после ручного DEL.
func (a *Admin) RebuildQueueDepth(ctx context.Context, queueName string) (int64, error) {
	if queueName == "" {
		return 0, fmt.Errorf("queue name required")
	}
	pending, err := a.queuePendingTotal(ctx, queueName)
	if err != nil {
		return 0, err
	}
	var inProg int64
	consumers, _ := a.redis.SMembers(ctx, "queue:"+queueName+":consumers").Result()
	for _, cid := range consumers {
		n, _ := a.redis.HLen(ctx, "queue:"+queueName+":consumer:"+cid+":tasks").Result()
		inProg += n
	}
	total := pending + inProg
	if total < 0 {
		total = 0
	}
	if err := a.redis.ZAdd(ctx, QueuesIndexKey, redis.Z{Score: float64(total), Member: queueName}).Err(); err != nil {
		return 0, err
	}
	return total, nil
}

// Inspect возвращает статистику по очередям с фильтрами.
// Если задан queueFilter — ListQueues не вызывается (без лишнего SCAN).
func (a *Admin) Inspect(ctx context.Context, queueFilter, partitionFilter string) ([]*QueueStats, error) {
	var queues []string
	if queueFilter != "" {
		queues = []string{queueFilter}
	} else {
		var err error
		queues, err = a.ListQueues(ctx)
		if err != nil {
			return nil, err
		}
	}

	var result []*QueueStats
	for _, q := range queues {
		stats, err := a.queueStats(ctx, q, partitionFilter)
		if err != nil {
			return nil, fmt.Errorf("queue %s: %w", q, err)
		}
		if stats != nil {
			result = append(result, stats)
		}
	}
	return result, nil
}

func (a *Admin) queueStats(ctx context.Context, queueName, partitionFilter string) (*QueueStats, error) {
	parts, total, err := a.ListPartitions(ctx, queueName, partitionFilter, MaxListPartitions)
	if err != nil {
		return nil, err
	}
	groups, _, err := a.ListGroups(ctx, queueName, "", MaxListPartitions)
	if err != nil {
		return nil, err
	}

	stats := &QueueStats{
		QueueName:      queueName,
		PartitionTotal: total,
		Partitions:     parts,
		Groups:         groups,
	}
	consumersKey := "queue:" + queueName + ":consumers"
	consumers, _ := a.redis.SMembers(ctx, consumersKey).Result()
	stats.Consumers = consumers

	for _, cid := range consumers {
		tasksKey := "queue:" + queueName + ":consumer:" + cid + ":tasks"
		n, _ := a.redis.HLen(ctx, tasksKey).Result()
		stats.TotalInProgress += n
	}
	for _, ps := range parts {
		stats.TotalPending += ps.Pending
	}
	return stats, nil
}

// QueueOverview — сводка с учётом qp lanes: уникальные партиции, pending (SCAN ZCARD),
// in-progress, группы (ready по всем lanes).
func (a *Admin) QueueOverview(ctx context.Context, queueName string) (*QueueStats, error) {
	_, total, err := a.unionPartitionIDs(ctx, queueName, "", 0)
	if err != nil {
		return nil, err
	}
	groups, _, err := a.ListGroups(ctx, queueName, "", MaxListPartitions)
	if err != nil {
		return nil, err
	}
	stats := &QueueStats{
		QueueName:      queueName,
		PartitionTotal: total,
		Groups:         groups,
	}
	consumers, _ := a.redis.SMembers(ctx, "queue:"+queueName+":consumers").Result()
	stats.Consumers = consumers
	for _, cid := range consumers {
		n, _ := a.redis.HLen(ctx, "queue:"+queueName+":consumer:"+cid+":tasks").Result()
		stats.TotalInProgress += n
	}
	pending, err := a.queuePendingTotal(ctx, queueName)
	if err != nil {
		return nil, err
	}
	stats.TotalPending = pending
	return stats, nil
}

// queuePendingTotal — сумма ZCARD по ZSET задач во всех lanes
// (SCAN queue:{q}:*partition:*; без meta :priorities/:groups/:lock/:count и без mapping task→part).
func (a *Admin) queuePendingTotal(ctx context.Context, queueName string) (int64, error) {
	pattern := "queue:" + queueName + ":*partition:*"
	prefixLegacy := "queue:" + queueName + ":partition:"
	var total int64
	var batch []string
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		pipe := a.redis.Pipeline()
		cmds := make([]*redis.IntCmd, len(batch))
		for i, k := range batch {
			cmds[i] = pipe.ZCard(ctx, k)
		}
		if _, err := pipe.Exec(ctx); err != nil && err != redis.Nil {
			return err
		}
		for _, c := range cmds {
			n, _ := c.Result()
			total += n
		}
		batch = batch[:0]
		return nil
	}
	iter := a.redis.Scan(ctx, 0, pattern, scanMatchCount).Iterator()
	for iter.Next(ctx) {
		key := iter.Val()
		// legacy mapping / meta
		if strings.HasPrefix(key, prefixLegacy) && isPartitionKeyMeta(key, prefixLegacy) {
			continue
		}
		// qp lane meta: ...:qpN:partition:part:priorities
		if strings.HasSuffix(key, ":priorities") ||
			strings.HasSuffix(key, ":groups") ||
			strings.HasSuffix(key, ":lock") ||
			strings.HasSuffix(key, ":count") {
			continue
		}
		// ZSET задач: ...:partition:{part}:{prio} — после "partition:" есть part:prio
		idx := strings.Index(key, ":partition:")
		if idx < 0 {
			continue
		}
		rest := key[idx+len(":partition:"):]
		if !strings.Contains(rest, ":") {
			continue
		}
		batch = append(batch, key)
		if len(batch) >= 64 {
			if err := flush(); err != nil {
				return 0, err
			}
		}
	}
	if err := iter.Err(); err != nil {
		return 0, err
	}
	if err := flush(); err != nil {
		return 0, err
	}
	return total, nil
}

// QueueStatsBounds — min/max unix-sec в stats:index (0,0 если пусто).
func (a *Admin) QueueStatsBounds(ctx context.Context, queueName string) (fromSec, toSec int64, err error) {
	indexKey := "queue:" + queueName + ":stats:index"
	n, err := a.redis.ZCard(ctx, indexKey).Result()
	if err != nil && err != redis.Nil {
		return 0, 0, err
	}
	if n == 0 {
		return 0, 0, nil
	}
	first, err := a.redis.ZRange(ctx, indexKey, 0, 0).Result()
	if err != nil || len(first) == 0 {
		return 0, 0, err
	}
	last, err := a.redis.ZRange(ctx, indexKey, -1, -1).Result()
	if err != nil || len(last) == 0 {
		return 0, 0, err
	}
	fromSec, err = strconv.ParseInt(first[0], 10, 64)
	if err != nil {
		return 0, 0, err
	}
	toSec, err = strconv.ParseInt(last[0], 10, 64)
	if err != nil {
		return 0, 0, err
	}
	return fromSec, toSec, nil
}

// ListPartitions — уникальные партиции по всем qp lanes (+ legacy).
// total — число уникальных; выборка ≤limit (сортировка по имени).
func (a *Admin) ListPartitions(ctx context.Context, queueName, substr string, limit int) (parts []PartitionStats, total int, err error) {
	if limit <= 0 || limit > MaxListPartitions {
		limit = MaxListPartitions
	}
	ids, total, err := a.unionPartitionIDs(ctx, queueName, substr, limit)
	if err != nil {
		return nil, 0, err
	}
	consumers, _ := a.redis.SMembers(ctx, "queue:"+queueName+":consumers").Result()
	parts = make([]PartitionStats, 0, len(ids))
	for _, part := range ids {
		parts = append(parts, a.partitionStats(ctx, queueName, part, consumers))
	}
	return parts, total, nil
}

// sscanMembers собирает до limit members SET через SSCAN MATCH.
// substr — фрагмент Redis glob (можно * ? [abc]); итоговый паттерн *{substr}*.
// Останавливается как только набрано limit — весь SET не читает.
func (a *Admin) sscanMembers(ctx context.Context, key, substr string, limit int) ([]string, error) {
	match := listMatchGlob(substr)
	seen := make(map[string]struct{}, limit)
	out := make([]string, 0, limit)
	var cursor uint64
	for {
		keys, next, err := a.redis.SScan(ctx, key, cursor, match, scanMatchCount).Result()
		if err != nil {
			return nil, err
		}
		for _, m := range keys {
			if m == "" {
				continue
			}
			if _, ok := seen[m]; ok {
				continue
			}
			seen[m] = struct{}{}
			out = append(out, m)
			if len(out) >= limit {
				return out, nil
			}
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return out, nil
}

func (a *Admin) partitionStats(ctx context.Context, queueName, part string, consumers []string) PartitionStats {
	ps := PartitionStats{Partition: part}
	lanes, _ := a.queueLanePriorities(ctx, queueName)
	pending, priorities := a.partitionPendingAcrossLanes(ctx, queueName, part, lanes)
	ps.Pending = pending
	ps.Priorities = priorities

	ps.Locked = a.redis.Exists(ctx, "queue:"+queueName+":partition:"+part+":lock").Val() > 0
	ps.Blocked = a.isPartitionBlocked(ctx, queueName, part)

	pgroups, _ := a.redis.SMembers(ctx, "queue:"+queueName+":partition:"+part+":groups").Result()
	if len(pgroups) == 0 {
		pgroups = []string{DefaultGroup}
	}
	sort.Strings(pgroups)
	ps.Groups = pgroups

	for _, cid := range consumers {
		tasksKey := "queue:" + queueName + ":consumer:" + cid + ":tasks"
		taskIds, _ := a.redis.HKeys(ctx, tasksKey).Result()
		for _, tid := range taskIds {
			taskPart, _ := a.redis.Get(ctx, "queue:"+queueName+":partition:"+tid).Result()
			if taskPart == part {
				ps.InProgress++
			}
		}
	}
	return ps
}

func (a *Admin) nowMs(ctx context.Context) float64 {
	nowMs := float64(time.Now().UnixMilli())
	if t, err := a.redis.Time(ctx).Result(); err == nil {
		nowMs = float64(t.UnixMilli())
	}
	return nowMs
}

func (a *Admin) streamPrefs(ctx context.Context, queueName string) []string {
	prefs := []string{""}
	zs, err := a.redis.ZRange(ctx, "queue:"+queueName+":priorities", 0, -1).Result()
	if err != nil {
		return prefs
	}
	for _, s := range zs {
		prefs = append(prefs, "qp"+s+":")
	}
	return prefs
}

// groupBlockUnlockAt — max unlockAt по {pref}groups:blocked (prefs: legacy "" + qpN:).
func (a *Admin) groupBlockUnlockAt(ctx context.Context, queueName, group string, prefs []string) float64 {
	var max float64
	for _, pref := range prefs {
		key := "queue:" + queueName + ":" + pref + "groups:blocked"
		if s, err := a.redis.ZScore(ctx, key, group).Result(); err == nil && s > max {
			max = s
		}
	}
	return max
}

func (a *Admin) groupStatsFromZ(ctx context.Context, queueName string, z redis.Z, nowMs float64) GroupStats {
	name, _ := z.Member.(string)
	lanes, _ := a.queueLanePriorities(ctx, queueName)
	ready := a.groupReadyTotal(ctx, queueName, name, lanes)
	prefs := a.streamPrefs(ctx, queueName)
	unlock := a.groupBlockUnlockAt(ctx, queueName, name, prefs)
	return GroupStats{
		Name:    name,
		Ready:   ready,
		Score:   unlock,
		Blocked: unlock > nowMs,
	}
}

// isPartitionBlocked: blocked (partition) или groups score > now.
func (a *Admin) isPartitionBlocked(ctx context.Context, queueName, partition string) bool {
	nowMs := a.nowMs(ctx)
	blockedKey := "queue:" + queueName + ":blocked"
	if score, err := a.redis.ZScore(ctx, blockedKey, partition).Result(); err == nil && nowMs < score {
		return true
	}
	groups, _ := a.redis.SMembers(ctx, "queue:"+queueName+":partition:"+partition+":groups").Result()
	if len(groups) == 0 {
		groups = []string{DefaultGroup}
	}
	prefs := a.streamPrefs(ctx, queueName)
	for _, g := range groups {
		if a.groupBlockUnlockAt(ctx, queueName, g, prefs) > nowMs {
			return true
		}
	}
	return false
}

// BlockGroups паркует группы на waitTime секунд (см. Consumer.BlockGroups).
func (a *Admin) BlockGroups(ctx context.Context, queueName string, waitTime float64, groups ...string) error {
	return blockGroups(ctx, a.redis, queueName, waitTime, false, groups...)
}

// ListBlockedPartitions — партиции с unlockAt > now из ZSET blocked (без обхода всех партиций).
func (a *Admin) ListBlockedPartitions(ctx context.Context, queueName string) ([]PartitionStats, error) {
	nowMs := a.nowMs(ctx)
	zs, err := a.redis.ZRangeByScoreWithScores(ctx, "queue:"+queueName+":blocked", &redis.ZRangeBy{
		Min: "(" + strconv.FormatFloat(nowMs, 'f', -1, 64),
		Max: "+inf",
	}).Result()
	if err == redis.Nil {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	consumers, _ := a.redis.SMembers(ctx, "queue:"+queueName+":consumers").Result()
	out := make([]PartitionStats, 0, len(zs))
	for _, z := range zs {
		name, _ := z.Member.(string)
		if name == "" {
			continue
		}
		ps := a.partitionStats(ctx, queueName, name, consumers)
		ps.Blocked = true
		out = append(out, ps)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Partition < out[j].Partition })
	return out, nil
}

// ListBlockedGroups — группы с score > now (на паузе).
func (a *Admin) ListBlockedGroups(ctx context.Context, queueName string) ([]GroupStats, error) {
	nowMs := a.nowMs(ctx)
	prefs := a.streamPrefs(ctx, queueName)
	seen := make(map[string]GroupStats)
	minScore := "(" + strconv.FormatFloat(nowMs, 'f', -1, 64)
	for _, pref := range prefs {
		key := "queue:" + queueName + ":" + pref + "groups:blocked"
		zs, err := a.redis.ZRangeByScoreWithScores(ctx, key, &redis.ZRangeBy{Min: minScore, Max: "+inf"}).Result()
		if err != nil && err != redis.Nil {
			return nil, err
		}
		for _, z := range zs {
			name, _ := z.Member.(string)
			if name == "" {
				continue
			}
			gs := a.groupStatsFromZ(ctx, queueName, redis.Z{Member: name, Score: z.Score}, nowMs)
			if prev, ok := seen[name]; ok {
				if gs.Score > prev.Score {
					seen[name] = gs
				}
			} else {
				seen[name] = gs
			}
		}
	}
	out := make([]GroupStats, 0, len(seen))
	for _, gs := range seen {
		out = append(out, gs)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// TagStats — индекс тега (SCARD queue:…:tag:…).
type TagStats struct {
	Tag   string
	Count int64
}

// BlockPartition паркует партицию в ZSET blocked на waitTime секунд (как Reject rate-limit).
// Get не берёт задачи из этой партиции, пока now < unlockAt. Consumer :lock не трогаем.
// Ready score поднимаем до unlockAt, чтобы idle Get не крутил due-срез.
func (a *Admin) BlockPartition(ctx context.Context, queueName, partition string, waitTime float64) error {
	if partition == "" {
		return fmt.Errorf("partition is required")
	}
	if waitTime <= 0 {
		return fmt.Errorf("waitTime must be > 0")
	}
	nowMs := float64(time.Now().UnixMilli())
	if t, err := a.redis.Time(ctx).Result(); err == nil {
		nowMs = float64(t.UnixMilli())
	}
	unlockAt := nowMs + waitTime*1000
	if err := a.redis.ZAdd(ctx, "queue:"+queueName+":blocked", redis.Z{
		Score:  unlockAt,
		Member: partition,
	}).Err(); err != nil {
		return err
	}
	a.bumpPartitionReadyAt(ctx, queueName, partition, unlockAt)
	return nil
}

// UnblockPartition снимает партицию из blocked — воркеры снова могут брать задачи.
// Ready score сбрасываем в now (Get self-heal'ит до min head).
func (a *Admin) UnblockPartition(ctx context.Context, queueName, partition string) error {
	if partition == "" {
		return fmt.Errorf("partition is required")
	}
	if err := a.redis.ZRem(ctx, "queue:"+queueName+":blocked", partition).Err(); err != nil {
		return err
	}
	a.bumpPartitionReadyAt(ctx, queueName, partition, a.nowMs(ctx))
	return nil
}

// bumpPartitionReadyAt — обновить ready score, если партиция уже member в group ready.
// Каталог {pref}groups синхронизируем как nextDue (min ready), не как block.
func (a *Admin) bumpPartitionReadyAt(ctx context.Context, queueName, partition string, readyAt float64) {
	pgroups, _ := a.redis.SMembers(ctx, "queue:"+queueName+":partition:"+partition+":groups").Result()
	if len(pgroups) == 0 {
		pgroups = []string{DefaultGroup}
	}
	nowMs := a.nowMs(ctx)
	for _, pref := range a.streamPrefs(ctx, queueName) {
		for _, g := range pgroups {
			key := "queue:" + queueName + ":" + pref + "group:" + g + ":ready"
			if _, err := a.redis.ZScore(ctx, key, partition).Result(); err == nil {
				_ = a.redis.ZAdd(ctx, key, redis.Z{Score: readyAt, Member: partition}).Err()
				catalog := "queue:" + queueName + ":" + pref + "groups"
				due, _ := a.redis.ZCount(ctx, key, "-inf", fmt.Sprintf("%d", int64(nowMs))).Result()
				if due > 0 {
					_ = a.redis.ZAdd(ctx, catalog, redis.Z{Score: 0, Member: g}).Err()
				} else if next, err := a.redis.ZRangeByScoreWithScores(ctx, key, &redis.ZRangeBy{
					Min: "(" + fmt.Sprintf("%d", int64(nowMs)), Max: "+inf", Offset: 0, Count: 1,
				}).Result(); err == nil && len(next) > 0 {
					_ = a.redis.ZAdd(ctx, catalog, redis.Z{Score: next[0].Score, Member: g}).Err()
				}
			}
		}
	}
}

// ListGroups — union каталогов {pref}groups (legacy + qp lanes).
// total — число уникальных имён без фильтра; out — страница ≤limit (с фильтром substr).
func (a *Admin) ListGroups(ctx context.Context, queueName, substr string, limit int) ([]GroupStats, int, error) {
	if limit <= 0 || limit > MaxListPartitions {
		limit = MaxListPartitions
	}
	nowMs := a.nowMs(ctx)
	prefs := a.streamPrefs(ctx, queueName)
	seen := make(map[string]struct{})
	var all []string
	for _, pref := range prefs {
		groupsKey := "queue:" + queueName + ":" + pref + "groups"
		zs, err := a.redis.ZRange(ctx, groupsKey, 0, -1).Result()
		if err != nil && err != redis.Nil {
			return nil, 0, err
		}
		for _, name := range zs {
			if name == "" {
				continue
			}
			if _, ok := seen[name]; ok {
				continue
			}
			seen[name] = struct{}{}
			all = append(all, name)
		}
	}
	total := len(all)
	if total == 0 {
		lanes, _ := a.queueLanePriorities(ctx, queueName)
		ready := a.groupReadyTotal(ctx, queueName, DefaultGroup, lanes)
		if ready > 0 {
			return []GroupStats{{Name: DefaultGroup, Ready: ready}}, 1, nil
		}
		return nil, 0, nil
	}
	sort.Strings(all)
	names := all
	if substr != "" {
		pat := listMatchGlob(substr)
		filtered := make([]string, 0, len(all))
		for _, name := range all {
			ok, err := path.Match(pat, name)
			if err == nil && ok {
				filtered = append(filtered, name)
			}
		}
		names = filtered
	}
	if len(names) > limit {
		names = names[:limit]
	}
	out := make([]GroupStats, 0, len(names))
	for _, name := range names {
		out = append(out, a.groupStatsFromZ(ctx, queueName, redis.Z{Member: name, Score: 0}, nowMs))
	}
	return out, total, nil
}

// ListTags — страница ≤limit через SCAN MATCH; total не считается (всегда 0). См. CountTags.
func (a *Admin) ListTags(ctx context.Context, queueName, substr string, limit int) ([]TagStats, int, error) {
	if limit <= 0 || limit > MaxListPartitions {
		limit = MaxListPartitions
	}
	prefix := "queue:" + queueName + ":tag:"
	// substr — glob-фрагмент; ключ = prefix + tag → MATCH prefix+*{substr}*
	pattern := prefix + listMatchGlob(substr)
	seen := make(map[string]struct{}, limit)
	tags := make([]string, 0, limit)
	var cursor uint64
	for len(tags) < limit {
		keys, next, err := a.redis.Scan(ctx, cursor, pattern, scanMatchCount).Result()
		if err != nil {
			return nil, 0, err
		}
		for _, key := range keys {
			if !strings.HasPrefix(key, prefix) {
				continue
			}
			tag := strings.TrimPrefix(key, prefix)
			if tag == "" {
				continue
			}
			if _, ok := seen[tag]; ok {
				continue
			}
			seen[tag] = struct{}{}
			tags = append(tags, tag)
			if len(tags) >= limit {
				break
			}
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	sort.Strings(tags)
	out := make([]TagStats, 0, len(tags))
	for _, tag := range tags {
		n, _ := a.redis.SCard(ctx, prefix+tag).Result()
		out = append(out, TagStats{Tag: tag, Count: n})
	}
	return out, 0, nil
}

// CountTags — полное число тегов (итеративный SCAN, маленький COUNT). Тяжёлый; только по запросу UI.
func (a *Admin) CountTags(ctx context.Context, queueName string) (int, error) {
	prefix := "queue:" + queueName + ":tag:"
	seen := make(map[string]struct{})
	var cursor uint64
	for {
		keys, next, err := a.redis.Scan(ctx, cursor, prefix+"*", scanMatchCount).Result()
		if err != nil {
			return 0, err
		}
		for _, key := range keys {
			if !strings.HasPrefix(key, prefix) {
				continue
			}
			tag := strings.TrimPrefix(key, prefix)
			if tag == "" {
				continue
			}
			seen[tag] = struct{}{}
		}
		cursor = next
		if cursor == 0 {
			break
		}
	}
	return len(seen), nil
}

// listMatchGlob строит паттерн Redis MATCH из пользовательского фильтра.
// Пусто → "*"; иначе "*{filter}*" (filter — glob: * ? [abc] допустимы).
// Это не инъекция команд: MATCH — аргумент SSCAN/ZSCAN/SCAN через go-redis.
func listMatchGlob(filter string) string {
	if filter == "" {
		return "*"
	}
	if len(filter) > MaxListFilterLen {
		filter = filter[:MaxListFilterLen]
	}
	return "*" + filter + "*"
}

// TaskRemoval — результат удаления одной задачи (Remove / RemoveByTag).
type TaskRemoval struct {
	TaskID  string
	Payload []byte
	Status  string // RemovalStatusMissing | RemovalStatusInProgress | RemovalStatusRemoved
}

// RemoveByTagOptions настройки массового удаления по тегу.
type RemoveByTagOptions struct {
	// Limit — сколько задач обработать за вызов (default 100, max 1000).
	Limit int
	// ReturnPayload — возвращать ли payload для removed (и missing, если ещё был).
	ReturnPayload bool
}

// Remove атомарно снимает ожидающую задачу из очереди по ID (без consumer).
// missing — задачи нет; inprogress — взята консьюмером (не трогаем); removed — снята.
func (a *Admin) Remove(ctx context.Context, queueName, taskID string) (*TaskRemoval, error) {
	if taskID == "" {
		return nil, fmt.Errorf("task ID is required")
	}

	result, err := getRemoveScript().Run(ctx, a.redis, []string{}, queueName, taskID).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to remove task: %w", err)
	}

	arr, ok := result.([]interface{})
	if !ok || len(arr) == 0 {
		return nil, fmt.Errorf("unexpected remove script response: %v", result)
	}

	status, _ := arr[0].(string)
	payload := ""
	if status == RemovalStatusRemoved && len(arr) > 1 && arr[1] != nil {
		payload, _ = arr[1].(string)
	}

	raw := []byte(payload)
	decoded, err := decodePayloadFromRedis(raw)
	if err != nil {
		return nil, fmt.Errorf("decode payload: %w", err)
	}
	return &TaskRemoval{
		TaskID:  taskID,
		Payload: decoded,
		Status:  status,
	}, nil
}

// RemoveByTag атомарно удаляет до Limit ожидающих задач с тегом.
// Предпочитает removed: missing/inprogress вытесняются из ответа, пока не наберётся Limit removed
// или не закончится индекс тега. Если в ответе только inprogress — снимать больше нечего
// (остались задачи в обработке у воркеров).
func (a *Admin) RemoveByTag(ctx context.Context, queueName, tag string, opts RemoveByTagOptions) ([]TaskRemoval, error) {
	if tag == "" {
		return nil, fmt.Errorf("tag is required")
	}
	if strings.Contains(tag, TagSeparator) {
		return nil, fmt.Errorf("tag %q contains forbidden separator %q", tag, TagSeparator)
	}

	limit := opts.Limit
	if limit <= 0 {
		limit = DefaultRemoveByTagLimit
	}
	if limit > MaxRemoveByTagLimit {
		limit = MaxRemoveByTagLimit
	}

	returnPayload := "0"
	if opts.ReturnPayload {
		returnPayload = "1"
	}

	result, err := getRemoveByTagScript().Run(ctx, a.redis, []string{},
		queueName, tag, limit, returnPayload,
	).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to remove by tag: %w", err)
	}

	arr, ok := result.([]interface{})
	if !ok {
		return nil, fmt.Errorf("unexpected remove-by-tag response: %v", result)
	}

	out := make([]TaskRemoval, 0, len(arr)/3)
	for i := 0; i+2 < len(arr); i += 3 {
		taskID, _ := arr[i].(string)
		status, _ := arr[i+1].(string)
		payload := ""
		if arr[i+2] != nil {
			payload, _ = arr[i+2].(string)
		}
		raw := []byte(payload)
		decoded, err := decodePayloadFromRedis(raw)
		if err != nil {
			return nil, fmt.Errorf("decode payload %s: %w", taskID, err)
		}
		out = append(out, TaskRemoval{
			TaskID:  taskID,
			Payload: decoded,
			Status:  status,
		})
	}
	return out, nil
}

// CountByTag возвращает число taskId в индексе тега (pending + inprogress; removed уже не считаются).
func (a *Admin) CountByTag(ctx context.Context, queueName, tag string) (int64, error) {
	if tag == "" {
		return 0, fmt.Errorf("tag is required")
	}
	if strings.Contains(tag, TagSeparator) {
		return 0, fmt.Errorf("tag %q contains forbidden separator %q", tag, TagSeparator)
	}
	return a.redis.SCard(ctx, "queue:"+queueName+":tag:"+tag).Result()
}

// Purge удаляет все задачи из очереди. Если partition != "", удаляет только указанную партицию.
func (a *Admin) Purge(ctx context.Context, queueName, partition string) (int, error) {
	if partition != "" {
		return a.purgePartition(ctx, queueName, partition)
	}
	return a.purgeQueue(ctx, queueName)
}

func (a *Admin) purgeQueue(ctx context.Context, queueName string) (int, error) {
	prefix := "queue:" + queueName + ":"
	var keys []string
	iter := a.redis.Scan(ctx, 0, prefix+"*", 0).Iterator()
	for iter.Next(ctx) {
		keys = append(keys, iter.Val())
	}
	if err := iter.Err(); err != nil {
		return 0, err
	}
	if len(keys) == 0 {
		_ = a.redis.ZRem(ctx, QueuesIndexKey, queueName).Err()
		return 0, nil
	}
	if err := a.redis.Del(ctx, keys...).Err(); err != nil {
		return 0, err
	}
	// Полный Purge — очередь исчезает из каталога (как раньше при SCAN-only).
	_ = a.redis.ZRem(ctx, QueuesIndexKey, queueName).Err()
	return len(keys), nil
}

func (a *Admin) purgePartition(ctx context.Context, queueName, partition string) (int, error) {
	var keysToDel []string
	var removedTasks int64
	prefs := []string{""}
	if qpris, err := a.redis.ZRevRange(ctx, "queue:"+queueName+":priorities", 0, -1).Result(); err == nil {
		for _, qp := range qpris {
			if qp != "" && qp != "0" {
				prefs = append(prefs, "qp"+qp+":")
			}
		}
	}

	for _, pref := range prefs {
		prioritiesKey := "queue:" + queueName + ":" + pref + "partition:" + partition + ":priorities"
		priorities, err := a.redis.ZRevRange(ctx, prioritiesKey, 0, -1).Result()
		if err != nil && err != redis.Nil {
			return 0, err
		}

		for _, prio := range priorities {
			queueKey := "queue:" + queueName + ":" + pref + "partition:" + partition + ":" + prio
			taskIds, _ := a.redis.ZRange(ctx, queueKey, 0, -1).Result()
			for _, tid := range taskIds {
				removedTasks++
				tagsKey := "queue:" + queueName + ":tags:" + tid
				tags, _ := a.redis.SMembers(ctx, tagsKey).Result()
				for _, tag := range tags {
					tagKey := "queue:" + queueName + ":tag:" + tag
					a.redis.SRem(ctx, tagKey, tid)
					if a.redis.SCard(ctx, tagKey).Val() == 0 {
						a.redis.Del(ctx, tagKey)
					}
				}
				keysToDel = append(keysToDel,
					"queue:"+queueName+":payload:"+tid,
					"queue:"+queueName+":partition:"+tid,
					"queue:"+queueName+":priority:"+tid,
					"queue:"+queueName+":qpriority:"+tid,
					"queue:"+queueName+":reject_count:"+tid,
					tagsKey,
				)
			}
			keysToDel = append(keysToDel, queueKey)
		}
		keysToDel = append(keysToDel, prioritiesKey)
		a.redis.SRem(ctx, "queue:"+queueName+":"+pref+"partitions", partition)
	}
	keysToDel = append(keysToDel, "queue:"+queueName+":partition:"+partition+":lock", "queue:"+queueName+":partition:"+partition+":block")

	if len(keysToDel) > 0 {
		if err := a.redis.Del(ctx, keysToDel...).Err(); err != nil {
			return 0, err
		}
	}
	if removedTasks > 0 {
		score, err := a.redis.ZIncrBy(ctx, QueuesIndexKey, float64(-removedTasks), queueName).Result()
		if err == nil && score < 0 {
			_ = a.redis.ZAdd(ctx, QueuesIndexKey, redis.Z{Score: 0, Member: queueName}).Err()
		}
	}
	return len(keysToDel), nil
}

// Retry возвращает все in-progress задачи обратно в очередь (для "зависших" после падения консьюмера)
func (a *Admin) Retry(ctx context.Context, queueName string) (int, error) {
	consumersKey := "queue:" + queueName + ":consumers"
	consumers, err := a.redis.SMembers(ctx, consumersKey).Result()
	if err != nil || len(consumers) == 0 {
		return 0, err
	}

	count := 0
	for _, cid := range consumers {
		tasksKey := "queue:" + queueName + ":consumer:" + cid + ":tasks"
		taskIds, err := a.redis.HKeys(ctx, tasksKey).Result()
		if err != nil || len(taskIds) == 0 {
			continue
		}
		for _, tid := range taskIds {
			if err := a.returnTaskToQueue(ctx, queueName, tid, cid); err != nil {
				continue
			}
			a.redis.HDel(ctx, tasksKey, tid)
			count++
		}
	}
	return count, nil
}

func (a *Admin) returnTaskToQueue(ctx context.Context, queueName, taskID, consumerID string) error {
	score := a.nowMs(ctx)
	// meta = original ZSET score (после Get); иначе now
	if meta, err := a.redis.HGet(ctx, "queue:"+queueName+":consumer:"+consumerID+":tasks", taskID).Result(); err == nil {
		if s, err := strconv.ParseFloat(meta, 64); err == nil {
			score = s
		}
	}
	if err := a.enqueuePending(ctx, queueName, taskID, score); err != nil {
		return err
	}
	partition, _ := a.redis.Get(ctx, "queue:"+queueName+":partition:"+taskID).Result()
	if len(partition) > 0 && partition[0] == '!' {
		countKey := "queue:" + queueName + ":consumer:" + consumerID + ":partition:" + partition + ":count"
		a.redis.Del(ctx, countKey)
		lockKey := "queue:" + queueName + ":partition:" + partition + ":lock"
		a.redis.Del(ctx, lockKey)
	}
	return nil
}

// QueueStatPoint — секундный bucket метрик воркера (queue:{q}:stats:{sec}).
type QueueStatPoint struct {
	Sec    int64
	Get    int64
	Ack    int64
	Reject int64
	Tags   map[string]int64 // tag → SCARD snapshot (поля t:{tag})
}

// ListQueueStats читает точки за [fromSec, toSec] по stats:index.
func (a *Admin) ListQueueStats(ctx context.Context, queueName string, fromSec, toSec int64) ([]QueueStatPoint, error) {
	if toSec < fromSec {
		fromSec, toSec = toSec, fromSec
	}
	indexKey := "queue:" + queueName + ":stats:index"
	members, err := a.redis.ZRangeByScore(ctx, indexKey, &redis.ZRangeBy{
		Min: strconv.FormatInt(fromSec, 10),
		Max: strconv.FormatInt(toSec, 10),
	}).Result()
	if err != nil {
		return nil, err
	}
	out := make([]QueueStatPoint, 0, len(members))
	for _, m := range members {
		sec, err := strconv.ParseInt(m, 10, 64)
		if err != nil {
			continue
		}
		key := "queue:" + queueName + ":stats:" + m
		fields, err := a.redis.HGetAll(ctx, key).Result()
		if err != nil {
			continue
		}
		pt := QueueStatPoint{Sec: sec, Tags: map[string]int64{}}
		for k, v := range fields {
			n, _ := strconv.ParseInt(v, 10, 64)
			switch {
			case k == "g":
				pt.Get = n
			case k == "a":
				pt.Ack = n
			case k == "r":
				pt.Reject = n
			case strings.HasPrefix(k, "t:"):
				pt.Tags[strings.TrimPrefix(k, "t:")] = n
			}
		}
		out = append(out, pt)
	}
	return out, nil
}
