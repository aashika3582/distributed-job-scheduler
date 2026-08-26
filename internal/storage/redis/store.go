package redis

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// ============================================================================
// Redis Data Model
//
// Key Schema:
//   scheduler:queue:{queue_name}          - LIST  (ready jobs)
//   scheduler:priority:{queue_name}       - ZSET  (priority queue: score=priority)
//   scheduler:delayed                     - ZSET  (delayed jobs: score=execute_at unix nano)
//   scheduler:jobs:{job_id}               - HASH  (hot job metadata)
//   scheduler:workers:{worker_id}         - HASH  (worker state cache)
//   scheduler:worker:active:{worker_id}   - SET   (active job IDs per worker)
//   scheduler:lock:{name}                 - STRING (distributed lock)
//   scheduler:processing                  - ZSET  (currently processing: score=lease_expiry)
//
// Source of Truth:
//   PostgreSQL = job state, worker registration, execution history
//   Redis      = queue ordering, distributed locks, hot caches, delayed scheduling
// ============================================================================

type Store struct {
	client *redis.Client
}

func New(ctx context.Context, addr, password string, db int) (*Store, error) {
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       db,
	})
	if err := client.Ping(ctx).Err(); err != nil {
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return &Store{client: client}, nil
}

func (s *Store) Close() error {
	return s.client.Close()
}

func (s *Store) Client() *redis.Client {
	return s.client
}

// ============================================================================
// Queue Operations (List-based)
// ============================================================================

// EnqueueJob pushes a job ID onto the queue list.
// We use LPUSH + RPOP (FIFO) so workers dequeue via BRPOP.
func (s *Store) EnqueueJob(ctx context.Context, queue string, jobID uuid.UUID) error {
	return s.client.LPush(ctx, queueKey(queue), jobID.String()).Err()
}

// DequeueJob pops a job ID from the right end of the queue (FIFO).
// Returns empty string if queue is empty.
func (s *Store) DequeueJob(ctx context.Context, queue string) (uuid.UUID, error) {
	val, err := s.client.RPop(ctx, queueKey(queue)).Result()
	if err == redis.Nil {
		return uuid.Nil, nil
	}
	if err != nil {
		return uuid.Nil, err
	}
	return uuid.Parse(val)
}

// DequeueJobBlocking pops a job ID with a timeout (BRPOP).
func (s *Store) DequeueJobBlocking(ctx context.Context, queues []string, timeout time.Duration) (string, uuid.UUID, error) {
	keys := make([]string, len(queues))
	for i, q := range queues {
		keys[i] = queueKey(q)
	}

	val, err := s.client.BRPop(ctx, timeout, keys...).Result()
	if err == redis.Nil {
		return "", uuid.Nil, nil
	}
	if err != nil {
		return "", uuid.Nil, err
	}
	// val[0] = key name, val[1] = value
	qName := stripPrefix(val[0])
	id, err := uuid.Parse(val[1])
	return qName, id, err
}

func (s *Store) QueueLength(ctx context.Context, queue string) (int64, error) {
	return s.client.LLen(ctx, queueKey(queue)).Result()
}

func (s *Store) QueueLengthAll(ctx context.Context) (map[string]int64, error) {
	// Scan for queue keys
	var cursor uint64
	result := make(map[string]int64)
	pattern := "scheduler:queue:*"

	for {
		keys, nextCursor, err := s.client.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			return nil, err
		}
		for _, key := range keys {
			length, err := s.client.LLen(ctx, key).Result()
			if err != nil {
				return nil, err
			}
			result[stripPrefix(key)] = length
		}
		cursor = nextCursor
		if cursor == 0 {
			break
		}
	}
	return result, nil
}

// ============================================================================
// Priority Queue (ZSET)
// Jobs are scored by priority (1=highest, 10=lowest).
// ============================================================================

func (s *Store) EnqueuePriority(ctx context.Context, queue string, jobID uuid.UUID, priority int16) error {
	return s.client.ZAdd(ctx, priorityKey(queue), redis.Z{
		Score:  float64(priority),
		Member: jobID.String(),
	}).Err()
}

func (s *Store) DequeuePriority(ctx context.Context, queue string) (uuid.UUID, error) {
	// Get the lowest-scored (highest priority) member
	vals, err := s.client.ZPopMin(ctx, priorityKey(queue), 1).Result()
	if err != nil {
		return uuid.Nil, err
	}
	if len(vals) == 0 {
		return uuid.Nil, nil
	}
	return uuid.Parse(vals[0].Member.(string))
}

// ============================================================================
// Delayed Jobs (ZSET with timestamp scores)
// ============================================================================

func (s *Store) ScheduleDelayed(ctx context.Context, jobID uuid.UUID, executeAt time.Time) error {
	return s.client.ZAdd(ctx, delayedKey(), redis.Z{
		Score:  float64(executeAt.UnixNano()),
		Member: jobID.String(),
	}).Err()
}

// PromoteDelayedJobs moves jobs whose scheduled time has passed to the active queue.
// Returns the list of promoted job IDs and their target queues.
func (s *Store) PromoteDelayedJobs(ctx context.Context, batchSize int) ([]DelayedJob, error) {
	now := time.Now().UnixNano()

	// Fetch ready delayed jobs
	vals, err := s.client.ZRangeByScore(ctx, delayedKey(), &redis.ZRangeBy{
		Min:   "-inf",
		Max:   strconv.FormatInt(now, 10),
		Count: int64(batchSize),
	}).Result()
	if err != nil {
		return nil, err
	}

	if len(vals) == 0 {
		return nil, nil
	}

	var promoted []DelayedJob
	pipe := s.client.Pipeline()

	for _, val := range vals {
		jobID, err := uuid.Parse(val)
		if err != nil {
			continue
		}
		pipe.ZRem(ctx, delayedKey(), val)
		promoted = append(promoted, DelayedJob{JobID: jobID})
	}

	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	return promoted, nil
}

type DelayedJob struct {
	JobID uuid.UUID
}

// ============================================================================
// Job Metadata Cache (HASH)
// Hot data for quick lookups without hitting PostgreSQL.
// ============================================================================

func (s *Store) CacheJobMetadata(ctx context.Context, jobID uuid.UUID, queue string, status string, priority int16) error {
	key := jobMetaKey(jobID)
	return s.client.HSet(ctx, key, map[string]interface{}{
		"queue":    queue,
		"status":   status,
		"priority": priority,
		"cached":   time.Now().UnixNano(),
	}).Err()
}

func (s *Store) InvalidateJobMetadata(ctx context.Context, jobID uuid.UUID) error {
	return s.client.Del(ctx, jobMetaKey(jobID)).Err()
}

// ============================================================================
// Processing Tracking (ZSET)
// Track jobs currently being processed. Score = lease expiry (unix nano).
// This allows quick identification of expired leases.
// ============================================================================

func (s *Store) TrackProcessing(ctx context.Context, jobID uuid.UUID, leaseExpiry time.Time) error {
	return s.client.ZAdd(ctx, processingKey(), redis.Z{
		Score:  float64(leaseExpiry.UnixNano()),
		Member: jobID.String(),
	}).Err()
}

func (s *Store) UntrackProcessing(ctx context.Context, jobID uuid.UUID) error {
	return s.client.ZRem(ctx, processingKey(), jobID.String()).Err()
}

// GetExpiredProcessing returns job IDs whose leases have expired.
func (s *Store) GetExpiredProcessing(ctx context.Context) ([]uuid.UUID, error) {
	now := time.Now().UnixNano()
	vals, err := s.client.ZRangeByScore(ctx, processingKey(), &redis.ZRangeBy{
		Min: "-inf",
		Max: strconv.FormatInt(now, 10),
	}).Result()
	if err != nil {
		return nil, err
	}

	var ids []uuid.UUID
	for _, val := range vals {
		id, err := uuid.Parse(val)
		if err != nil {
			continue
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// ============================================================================
// Worker State Cache (HASH)
// ============================================================================

func (s *Store) CacheWorkerState(ctx context.Context, workerID, host string, port, capacity, load int) error {
	key := workerKey(workerID)
	return s.client.HSet(ctx, key, map[string]interface{}{
		"host":       host,
		"port":       port,
		"capacity":   capacity,
		"load":       load,
		"updated_at": time.Now().UnixNano(),
	}).Err()
}

func (s *Store) GetWorkerLoad(ctx context.Context, workerID string) (int, error) {
	val, err := s.client.HGet(ctx, workerKey(workerID), "load").Result()
	if err == redis.Nil {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(val)
}

func (s *Store) InvalidateWorkerState(ctx context.Context, workerID string) error {
	return s.client.Del(ctx, workerKey(workerID)).Err()
}

// ============================================================================
// Active Jobs per Worker (SET)
// ============================================================================

func (s *Store) TrackWorkerJob(ctx context.Context, workerID string, jobID uuid.UUID) error {
	return s.client.SAdd(ctx, workerActiveKey(workerID), jobID.String()).Err()
}

func (s *Store) UntrackWorkerJob(ctx context.Context, workerID string, jobID uuid.UUID) error {
	return s.client.SRem(ctx, workerActiveKey(workerID), jobID.String()).Err()
}

func (s *Store) GetWorkerActiveJobs(ctx context.Context, workerID string) ([]uuid.UUID, error) {
	vals, err := s.client.SMembers(ctx, workerActiveKey(workerID)).Result()
	if err != nil {
		return nil, err
	}
	ids := make([]uuid.UUID, 0, len(vals))
	for _, v := range vals {
		id, err := uuid.Parse(v)
		if err != nil {
			continue
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// ============================================================================
// Distributed Lock (with automatic expiration)
// Used for scheduler leader election and other coordination.
// ============================================================================

type Lock struct {
	client   *redis.Client
	key      string
	value    string
	acquired bool
}

// AcquireLock attempts to acquire a distributed lock with NX + PX.
// Returns the lock handle if acquired, nil otherwise.
func (s *Store) AcquireLock(ctx context.Context, name string, ttl time.Duration) (*Lock, error) {
	key := lockKey(name)
	value := uuid.New().String()

	ok, err := s.client.SetNX(ctx, key, value, ttl).Result()
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	return &Lock{client: s.client, key: key, value: value, acquired: true}, nil
}

func (l *Lock) Release(ctx context.Context) error {
	if !l.acquired {
		return nil
	}
	// Lua script for atomic check-and-delete
	script := redis.NewScript(`
		if redis.call("get", KEYS[1]) == ARGV[1] then
			return redis.call("del", KEYS[1])
		end
		return 0
	`)
	_, err := script.Run(ctx, l.client, []string{l.key}, l.value).Result()
	l.acquired = false
	return err
}

func (l *Lock) Renew(ctx context.Context, ttl time.Duration) error {
	if !l.acquired {
		return fmt.Errorf("lock not acquired")
	}
	script := redis.NewScript(`
		if redis.call("get", KEYS[1]) == ARGV[1] then
			return redis.call("pexpire", KEYS[1], ARGV[2])
		end
		return 0
	`)
	result, err := script.Run(ctx, l.client, []string{l.key}, l.value, ttl.Milliseconds()).Int64()
	if err != nil {
		return err
	}
	if result == 0 {
		l.acquired = false
		return fmt.Errorf("lock expired before renewal")
	}
	return nil
}

// ============================================================================
// Key Helpers
// ============================================================================

func queueKey(queue string) string {
	return fmt.Sprintf("scheduler:queue:%s", queue)
}

func priorityKey(queue string) string {
	return fmt.Sprintf("scheduler:priority:%s", queue)
}

func delayedKey() string {
	return "scheduler:delayed"
}

func processingKey() string {
	return "scheduler:processing"
}

func jobMetaKey(jobID uuid.UUID) string {
	return fmt.Sprintf("scheduler:jobs:%s", jobID.String())
}

func workerKey(workerID string) string {
	return fmt.Sprintf("scheduler:workers:%s", workerID)
}

func workerActiveKey(workerID string) string {
	return fmt.Sprintf("scheduler:worker:active:%s", workerID)
}

func lockKey(name string) string {
	return fmt.Sprintf("scheduler:lock:%s", name)
}

func stripPrefix(key string) string {
	prefix := "scheduler:queue:"
	if len(key) > len(prefix) && key[:len(prefix)] == prefix {
		return key[len(prefix):]
	}
	return key
}
