package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// RedisStore is a Redis-backed Store implementation with batched coordination operations.
type RedisStore struct {
	client         *redis.Client
	prefix         string
	defaultVersion int
	partitions     int
}

// RedisConfig configures the Redis-backed store.
type RedisConfig struct {
	Prefix          string
	Partitions      int
	ActiveVersion   int
	DrainingVersion []QueueVersionConfig
}

// QueueVersionConfig describes a versioned queue layout and its partition count.
type QueueVersionConfig struct {
	Version    int
	Partitions int
	Status     string
}

// QueueTopology describes the active and draining versions for a logical queue.
type QueueTopology struct {
	Active   QueueVersionConfig
	Draining []QueueVersionConfig
}

// DrainingVersionNumbers returns the draining queue versions in ascending order.
func (q QueueTopology) DrainingVersionNumbers() []int {
	out := make([]int, 0, len(q.Draining))
	for _, version := range q.Draining {
		out = append(out, version.Version)
	}
	sort.Ints(out)
	return out
}

var promoteDueJobsScript = redis.NewScript(`
local source = KEYS[1]
local ready = KEYS[2]
local jobPrefix = ARGV[1]
local readyScore = tonumber(ARGV[2])
local maxScore = ARGV[3]
local limit = tonumber(ARGV[4])
local updatedAt = ARGV[5]

local ids = redis.call("ZRANGEBYSCORE", source, "-inf", maxScore, "LIMIT", 0, limit)
local moved = 0
for _, id in ipairs(ids) do
  if redis.call("ZREM", source, id) == 1 then
    redis.call("ZADD", ready, readyScore, id)
    redis.call("HSET", jobPrefix .. id, "state", "ready", "updated_at", updatedAt)
    moved = moved + 1
  end
end
return moved
`)

var leaseJobsScript = redis.NewScript(`
local ready = KEYS[1]
local leased = KEYS[2]
local jobPrefix = ARGV[1]
local workerID = ARGV[2]
local leaseIDPrefix = ARGV[3]
local leaseExpiryScore = tonumber(ARGV[4])
local leaseExpiryTime = ARGV[5]
local updatedAt = ARGV[6]
local limit = tonumber(ARGV[7])

local ids = redis.call("ZRANGE", ready, 0, limit - 1)
local leasedIDs = {}
for _, id in ipairs(ids) do
  if redis.call("ZREM", ready, id) == 1 then
    local jobKey = jobPrefix .. id
    local attempts = tonumber(redis.call("HGET", jobKey, "attempts") or "0") + 1
    local leaseID = leaseIDPrefix .. id
    redis.call("ZADD", leased, leaseExpiryScore, id)
    redis.call("HSET", jobKey,
      "state", "leased",
      "attempts", attempts,
      "lease_owner", workerID,
      "lease_id", leaseID,
      "lease_expires_at", leaseExpiryTime,
      "updated_at", updatedAt)
    table.insert(leasedIDs, id)
  end
end
return leasedIDs
`)

var recoverExpiredLeasesScript = redis.NewScript(`
local leased = KEYS[1]
local ready = KEYS[2]
local jobPrefix = ARGV[1]
local readyScore = tonumber(ARGV[2])
local maxScore = ARGV[3]
local limit = tonumber(ARGV[4])
local updatedAt = ARGV[5]

local ids = redis.call("ZRANGEBYSCORE", leased, "-inf", maxScore, "LIMIT", 0, limit)
local recovered = 0
for _, id in ipairs(ids) do
  if redis.call("ZREM", leased, id) == 1 then
    redis.call("ZADD", ready, readyScore, id)
    redis.call("HSET", jobPrefix .. id,
      "state", "ready",
      "lease_owner", "",
      "lease_id", "",
      "lease_expires_at", "",
      "updated_at", updatedAt)
    recovered = recovered + 1
  end
end
return recovered
`)

// NewRedisStore creates a Redis store with a default single-version topology.
func NewRedisStore(client *redis.Client, prefix string) *RedisStore {
	return NewRedisStoreWithConfig(client, RedisConfig{Prefix: prefix, Partitions: 1, ActiveVersion: 1})
}

// NewRedisStoreWithConfig creates a Redis store with explicit topology defaults.
func NewRedisStoreWithConfig(client *redis.Client, cfg RedisConfig) *RedisStore {
	if cfg.Prefix == "" {
		cfg.Prefix = "scheduler"
	}
	if cfg.Partitions <= 0 {
		cfg.Partitions = 1
	}
	if cfg.ActiveVersion <= 0 {
		cfg.ActiveVersion = 1
	}
	return &RedisStore{
		client:         client,
		prefix:         cfg.Prefix,
		partitions:     cfg.Partitions,
		defaultVersion: cfg.ActiveVersion,
	}
}

// ConfigureQueue writes queue topology metadata for a logical queue.
func (s *RedisStore) ConfigureQueue(ctx context.Context, queue string, active QueueVersionConfig, draining []QueueVersionConfig) error {
	if active.Version <= 0 {
		return errors.New("active version must be > 0")
	}
	if active.Partitions <= 0 {
		return errors.New("active partitions must be > 0")
	}
	active.Status = "active"
	pipe := s.client.TxPipeline()
	pipe.HSet(ctx, s.queueMetaKey(queue), map[string]any{
		"active_version": active.Version,
	})
	pipe.Del(ctx, s.queueDrainingKey(queue))
	for _, version := range append([]QueueVersionConfig{active}, draining...) {
		status := version.Status
		if status == "" {
			status = "draining"
		}
		if version.Version == active.Version {
			status = "active"
		}
		pipe.HSet(ctx, s.queueVersionKey(queue, version.Version), map[string]any{
			"version":    version.Version,
			"partitions": version.Partitions,
			"status":     status,
		})
		if version.Version != active.Version {
			pipe.SAdd(ctx, s.queueDrainingKey(queue), version.Version)
		}
	}
	_, err := pipe.Exec(ctx)
	return err
}

// QueueTopology returns the active and draining topology for a logical queue.
func (s *RedisStore) QueueTopology(ctx context.Context, queue string) (QueueTopology, error) {
	return s.ensureQueueTopology(ctx, queue)
}

// PromoteQueueVersion activates a new queue version and marks the previous active version as draining.
func (s *RedisStore) PromoteQueueVersion(ctx context.Context, queue string, nextVersion QueueVersionConfig) (QueueTopology, error) {
	current, err := s.ensureQueueTopology(ctx, queue)
	if err != nil {
		return QueueTopology{}, err
	}
	if nextVersion.Version <= current.Active.Version {
		return QueueTopology{}, errors.New("next version must be greater than current active version")
	}
	if nextVersion.Partitions <= 0 {
		return QueueTopology{}, errors.New("next version partitions must be > 0")
	}
	draining := append([]QueueVersionConfig{current.Active}, current.Draining...)
	if err := s.ConfigureQueue(ctx, queue, QueueVersionConfig{
		Version:    nextVersion.Version,
		Partitions: nextVersion.Partitions,
		Status:     "active",
	}, draining); err != nil {
		return QueueTopology{}, err
	}
	return s.ensureQueueTopology(ctx, queue)
}

// CompleteDrainingVersion removes a drained queue version from queue topology metadata.
func (s *RedisStore) CompleteDrainingVersion(ctx context.Context, queue string, version int) (QueueTopology, error) {
	topology, err := s.ensureQueueTopology(ctx, queue)
	if err != nil {
		return QueueTopology{}, err
	}
	draining := make([]QueueVersionConfig, 0, len(topology.Draining))
	found := false
	for _, candidate := range topology.Draining {
		if candidate.Version == version {
			found = true
			continue
		}
		draining = append(draining, candidate)
	}
	if !found {
		return QueueTopology{}, errors.New("draining version not found")
	}
	if err := s.ConfigureQueue(ctx, queue, topology.Active, draining); err != nil {
		return QueueTopology{}, err
	}
	pipe := s.client.TxPipeline()
	pipe.Del(ctx, s.queueVersionKey(queue, version))
	pipe.SRem(ctx, s.queueDrainingKey(queue), version)
	if _, err := pipe.Exec(ctx); err != nil {
		return QueueTopology{}, err
	}
	return s.ensureQueueTopology(ctx, queue)
}

// Enqueue stores a new job in Redis using the active queue topology.
func (s *RedisStore) Enqueue(ctx context.Context, job *Job) error {
	topology, err := s.ensureQueueTopology(ctx, job.Queue)
	if err != nil {
		return err
	}
	job.QueueVersion = topology.Active.Version
	job.Partition = s.partitionFor(job.ID, topology.Active.Partitions)
	data, err := marshalJob(job)
	if err != nil {
		return err
	}
	pipe := s.client.TxPipeline()
	idKey := s.jobKey(job.ID)
	pipe.HSetNX(ctx, idKey, "id", job.ID)
	pipe.HSet(ctx, idKey, data)
	if job.IdempotencyKey != "" {
		pipe.SetNX(ctx, s.idempotencyKey(job.IdempotencyKey), job.ID, 0)
	}
	if job.State == JobStateReady {
		pipe.ZAdd(ctx, s.readyKey(job.Queue, job.QueueVersion, job.Partition), redis.Z{Score: score(job.RunAt), Member: job.ID})
	} else if job.State == JobStateRetryWait {
		pipe.ZAdd(ctx, s.retryKey(job.Queue, job.QueueVersion, job.Partition), redis.Z{Score: score(job.RunAt), Member: job.ID})
	} else {
		pipe.ZAdd(ctx, s.scheduledKey(job.Queue, job.QueueVersion, job.Partition), redis.Z{Score: score(job.RunAt), Member: job.ID})
	}
	_, err = pipe.Exec(ctx)
	if err != nil {
		if errors.Is(err, redis.TxFailedErr) {
			return ErrDuplicateJobID
		}
		return err
	}
	return nil
}

// PromoteDueJobs moves due jobs from scheduled or retry_wait to ready across queue versions.
func (s *RedisStore) PromoteDueJobs(ctx context.Context, queues []string, now time.Time, limit int) (int, error) {
	moved := 0
	for _, queue := range queues {
		topology, err := s.ensureQueueTopology(ctx, queue)
		if err != nil {
			return moved, err
		}
		for _, version := range topology.allVersions() {
			for partition := 0; partition < version.Partitions; partition++ {
				for _, sourceKey := range []string{
					s.scheduledKey(queue, version.Version, partition),
					s.retryKey(queue, version.Version, partition),
				} {
					if limit-moved <= 0 {
						break
					}
					count, err := promoteDueJobsScript.Run(ctx, s.client,
						[]string{sourceKey, s.readyKey(queue, version.Version, partition)},
						s.jobPrefix(),
						score(now),
						strconv.FormatFloat(score(now), 'f', -1, 64),
						limit-moved,
						formatTime(now),
					).Int()
					if err != nil {
						return moved, err
					}
					moved += count
					if moved >= limit {
						break
					}
				}
				if moved >= limit {
					break
				}
			}
		}
		if moved >= limit {
			break
		}
	}
	return moved, nil
}

// LeaseJobs leases ready jobs from Redis across active and draining queue versions.
func (s *RedisStore) LeaseJobs(ctx context.Context, queues []string, workerID string, now time.Time, limit int, leaseDuration time.Duration) ([]*Lease, error) {
	var leases []*Lease
	for _, queue := range queues {
		topology, err := s.ensureQueueTopology(ctx, queue)
		if err != nil {
			return nil, err
		}
		for _, version := range topology.allVersions() {
			for partition := 0; partition < version.Partitions; partition++ {
				if len(leases) >= limit {
					break
				}
				remaining := limit - len(leases)
				ids, err := leaseJobsScript.Run(ctx, s.client,
					[]string{
						s.readyKey(queue, version.Version, partition),
						s.leasedKey(queue, version.Version, partition),
					},
					s.jobPrefix(),
					workerID,
					makeLeasePrefix(workerID, now),
					score(now.Add(leaseDuration)),
					formatTime(now.Add(leaseDuration)),
					formatTime(now),
					remaining,
				).StringSlice()
				if err != nil {
					return nil, err
				}
				if len(ids) == 0 {
					continue
				}
				jobs, err := s.loadJobs(ctx, ids)
				if err != nil {
					return nil, err
				}
				for _, job := range jobs {
					leases = append(leases, &Lease{
						Job:            job,
						LeaseID:        jobLeaseID(workerID, job.ID, now),
						LeaseOwner:     workerID,
						LeaseExpiresAt: now.Add(leaseDuration),
					})
				}
			}
		}
	}
	return leases, nil
}

// RenewLease renews a single lease by delegating to RenewLeases.
func (s *RedisStore) RenewLease(ctx context.Context, jobID, leaseID string, now time.Time, leaseDuration time.Duration) error {
	return s.RenewLeases(ctx, []LeaseRenewal{{JobID: jobID, LeaseID: leaseID}}, now, leaseDuration)
}

// RenewLeases renews multiple active leases in Redis.
func (s *RedisStore) RenewLeases(ctx context.Context, renewals []LeaseRenewal, now time.Time, leaseDuration time.Duration) error {
	if len(renewals) == 0 {
		return nil
	}
	pipe := s.client.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, 0, len(renewals))
	for _, renewal := range renewals {
		cmds = append(cmds, pipe.HGetAll(ctx, s.jobKey(renewal.JobID)))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return err
	}
	update := s.client.TxPipeline()
	expiresAt := now.Add(leaseDuration)
	for i, renewal := range renewals {
		values, err := cmds[i].Result()
		if err != nil {
			return err
		}
		if len(values) == 0 {
			return ErrJobNotFound
		}
		job, err := unmarshalJob(values)
		if err != nil {
			return err
		}
		if job.State != JobStateLeased || values["lease_id"] != renewal.LeaseID {
			return ErrLeaseConflict
		}
		update.ZAdd(ctx, s.leasedKey(job.Queue, job.QueueVersion, job.Partition), redis.Z{Score: score(expiresAt), Member: job.ID})
		update.HSet(ctx, s.jobKey(job.ID), map[string]any{
			"lease_expires_at": formatTime(expiresAt),
			"updated_at":       formatTime(now),
		})
	}
	_, err := update.Exec(ctx)
	return err
}

// Ack marks a single leased job as successful by delegating to CompleteLeases.
func (s *RedisStore) Ack(ctx context.Context, jobID, leaseID string, now time.Time) error {
	return s.CompleteLeases(ctx, []LeaseCompletion{{JobID: jobID, LeaseID: leaseID, FinishedAt: now}})
}

// CompleteLeases applies the final outcomes for multiple leased jobs in Redis.
func (s *RedisStore) CompleteLeases(ctx context.Context, completions []LeaseCompletion) error {
	if len(completions) == 0 {
		return nil
	}
	readPipe := s.client.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, 0, len(completions))
	for _, completion := range completions {
		cmds = append(cmds, readPipe.HGetAll(ctx, s.jobKey(completion.JobID)))
	}
	if _, err := readPipe.Exec(ctx); err != nil {
		return err
	}
	writePipe := s.client.TxPipeline()
	for i, completion := range completions {
		values, err := cmds[i].Result()
		if err != nil {
			return err
		}
		if len(values) == 0 {
			return ErrJobNotFound
		}
		job, err := unmarshalJob(values)
		if err != nil {
			return err
		}
		if job.State != JobStateLeased || values["lease_id"] != completion.LeaseID {
			return ErrLeaseConflict
		}
		writePipe.ZRem(ctx, s.leasedKey(job.Queue, job.QueueVersion, job.Partition), job.ID)
		fields := map[string]any{
			"lease_owner":      "",
			"lease_id":         "",
			"lease_expires_at": "",
			"last_error":       completion.Failure,
			"last_finished_at": formatTime(completion.FinishedAt),
			"updated_at":       formatTime(completion.FinishedAt),
		}
		switch {
		case completion.Failure == "":
			fields["state"] = string(JobStateSucceeded)
		case completion.Dead:
			fields["state"] = string(JobStateDead)
		default:
			fields["state"] = string(JobStateRetryWait)
			fields["run_at"] = formatTime(completion.RetryAt)
			writePipe.ZAdd(ctx, s.retryKey(job.Queue, job.QueueVersion, job.Partition), redis.Z{Score: score(completion.RetryAt), Member: job.ID})
		}
		writePipe.HSet(ctx, s.jobKey(job.ID), fields)
	}
	_, err := writePipe.Exec(ctx)
	return err
}

// Fail marks a single leased job as failed by delegating to CompleteLeases.
func (s *RedisStore) Fail(ctx context.Context, jobID, leaseID string, now, retryAt time.Time, failure string, dead bool) error {
	return s.CompleteLeases(ctx, []LeaseCompletion{{
		JobID:      jobID,
		LeaseID:    leaseID,
		FinishedAt: now,
		RetryAt:    retryAt,
		Failure:    failure,
		Dead:       dead,
	}})
}

// RecoverExpiredLeases returns expired leases back to the ready state across queue versions.
func (s *RedisStore) RecoverExpiredLeases(ctx context.Context, queues []string, now time.Time, limit int) (int, error) {
	recovered := 0
	for _, queue := range queues {
		topology, err := s.ensureQueueTopology(ctx, queue)
		if err != nil {
			return recovered, err
		}
		for _, version := range topology.allVersions() {
			for partition := 0; partition < version.Partitions; partition++ {
				if limit-recovered <= 0 {
					break
				}
				count, err := recoverExpiredLeasesScript.Run(ctx, s.client,
					[]string{
						s.leasedKey(queue, version.Version, partition),
						s.readyKey(queue, version.Version, partition),
					},
					s.jobPrefix(),
					score(now),
					strconv.FormatFloat(score(now), 'f', -1, 64),
					limit-recovered,
					formatTime(now),
				).Int()
				if err != nil {
					return recovered, err
				}
				recovered += count
				if recovered >= limit {
					break
				}
			}
		}
	}
	return recovered, nil
}

// Stats returns queue-level job counts grouped by state across queue versions.
func (s *RedisStore) Stats(ctx context.Context, queues []string) ([]Stats, error) {
	out := make([]Stats, 0, len(queues))
	for _, queue := range queues {
		topology, err := s.ensureQueueTopology(ctx, queue)
		if err != nil {
			return nil, err
		}
		var scheduled, ready, leased, retryWait int64
		for _, version := range topology.allVersions() {
			for partition := 0; partition < version.Partitions; partition++ {
				value, err := s.client.ZCard(ctx, s.scheduledKey(queue, version.Version, partition)).Result()
				if err != nil {
					return nil, err
				}
				scheduled += value
				value, err = s.client.ZCard(ctx, s.readyKey(queue, version.Version, partition)).Result()
				if err != nil {
					return nil, err
				}
				ready += value
				value, err = s.client.ZCard(ctx, s.leasedKey(queue, version.Version, partition)).Result()
				if err != nil {
					return nil, err
				}
				leased += value
				value, err = s.client.ZCard(ctx, s.retryKey(queue, version.Version, partition)).Result()
				if err != nil {
					return nil, err
				}
				retryWait += value
			}
		}
		out = append(out, Stats{
			Queue:     queue,
			Scheduled: scheduled,
			Ready:     ready,
			Leased:    leased,
			RetryWait: retryWait,
		})
	}
	return out, nil
}

func (s *RedisStore) loadJob(ctx context.Context, jobID string) (*Job, error) {
	values, err := s.client.HGetAll(ctx, s.jobKey(jobID)).Result()
	if err != nil {
		return nil, err
	}
	if len(values) == 0 {
		return nil, ErrJobNotFound
	}
	return unmarshalJob(values)
}

func (s *RedisStore) loadJobs(ctx context.Context, jobIDs []string) ([]*Job, error) {
	pipe := s.client.Pipeline()
	cmds := make([]*redis.MapStringStringCmd, 0, len(jobIDs))
	for _, jobID := range jobIDs {
		cmds = append(cmds, pipe.HGetAll(ctx, s.jobKey(jobID)))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	jobs := make([]*Job, 0, len(jobIDs))
	for _, cmd := range cmds {
		values, err := cmd.Result()
		if err != nil {
			return nil, err
		}
		if len(values) == 0 {
			return nil, ErrJobNotFound
		}
		job, err := unmarshalJob(values)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, nil
}

func (s *RedisStore) ensureQueueTopology(ctx context.Context, queue string) (QueueTopology, error) {
	meta, err := s.client.HGetAll(ctx, s.queueMetaKey(queue)).Result()
	if err != nil {
		return QueueTopology{}, err
	}
	if len(meta) == 0 {
		topology := QueueTopology{
			Active: QueueVersionConfig{
				Version:    s.defaultVersion,
				Partitions: s.partitions,
				Status:     "active",
			},
		}
		if err := s.ConfigureQueue(ctx, queue, topology.Active, nil); err != nil {
			return QueueTopology{}, err
		}
		return topology, nil
	}
	activeVersion, _ := strconv.Atoi(meta["active_version"])
	active, err := s.loadQueueVersion(ctx, queue, activeVersion)
	if err != nil {
		return QueueTopology{}, err
	}
	drainingIDs, err := s.client.SMembers(ctx, s.queueDrainingKey(queue)).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return QueueTopology{}, err
	}
	draining := make([]QueueVersionConfig, 0, len(drainingIDs))
	for _, raw := range drainingIDs {
		version, convErr := strconv.Atoi(raw)
		if convErr != nil {
			return QueueTopology{}, convErr
		}
		cfg, cfgErr := s.loadQueueVersion(ctx, queue, version)
		if cfgErr != nil {
			return QueueTopology{}, cfgErr
		}
		draining = append(draining, cfg)
	}
	sort.Slice(draining, func(i, j int) bool {
		return draining[i].Version < draining[j].Version
	})
	return QueueTopology{Active: active, Draining: draining}, nil
}

func (s *RedisStore) loadQueueVersion(ctx context.Context, queue string, version int) (QueueVersionConfig, error) {
	values, err := s.client.HGetAll(ctx, s.queueVersionKey(queue, version)).Result()
	if err != nil {
		return QueueVersionConfig{}, err
	}
	if len(values) == 0 {
		return QueueVersionConfig{}, ErrJobNotFound
	}
	partitions, _ := strconv.Atoi(values["partitions"])
	return QueueVersionConfig{
		Version:    version,
		Partitions: partitions,
		Status:     values["status"],
	}, nil
}

func (q QueueTopology) allVersions() []QueueVersionConfig {
	out := make([]QueueVersionConfig, 0, 1+len(q.Draining))
	out = append(out, q.Active)
	out = append(out, q.Draining...)
	sort.Slice(out, func(i, j int) bool {
		if out[i].Status == out[j].Status {
			return out[i].Version < out[j].Version
		}
		return out[i].Status == "active"
	})
	return out
}

func marshalJob(job *Job) (map[string]any, error) {
	payload, err := json.Marshal(job.Metadata)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"id":               job.ID,
		"queue":            job.Queue,
		"queue_version":    job.QueueVersion,
		"partition":        job.Partition,
		"type":             job.Type,
		"payload":          string(job.Payload),
		"metadata":         string(payload),
		"idempotency_key":  job.IdempotencyKey,
		"state":            string(job.State),
		"run_at":           formatTime(job.RunAt),
		"created_at":       formatTime(job.CreatedAt),
		"updated_at":       formatTime(job.UpdatedAt),
		"timeout":          job.Timeout.String(),
		"attempts":         job.Attempts,
		"max_retries":      job.MaxRetries,
		"last_error":       job.LastError,
		"lease_owner":      job.LeaseOwner,
		"lease_expires_at": formatTime(job.LeaseExpiresAt),
		"last_finished_at": formatTime(job.LastFinishedAt),
	}, nil
}

func unmarshalJob(values map[string]string) (*Job, error) {
	var metadata map[string]string
	if raw := values["metadata"]; raw != "" {
		if err := json.Unmarshal([]byte(raw), &metadata); err != nil {
			return nil, err
		}
	}
	timeout, _ := time.ParseDuration(values["timeout"])
	attempts, _ := strconv.Atoi(values["attempts"])
	maxRetries, _ := strconv.Atoi(values["max_retries"])
	queueVersion, _ := strconv.Atoi(values["queue_version"])
	partition, _ := strconv.Atoi(values["partition"])
	return &Job{
		ID:             values["id"],
		Queue:          values["queue"],
		QueueVersion:   queueVersion,
		Partition:      partition,
		Type:           values["type"],
		Payload:        []byte(values["payload"]),
		Metadata:       metadata,
		IdempotencyKey: values["idempotency_key"],
		State:          JobState(values["state"]),
		RunAt:          parseTime(values["run_at"]),
		CreatedAt:      parseTime(values["created_at"]),
		UpdatedAt:      parseTime(values["updated_at"]),
		Timeout:        timeout,
		Attempts:       attempts,
		MaxRetries:     maxRetries,
		LastError:      values["last_error"],
		LeaseOwner:     values["lease_owner"],
		LeaseExpiresAt: parseTime(values["lease_expires_at"]),
		LastFinishedAt: parseTime(values["last_finished_at"]),
	}, nil
}

func (s *RedisStore) jobKey(id string) string { return fmt.Sprintf("%s:job:%s", s.prefix, id) }
func (s *RedisStore) jobPrefix() string       { return fmt.Sprintf("%s:job:", s.prefix) }
func (s *RedisStore) scheduledKey(q string, version, partition int) string {
	return fmt.Sprintf("%s:queue:%s:v%d:p%d:scheduled", s.prefix, q, version, partition)
}
func (s *RedisStore) readyKey(q string, version, partition int) string {
	return fmt.Sprintf("%s:queue:%s:v%d:p%d:ready", s.prefix, q, version, partition)
}
func (s *RedisStore) leasedKey(q string, version, partition int) string {
	return fmt.Sprintf("%s:queue:%s:v%d:p%d:leased", s.prefix, q, version, partition)
}
func (s *RedisStore) retryKey(q string, version, partition int) string {
	return fmt.Sprintf("%s:queue:%s:v%d:p%d:retry", s.prefix, q, version, partition)
}
func (s *RedisStore) idempotencyKey(k string) string { return fmt.Sprintf("%s:idem:%s", s.prefix, k) }
func (s *RedisStore) queueMetaKey(q string) string {
	return fmt.Sprintf("%s:meta:queue:%s", s.prefix, q)
}
func (s *RedisStore) queueVersionKey(q string, version int) string {
	return fmt.Sprintf("%s:meta:queue:%s:v%d", s.prefix, q, version)
}
func (s *RedisStore) queueDrainingKey(q string) string {
	return fmt.Sprintf("%s:meta:queue:%s:draining", s.prefix, q)
}

func (s *RedisStore) partitionFor(jobID string, partitions int) int {
	if partitions <= 1 {
		return 0
	}
	return int(hashString(jobID) % uint32(partitions))
}

func formatTime(ts time.Time) string {
	if ts.IsZero() {
		return ""
	}
	return ts.UTC().Format(time.RFC3339Nano)
}

func parseTime(raw string) time.Time {
	if raw == "" {
		return time.Time{}
	}
	ts, _ := time.Parse(time.RFC3339Nano, raw)
	return ts.UTC()
}

func score(ts time.Time) float64 {
	return float64(ts.UTC().UnixNano()) / float64(time.Second)
}

func makeLeasePrefix(workerID string, now time.Time) string {
	return strings.Join([]string{workerID, strconv.FormatInt(now.UnixNano(), 10)}, ":") + ":"
}

func jobLeaseID(workerID, jobID string, now time.Time) string {
	return makeLeasePrefix(workerID, now) + jobID
}
