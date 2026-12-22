// Package kafka reads consumer-group lag with franz-go's admin client.
package kafka

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Lag is one reading of a consumer group on a topic.
type Lag struct {
	Partitions int32
	// Sum of log-end offsets over the topic's partitions.
	EndSum int64
	// Sum of committed offsets of the group; a partition with no commit
	// counts as committed at its log-start offset, so retention does not
	// show up as lag.
	CommitSum int64
	// Total lag (EndSum - CommitSum, never negative per partition).
	Total int64
	// Per-partition lag, log-end offset and committed offset.
	PerPartition map[int32]int64
	Ends         map[int32]int64
	Commits      map[int32]int64
}

// Reader returns the lag of a group on a topic.
type Reader interface {
	Lag(ctx context.Context, bootstrap []string, topic, group string) (Lag, error)
}

// ClientReader keeps one admin client per bootstrap list.
type ClientReader struct {
	// Extra options for new clients (TLS, SASL).
	Opts []kgo.Opt

	mu      sync.Mutex
	clients map[string]*kadm.Client
}

// NewClientReader returns a reader with no clients yet.
func NewClientReader(opts ...kgo.Opt) *ClientReader {
	return &ClientReader{Opts: opts, clients: map[string]*kadm.Client{}}
}

func (r *ClientReader) admin(bootstrap []string) (*kadm.Client, error) {
	key := append([]string(nil), bootstrap...)
	sort.Strings(key)
	k := strings.Join(key, ",")
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.clients[k]; ok {
		return c, nil
	}
	opts := append([]kgo.Opt{kgo.SeedBrokers(bootstrap...), kgo.RequestTimeoutOverhead(5 * time.Second)}, r.Opts...)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	c := kadm.NewClient(cl)
	r.clients[k] = c
	return c, nil
}

// Close closes every client.
func (r *ClientReader) Close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for k, c := range r.clients {
		c.Close()
		delete(r.clients, k)
	}
}

// ErrTopicNotFound is returned when the topic does not exist.
var ErrTopicNotFound = errors.New("topic not found")

// Lag implements Reader.
func (r *ClientReader) Lag(ctx context.Context, bootstrap []string, topic, group string) (Lag, error) {
	adm, err := r.admin(bootstrap)
	if err != nil {
		return Lag{}, err
	}
	ends, err := adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return Lag{}, fmt.Errorf("end offsets: %w", err)
	}
	if err := ends.Error(); err != nil {
		return Lag{}, fmt.Errorf("end offsets: %w", err)
	}
	topicEnds, ok := ends[topic]
	if !ok || len(topicEnds) == 0 {
		return Lag{}, fmt.Errorf("%w: %s", ErrTopicNotFound, topic)
	}
	starts, err := adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return Lag{}, fmt.Errorf("start offsets: %w", err)
	}
	committed, err := adm.FetchOffsets(ctx, group)
	if err != nil {
		return Lag{}, fmt.Errorf("committed offsets of %s: %w", group, err)
	}
	if err := committed.Error(); err != nil {
		return Lag{}, fmt.Errorf("committed offsets of %s: %w", group, err)
	}

	out := Lag{Partitions: int32(len(topicEnds)), PerPartition: map[int32]int64{},
		Ends: map[int32]int64{}, Commits: map[int32]int64{}}
	for p, end := range topicEnds {
		if end.Err != nil {
			return Lag{}, fmt.Errorf("partition %d: %w", p, end.Err)
		}
		commit := int64(-1)
		if o, ok := committed.Lookup(topic, p); ok && o.Err == nil {
			commit = o.At
		}
		if start, ok := starts.Lookup(topic, p); ok && start.Err == nil && commit < start.Offset {
			commit = start.Offset
		}
		if commit < 0 {
			commit = 0
		}
		lag := end.Offset - commit
		if lag < 0 {
			lag = 0
			commit = end.Offset
		}
		out.EndSum += end.Offset
		out.CommitSum += commit
		out.Total += lag
		out.PerPartition[p] = lag
		out.Ends[p] = end.Offset
		out.Commits[p] = commit
	}
	return out, nil
}
