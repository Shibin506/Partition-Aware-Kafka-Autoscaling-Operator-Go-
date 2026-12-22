package kafka

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Runs against a real broker: KAFKA_BOOTSTRAP=localhost:9092 go test ./internal/kafka
func TestLagAgainstBroker(t *testing.T) {
	bs := os.Getenv("KAFKA_BOOTSTRAP")
	if bs == "" {
		t.Skip("KAFKA_BOOTSTRAP not set")
	}
	seeds := strings.Split(bs, ",")
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	topic := fmt.Sprintf("lagtest-%d", time.Now().UnixNano())
	group := topic + "-group"
	cl, err := kgo.NewClient(kgo.SeedBrokers(seeds...), kgo.DefaultProduceTopic(topic),
		kgo.RecordPartitioner(kgo.RoundRobinPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	if _, err := adm.CreateTopic(ctx, 4, 1, nil, topic); err != nil {
		t.Fatal(err)
	}
	defer adm.DeleteTopics(context.Background(), topic) //nolint:errcheck

	for i := 0; i < 400; i++ {
		cl.Produce(ctx, &kgo.Record{Value: []byte(fmt.Sprint(i))}, nil)
	}
	if err := cl.Flush(ctx); err != nil {
		t.Fatal(err)
	}

	r := NewClientReader()
	defer r.Close()

	// No commits yet: everything is lag. The first request for a new group
	// can fail while the broker creates __consumer_offsets; the controller
	// just tries again at the next poll, and so does this test.
	var lag Lag
	for {
		if lag, err = r.Lag(ctx, seeds, topic, group); err == nil {
			break
		}
		if ctx.Err() != nil {
			t.Fatal(err)
		}
		time.Sleep(500 * time.Millisecond)
	}
	if lag.Partitions != 4 || lag.EndSum != 400 || lag.Total != 400 || lag.CommitSum != 0 {
		t.Fatalf("before commits: %+v", lag)
	}

	// Commit 70 on partition 0 and all 100 on partition 1.
	offs := kadm.Offsets{}
	offs.Add(kadm.Offset{Topic: topic, Partition: 0, At: 70})
	offs.Add(kadm.Offset{Topic: topic, Partition: 1, At: 100})
	if _, err := adm.CommitOffsets(ctx, group, offs); err != nil {
		t.Fatal(err)
	}
	lag, err = r.Lag(ctx, seeds, topic, group)
	if err != nil {
		t.Fatal(err)
	}
	if lag.Total != 230 || lag.CommitSum != 170 || lag.PerPartition[0] != 30 || lag.PerPartition[1] != 0 {
		t.Fatalf("after commits: %+v", lag)
	}

	if _, err := r.Lag(ctx, seeds, "no-such-topic-"+topic, group); err == nil {
		t.Fatal("want error for missing topic")
	}
}
