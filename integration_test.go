package valkeyqueue

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/queue"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"
)

// TestLiveQueue exercises native backend scripts and cross-client ownership.
func TestLiveQueue(t *testing.T) {
	addr := os.Getenv("VALKEY_ADDR")
	if addr == "" {
		t.Skip("set VALKEY_ADDR for live integration")
	}
	open := func() valkey.Client {
		client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{addr}, Dialer: net.Dialer{Timeout: 3 * time.Second}})
		require.NoError(t, err, "VALKEY_ADDR readiness")
		t.Cleanup(client.Close)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.NoError(t, client.Do(ctx, client.B().Ping().Build()).Error(), "VALKEY_ADDR readiness")
		return client
	}

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	first, second := open(), open()
	t.Run("lifecycle", func(t *testing.T) {
		q, peer := queues(t, first, second)
		input := &queue.Message{ID: "id", QueueName: "jobs", PayloadEncoding: queue.PayloadEncoding(237), Payload: []byte("original"), VisibilityTimeout: time.Minute}
		require.NoError(t, q.Push(ctx, input))
		liveBatchError(t, peer.Push(ctx, &queue.Message{ID: "id", QueueName: "other"}), queue.ErrAlreadyExists)
		input.Payload[0] = 'X'
		delivery := livePop(t, ctx, peer, "jobs")
		require.Equal(t, input.PayloadEncoding, delivery.PayloadEncoding)
		require.Equal(t, []byte("original"), delivery.Payload)
		require.Equal(t, 1, delivery.Attempt)
		require.NoError(t, q.ExtendVisibility(ctx, time.Hour, delivery))
		_, err := q.Pop(ctx, "jobs", 1)
		require.ErrorIs(t, err, queue.ErrEmpty)
		delivery.Payload = []byte("retried")
		delivery.Delay = 30 * time.Millisecond
		require.NoError(t, q.Retry(ctx, delivery))
		delivery = livePop(t, ctx, peer, "jobs")
		require.Equal(t, input.PayloadEncoding, delivery.PayloadEncoding)
		require.Equal(t, 2, delivery.Attempt)
		require.Equal(t, []byte("retried"), delivery.Payload)
		require.NoError(t, q.DeadLetter(ctx, delivery))
		stats, err := peer.Stats(ctx, "jobs")
		require.NoError(t, err)
		require.EqualValues(t, 1, stats.Dead)
		n, err := peer.Redrive(ctx, "jobs", 1)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		delivery = livePop(t, ctx, q, "jobs")
		require.Equal(t, input.PayloadEncoding, delivery.PayloadEncoding)
		require.Equal(t, 1, delivery.Attempt)
		require.NoError(t, peer.Ack(ctx, delivery))
		stats, err = q.Stats(ctx, "jobs")
		require.NoError(t, err)
		require.Equal(t, queue.QueueStats{Name: "jobs"}, stats)
	})
	t.Run("visibility", func(t *testing.T) {
		q, peer := queues(t, first, second)
		require.NoError(t, q.Push(ctx, &queue.Message{ID: "lease", QueueName: "jobs", VisibilityTimeout: 100 * time.Millisecond}))
		old := livePop(t, ctx, q, "jobs")
		require.NoError(t, peer.ExtendVisibility(ctx, time.Hour, old))
		timer := time.NewTimer(150 * time.Millisecond)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		_, err := peer.Pop(ctx, "jobs", 1)
		require.ErrorIs(t, err, queue.ErrEmpty)
		// Shorten the extended lease and wait for real server-time reclamation.
		require.NoError(t, q.ExtendVisibility(ctx, 30*time.Millisecond, old))
		current := livePop(t, ctx, peer, "jobs")
		require.Equal(t, 2, current.Attempt)
		liveBatchError(t, q.Ack(ctx, old), queue.ErrNotFound)
		require.NoError(t, q.Ack(ctx, current))
	})
	t.Run("concurrent-claims", func(t *testing.T) {
		q, peer := queues(t, first, second)
		for i := range 32 {
			require.NoError(t, q.Push(ctx, &queue.Message{ID: fmt.Sprint(i), QueueName: "jobs"}))
		}
		type result struct {
			messages []*queue.Message
			err      error
		}
		results := make(chan result, 8)
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				worker := q
				if i%2 == 1 {
					worker = peer
				}
				var all []*queue.Message
				for {
					messages, err := worker.Pop(ctx, "jobs", 4)
					if err == queue.ErrEmpty {
						results <- result{all, nil}
						return
					}
					if err != nil {
						results <- result{all, err}
						return
					}
					all = append(all, messages...)
				}
			})
		}
		wg.Wait()
		close(results)
		seen := map[string]bool{}
		for r := range results {
			require.NoError(t, r.err)
			for _, msg := range r.messages {
				require.False(t, seen[msg.ID], "duplicate claim")
				seen[msg.ID] = true
			}
			require.NoError(t, peer.Ack(ctx, r.messages...))
		}
		require.Len(t, seen, 32)
	})
	t.Run("capacity", func(t *testing.T) {
		q, peer := queues(t, first, second, WithMaxRetainedMessages(1))
		require.NoError(t, q.Push(ctx, &queue.Message{ID: "one", QueueName: "jobs"}))
		liveBatchError(t, peer.Push(ctx, &queue.Message{ID: "two", QueueName: "jobs"}), ErrCapacityExceeded)
		delivery := livePop(t, ctx, peer, "jobs")
		require.NoError(t, q.DeadLetter(ctx, delivery))
		liveBatchError(t, peer.Push(ctx, &queue.Message{ID: "two", QueueName: "jobs"}), ErrCapacityExceeded)
		n, err := q.Redrive(ctx, "jobs", 1)
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.NoError(t, q.Ack(ctx, livePop(t, ctx, peer, "jobs")))
		require.NoError(t, peer.Push(ctx, &queue.Message{ID: "two", QueueName: "jobs"}))
	})
}

func livePop(t *testing.T, ctx context.Context, q *Queue, name string) *queue.Message {
	t.Helper()
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		messages, err := q.Pop(ctx, name, 1)
		if err == nil {
			require.Len(t, messages, 1)
			return messages[0]
		}
		require.ErrorIs(t, err, queue.ErrEmpty)
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-timer.C:
			t.Fatal("delivery did not become visible")
		}
	}
}

func queues(t *testing.T, first, second valkey.Client, options ...Option) (*Queue, *Queue) {
	t.Helper()
	options = append(options, WithPollingTimeout(0), WithKeyPrefix("hc-queue-test:"+rand.Text()))
	q, peer := New(first, options...), New(second, options...)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var cursor uint64
		for {
			page, err := first.Do(ctx, first.B().Scan().Cursor(cursor).Match(q.keyBase+"*").Count(100).Build()).AsScanEntry()
			require.NoError(t, err)
			for _, key := range page.Elements {
				require.NoError(t, first.Do(ctx, first.B().Del().Key(key).Build()).Error())
			}
			cursor = page.Cursor
			if cursor == 0 {
				break
			}
		}
	})
	return q, peer
}

func liveBatchError(t *testing.T, err, want error) {
	t.Helper()
	var batch *queue.BatchError
	require.ErrorAs(t, err, &batch)
	require.Len(t, batch.Failed, 1)
	require.ErrorIs(t, batch.Failed[0].Err, want)
}
