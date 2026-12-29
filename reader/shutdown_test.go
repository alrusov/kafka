package reader

import (
	"context"
	"testing"
	"time"

	"github.com/alrusov/kafka/v2"
)

func TestShutdownWithFullQueue(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rd := &Reader{ctx: ctx}
	q := make(chan *kafka.Message, 1)
	q <- &kafka.Message{}
	stop := make(chan struct{})
	done := make(chan bool, 1)
	go func() { done <- rd.enqueue(q, &kafka.Message{}, stop) }()
	close(stop)
	select {
	case sent := <-done:
		if sent {
			t.Fatal("message sent to full queue")
		}
	case <-time.After(time.Second):
		t.Fatal("reader blocked on full queue during shutdown")
	}
}

func TestPollTimeout(t *testing.T) {
	for _, timeout := range []time.Duration{0, 5 * time.Second, 100 * time.Millisecond} {
		got := pollTimeout(timeout)
		if got <= 0 || got > 250*time.Millisecond || (timeout > 0 && timeout < got) {
			t.Fatalf("timeout %v: got %v", timeout, got)
		}
	}
}

type drainHandler struct {
	Handler
	drained bool
}

func (h *drainHandler) BeforeConsumerClose() { h.drained = true }

func TestDrainBeforeClose(t *testing.T) {
	h := new(drainHandler)
	rd := &Reader{handler: h}
	rd.finishPolling(func() {
		if !h.drained {
			t.Fatal("closed before pending commits")
		}
	})
}
