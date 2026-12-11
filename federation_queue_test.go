/*
 * Copyright © 2018-2024 Musing Studio LLC.
 *
 * This file is part of WriteFreely.
 *
 * WriteFreely is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License, included
 * in the LICENSE file in this source code package.
 */

package writefreely

import (
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func testFederationPost(id string) *PublicPost {
	return &PublicPost{Post: &Post{ID: id}}
}

// drainJobs reads everything currently buffered in the dispatcher queue
// without starting the network-touching worker pool.
func drainJobs(t *testing.T, d *federationDispatcher) []*federationJob {
	t.Helper()
	var out []*federationJob
	for {
		select {
		case j := <-d.jobs:
			out = append(out, j)
		default:
			return out
		}
	}
}

func TestFederationQueueCoalescesSamePost(t *testing.T) {
	d := newFederationDispatcher()
	p := testFederationPost("abc123")

	// Two Creates for the same post must collapse into a single delivery.
	d.enqueue(&federationJob{post: p, action: federatedActionCreate})
	d.enqueue(&federationJob{post: p, action: federatedActionCreate})

	// An Update before delivery replaces the pending Create payload.
	d.enqueue(&federationJob{post: p, action: federatedActionUpdate})

	jobs := drainJobs(t, d)
	if len(jobs) != 1 {
		t.Fatalf("expected 1 queued delivery, got %d", len(jobs))
	}
	if jobs[0].action != federatedActionUpdate {
		t.Fatalf("expected coalesced action %q, got %q", federatedActionUpdate, jobs[0].action)
	}

	d.mu.Lock()
	_, stillPending := d.pending[p.ID]
	d.mu.Unlock()
	if !stillPending {
		t.Fatal("job should remain marked pending until a worker runs it")
	}
}

func TestFederationQueueKeepsDistinctPosts(t *testing.T) {
	d := newFederationDispatcher()
	d.enqueue(&federationJob{post: testFederationPost("post-a"), action: federatedActionCreate})
	d.enqueue(&federationJob{post: testFederationPost("post-b"), action: federatedActionCreate})

	if jobs := drainJobs(t, d); len(jobs) != 2 {
		t.Fatalf("expected 2 queued deliveries for distinct posts, got %d", len(jobs))
	}
}

func TestFederationQueueDeleteWins(t *testing.T) {
	d := newFederationDispatcher()
	p := testFederationPost("delme")

	d.enqueue(&federationJob{post: p, action: federatedActionCreate})
	d.enqueue(&federationJob{post: p, action: federatedActionDelete})

	jobs := drainJobs(t, d)
	if len(jobs) != 1 {
		t.Fatalf("expected 1 queued delivery, got %d", len(jobs))
	}
	if jobs[0].action != federatedActionDelete {
		t.Fatalf("expected Delete to supersede Create, got %q", jobs[0].action)
	}

	// Any later Create/Update for an already-deleted pending post is ignored.
	d.enqueue(&federationJob{post: p, action: federatedActionUpdate})
	d.enqueue(&federationJob{post: p, action: federatedActionCreate})
	if jobs := drainJobs(t, d); len(jobs) != 0 {
		t.Fatalf("expected pending Delete to suppress later actions, got %d jobs", len(jobs))
	}
}

func TestFederationQueueEnqueueNeverBlocks(t *testing.T) {
	// Use a tiny buffer so the overflow path is reached deterministically.
	d := &federationDispatcher{
		jobs:    make(chan *federationJob, 2),
		pending: make(map[string]*federationJob),
	}
	var immediate int64
	d.deliver = func(j federationJob) {
		atomic.AddInt64(&immediate, 1)
	}

	started := time.Now()
	for i := 0; i < 100; i++ {
		// Each enqueue must return promptly even once the buffer is full;
		// overflow jobs are handed to an independent delivery goroutine.
		done := make(chan struct{})
		go func(n int) {
			d.enqueue(&federationJob{
				post:   testFederationPost("overflow-" + strconv.Itoa(n)),
				action: federatedActionCreate,
			})
			close(done)
		}(i)
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("enqueue blocked despite the queue being full")
		}
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("enqueueing 100 jobs took %s; request path must stay non-blocking", elapsed)
	}

	// Give overflow delivery goroutines a moment to finish, then verify
	// every job either stayed buffered or was delivered: nothing is dropped.
	assertEventually(t, func() bool {
		return int64(len(d.jobs))+atomic.LoadInt64(&immediate) == 100
	}, 2*time.Second)
}

// assertEventually polls cond until it becomes true or the deadline passes.
func assertEventually(t *testing.T, cond func() bool, within time.Duration) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition not met before deadline")
}

func TestMergeFederationJobs(t *testing.T) {
	p := testFederationPost("m1")
	create := &federationJob{post: p, action: federatedActionCreate}
	update := &federationJob{post: p, action: federatedActionUpdate}
	del := &federationJob{post: p, action: federatedActionDelete}

	if got := mergeFederationJobs(create, update); got != update {
		t.Fatal("Update should replace a pending Create")
	}
	if got := mergeFederationJobs(create, del); got != del {
		t.Fatal("Delete should replace a pending Create")
	}
	if got := mergeFederationJobs(del, create); got != del {
		t.Fatal("A pending Delete should suppress a later Create")
	}
	if got := mergeFederationJobs(del, update); got != del {
		t.Fatal("A pending Delete should suppress a later Update")
	}
	if got := mergeFederationJobs(create, &federationJob{post: p, action: federatedActionCreate}); got == create {
		t.Fatal("A repeated Create should still refresh the queued payload rather than be dropped at merge level")
	}
}

func TestQueueFederationIgnoresNil(t *testing.T) {
	// These must simply return instead of panicking.
	queueFederation(nil, testFederationPost("nil-app"), 1, federatedActionCreate)
	queueFederation(&App{}, nil, 1, federatedActionCreate)
}

func TestFederationDispatcherWorkersAndShutdown(t *testing.T) {
	d := newFederationDispatcher()
	var deliveredCount int64
	d.deliver = func(j federationJob) {
		atomic.AddInt64(&deliveredCount, 1)
	}
	d.start()

	const total = 200
	for i := 0; i < total; i++ {
		d.enqueue(&federationJob{
			post:   testFederationPost("worker-" + strconv.Itoa(i)),
			action: federatedActionCreate,
		})
	}

	// shutdown drains the buffered jobs through the worker pool.
	done := make(chan struct{})
	go func() {
		d.shutdown()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not drain queued deliveries in time")
	}

	if got := atomic.LoadInt64(&deliveredCount); got != total {
		t.Fatalf("expected %d deliveries after shutdown, got %d", total, got)
	}

	// A second shutdown must be a no-op rather than panic on close(chan).
	d.shutdown()
}
