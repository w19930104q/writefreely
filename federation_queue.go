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
	"sync"

	"github.com/writeas/web-core/log"
)

// Federation dispatch tuning. Enqueueing a job is a non-blocking channel
// send (with a safe fallback), so a publish/edit/delete HTTP request never
// waits on remote delivery, even with a large number of followers.
const (
	// federationQueueSize bounds how many pending dispatch jobs are held in
	// memory before the producer falls back to spawning a one-off delivery
	// goroutine.
	federationQueueSize = 10000
	// federationWorkerCount bounds how many remote deliveries happen at the
	// same time. Each delivery may take seconds (slow peer, timeouts), so
	// bounding concurrency keeps a burst of publications manageable.
	federationWorkerCount = 16
)

// Federated action types delivered to follower inboxes.
const (
	federatedActionCreate = "create"
	federatedActionUpdate = "update"
	federatedActionDelete = "delete"
)

// federationJob describes a single pending delivery of one post's state to
// all of its collection's followers.
type federationJob struct {
	app    *App
	post   *PublicPost
	collID int64
	action string
}

// federationDispatcher moves federation work off of request-handling
// goroutines and onto a fixed worker pool.
//
// Pending jobs are also tracked per post so that several operations on the
// same post before it is delivered collapse into one job carrying the
// newest state: re-sending a Create for an already-queued post never produces
// a second delivery, an Update replaces a pending Create, and a Delete
// suppresses every earlier Create/Update for the same post.
type federationDispatcher struct {
	jobs chan *federationJob

	mu      sync.Mutex
	pending map[string]*federationJob

	once sync.Once
	wg   sync.WaitGroup
	stop sync.Once

	// closed reports whether shutdown has closed the jobs channel. When
	// closed, overflow jobs are skipped rather than sent on a closed channel.
	closed bool

	// deliver performs the actual delivery; it is a field so tests can
	// substitute a no-op instead of performing network requests.
	deliver func(federationJob)
}

var (
	federationMu       sync.RWMutex
	federationDispatch *federationDispatcher
)

// newFederationDispatcher builds a dispatcher with a bounded job buffer and
// a fixed worker pool.
func newFederationDispatcher() *federationDispatcher {
	d := &federationDispatcher{
		jobs:    make(chan *federationJob, federationQueueSize),
		pending: make(map[string]*federationJob),
	}
	d.deliver = deliverFederationJob
	return d
}

// startFederationQueue initializes the process-wide dispatcher and launches
// its worker pool. It is safe to call more than once.
func startFederationQueue() {
	federationMu.Lock()
	defer federationMu.Unlock()
	if federationDispatch != nil {
		return
	}
	federationDispatch = newFederationDispatcher()
	federationDispatch.start()
}

// getFederationDispatcher returns the process-wide dispatcher, starting it
// lazily when it has not been initialized yet (for example in tests).
func getFederationDispatcher() *federationDispatcher {
	federationMu.RLock()
	d := federationDispatch
	federationMu.RUnlock()
	if d != nil {
		return d
	}
	startFederationQueue()
	federationMu.RLock()
	d = federationDispatch
	federationMu.RUnlock()
	return d
}

// start launches the worker pool exactly once for this dispatcher.
func (d *federationDispatcher) start() {
	d.once.Do(func() {
		for i := 0; i < federationWorkerCount; i++ {
			d.wg.Add(1)
			go d.worker()
		}
	})
}

// enqueue records a delivery job for a post. When an operation on the same
// post is already waiting to be delivered, the jobs are merged so each post
// is delivered at most once per drain with its newest state. Enqueueing
// never blocks the caller: if the bounded queue is momentarily full, the job
// is delivered in its own goroutine instead.
func (d *federationDispatcher) enqueue(job *federationJob) {
	if job.post == nil || job.action == "" {
		return
	}

	d.mu.Lock()
	if existing, ok := d.pending[job.post.ID]; ok {
		if mergeFederationJobs(existing, job) == existing {
			// The queued action already represents the newest state
			// (for example a pending Delete), so nothing new is queued.
			d.mu.Unlock()
			return
		}
		// Update the already-queued job in place. The same pointer is
		// sitting in the buffered channel and will be read by a worker
		// after this lock is released.
		existing.action = job.action
		existing.post = job.post
		existing.collID = job.collID
		existing.app = job.app
		d.mu.Unlock()
		return
	}
	d.pending[job.post.ID] = job

	select {
	case d.jobs <- job:
		d.mu.Unlock()
	default:
		if d.closed {
			delete(d.pending, job.post.ID)
			d.mu.Unlock()
			log.Error("[federation] Shutting down; dropping post %s delivery", job.post.ID)
			return
		}
		// Queue is saturated; fall back to an independent goroutine so the
		// author's request still returns immediately and delivery is not lost.
		// The pending marker stays owned by this job until run() clears it.
		log.Info("[federation] Dispatch queue full; delivering post %s immediately", job.post.ID)
		go d.run(job)
		d.mu.Unlock()
	}
}

// shutdown stops the worker pool and waits for in-flight deliveries to
// finish. It is safe to call more than once.
func (d *federationDispatcher) shutdown() {
	d.stop.Do(func() {
		d.mu.Lock()
		d.closed = true
		d.mu.Unlock()
		close(d.jobs)
	})
	d.wg.Wait()
}

// shutdownFederationQueue drains the process-wide dispatcher when it is
// running. It is safe to call when federation is disabled.
func shutdownFederationQueue() {
	federationMu.RLock()
	d := federationDispatch
	federationMu.RUnlock()
	if d != nil {
		d.shutdown()
	}
}

// worker consumes queued jobs until the queue channel is closed.
func (d *federationDispatcher) worker() {
	defer d.wg.Done()
	for job := range d.jobs {
		d.run(job)
	}
}

// run delivers one job and clears its pending marker when it still
// represents this delivery.
func (d *federationDispatcher) run(job *federationJob) {
	d.mu.Lock()
	if current, ok := d.pending[job.post.ID]; ok && current == job {
		delete(d.pending, job.post.ID)
	}
	d.mu.Unlock()

	d.deliver(*job)
}

// mergeFederationJobs combines two operations on the same post into the
// action that reflects the post's newest state. It returns the job whose
// payload should be delivered.
func mergeFederationJobs(queued, incoming *federationJob) *federationJob {
	// A pending Delete always wins: the post is gone regardless of any
	// Create/Update that has not been delivered yet.
	if queued.action == federatedActionDelete {
		return queued
	}
	// Any newer operation (including a Delete) carries the newest state.
	return incoming
}

// deliverFederationJob performs the actual HTTP delivery of one post state
// to every follower inbox.
func deliverFederationJob(job federationJob) {
	if job.app == nil || job.post == nil {
		return
	}
	var err error
	switch job.action {
	case federatedActionCreate:
		err = federatePost(job.app, job.post, job.collID, false)
	case federatedActionUpdate:
		err = federatePost(job.app, job.post, job.collID, true)
	case federatedActionDelete:
		err = deleteFederatedPost(job.app, job.post, job.collID)
	default:
		log.Error("[federation] Unknown dispatch action %q for post %s", job.action, job.post.ID)
		return
	}
	if err != nil {
		log.Error("[federation] Failed to %s post %s: %v", job.action, job.post.ID, err)
	}
}

// queueFederation schedules a post Create/Update/Delete for asynchronous
// delivery to all followers. It returns immediately and never performs
// network work on the caller's goroutine.
func queueFederation(app *App, p *PublicPost, collID int64, action string) {
	if app == nil || p == nil {
		return
	}
	getFederationDispatcher().enqueue(&federationJob{
		app:    app,
		post:   p,
		collID: collID,
		action: action,
	})
}
