package app

import (
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"
)

// TestM2BmRender renders a flowchart through the bundled beautiful-mermaid
// and checks the size Electron's SVG has (237.69×462.885).
func TestM2BmRender(t *testing.T) {
	code := "graph TD\n  A[Start] --> B{Is it?}\n  B -->|Yes| C[OK]\n  C --> D[Rethink]\n  D --> B\n  B -->|No| E[End]\n"
	e := m2BmRequest(code, false, nil)
	select {
	case <-e.done:
	case <-time.After(20 * time.Second):
		t.Fatal("render timed out")
	}
	if e.doc == nil {
		t.Fatal("no SVG", m2BmErr)
	}
	if e.doc.w < 237.6 || e.doc.w > 237.7 || e.doc.h < 462.8 || e.doc.h > 462.9 {
		t.Fatalf("size %v×%v", e.doc.w, e.doc.h)
	}
	if d := e.diagram(merColors{}); d == nil {
		t.Fatal("no diagram")
	}
}

type fakeM2BmEngine struct {
	svg     string
	err     error
	broken  bool
	renders atomic.Int32
	closes  atomic.Int32
}

func (f *fakeM2BmEngine) render(string, bool) (string, error, bool) {
	f.renders.Add(1)
	return f.svg, f.err, f.broken
}

func (f *fakeM2BmEngine) close() {
	f.closes.Add(1)
}

func TestM2BmWorkerUnloadsIdleAndReloads(t *testing.T) {
	const sampleSVG = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 100 50" width="100" height="50"><rect x="0" y="0" width="100" height="50"/></svg>`

	var loads, closes, unloads atomic.Int32
	unloadedCh := make(chan struct{}, 4)
	var nextBroken atomic.Bool

	load := func() (m2BmEngine, error) {
		loads.Add(1)
		eng := &fakeM2BmEngine{svg: sampleSVG}
		if nextBroken.Swap(false) {
			eng.svg = ""
			eng.err = errors.New("boom")
			eng.broken = true
		}
		return &countingM2BmEngine{inner: eng, onClose: func() { closes.Add(1) }}, nil
	}
	afterUnload := func() {
		unloads.Add(1)
		unloadedCh <- struct{}{}
	}

	jobs := make(chan *m2BmEntry, 8)
	done := make(chan struct{})
	go func() {
		defer close(done)
		m2BmRunWorker(jobs, 40*time.Millisecond, load, afterUnload)
	}()
	defer func() {
		close(jobs)
		<-done
	}()

	runJob := func(code string) *m2BmEntry {
		e := &m2BmEntry{code: code, done: make(chan struct{}), ds: map[merColors]*merDiagram{}}
		m2Bm.mu.Lock()
		m2Bm.pending++
		m2Bm.mu.Unlock()
		jobs <- e
		select {
		case <-e.done:
		case <-time.After(5 * time.Second):
			t.Fatal("worker render timed out")
		}
		return e
	}

	// Two immediate renders share one warm engine.
	e1 := runJob("graph TD\nA-->B\n")
	e2 := runJob("graph TD\nB-->C\n")
	if e1.doc == nil || e2.doc == nil {
		t.Fatalf("expected parsed SVG docs, got e1=%v e2=%v", e1.doc, e2.doc)
	}
	if got := loads.Load(); got != 1 {
		t.Fatalf("loads during burst = %d, want 1", got)
	}

	// Once idle past the timeout, the engine closes and triggers afterUnload.
	select {
	case <-unloadedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for idle unload")
	}
	if got := closes.Load(); got != 1 {
		t.Fatalf("closes after idle = %d, want 1", got)
	}
	if got := unloads.Load(); got != 1 {
		t.Fatalf("afterUnload calls = %d, want 1", got)
	}

	// A later render transparently reloads a fresh engine.
	e3 := runJob("graph TD\nC-->D\n")
	if e3.doc == nil {
		t.Fatal("expected parsed SVG doc after reload")
	}
	if got := loads.Load(); got != 2 {
		t.Fatalf("loads after reload = %d, want 2", got)
	}

	// Wait for idle unload, then verify a broken render closes immediately without waiting for idle.
	select {
	case <-unloadedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for second idle unload")
	}
	nextBroken.Store(true)
	e4 := runJob("graph TD\nD-->E\n")
	if e4.doc != nil {
		t.Fatalf("broken render unexpectedly produced doc %v", e4.doc)
	}
	if got := closes.Load(); got != 3 {
		t.Fatalf("closes after broken render = %d, want 3", got)
	}
}

type countingM2BmEngine struct {
	inner   m2BmEngine
	onClose func()
}

func (c *countingM2BmEngine) render(code string, streaming bool) (string, error, bool) {
	return c.inner.render(code, streaming)
}

func (c *countingM2BmEngine) close() {
	c.inner.close()
	if c.onClose != nil {
		c.onClose()
	}
}

func TestM2BmEvictionUnregistersMorphSource(t *testing.T) {
	m2Bm.mu.Lock()
	origCache := m2Bm.cache
	origOrder := m2Bm.order
	m2Bm.cache = map[string]*m2BmEntry{}
	m2Bm.order = nil
	t.Cleanup(func() {
		m2Bm.mu.Lock()
		m2Bm.cache = origCache
		m2Bm.order = origOrder
		m2Bm.mu.Unlock()
	})

	doc := &m2SvgDoc{w: 100, h: 50}
	evictedDiag := &merDiagram{w: 100, h: 50}
	keptDiag := &merDiagram{w: 100, h: 50}
	w5MerRegister(evictedDiag, doc, merColors{})
	w5MerRegister(keptDiag, doc, merColors{})
	t.Cleanup(func() {
		w5MerUnregister(evictedDiag)
		w5MerUnregister(keptDiag)
	})

	for i := range m2BmCacheMax + 1 {
		k := fmt.Sprintf("c\x00evict-%d", i)
		done := make(chan struct{})
		close(done)
		e := &m2BmEntry{done: done, doc: doc, ds: map[merColors]*merDiagram{}}
		if i == 0 {
			e.ds[merColors{}] = evictedDiag
		}
		if i == m2BmCacheMax {
			e.ds[merColors{}] = keptDiag
		}
		m2Bm.cache[k] = e
		m2Bm.order = append(m2Bm.order, k)
	}
	m2BmEvictLocked()
	m2Bm.mu.Unlock()

	if _, ok := w5MerLookup(evictedDiag); ok {
		t.Fatal("evicted diagram remained registered in w5MerReg")
	}
	if _, ok := w5MerLookup(keptDiag); !ok {
		t.Fatal("retained diagram was unexpectedly removed from w5MerReg")
	}
}
