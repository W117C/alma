//go:build !js

package app

import (
	"runtime"
	"testing"
	"time"
)

type gatedM2BmEngine struct {
	inner      m2BmEngine
	allowClose <-chan struct{}
}

func (g *gatedM2BmEngine) render(code string, streaming bool) (string, error, bool) {
	return g.inner.render(code, streaming)
}

func (g *gatedM2BmEngine) close() {
	if g.allowClose != nil {
		<-g.allowClose
	}
	g.inner.close()
}

// TestM2BmRealVMIdleUnloadReleasesHeap verifies that unloading the idle goja
// Mermaid engine actually releases its live heap (~40+ MiB) and that a later
// render reloads cleanly with identical layout dimensions.
func TestM2BmRealVMIdleUnloadReleasesHeap(t *testing.T) {
	const code = "graph TD\n  A[Start] --> B{Is it?}\n  B -->|Yes| C[OK]\n  C --> D[Rethink]\n  D --> B\n  B -->|No| E[End]\n"

	gate := make(chan struct{})
	gateClosed := false
	closeGate := func() {
		if !gateClosed {
			close(gate)
			gateClosed = true
		}
	}
	defer closeGate()

	unloaded := make(chan struct{}, 4)
	firstLoad := true
	load := func() (m2BmEngine, error) {
		eng, err := m2BmLoad()
		if err != nil {
			return nil, err
		}
		if firstLoad {
			firstLoad = false
			return &gatedM2BmEngine{inner: eng, allowClose: gate}, nil
		}
		return eng, nil
	}
	afterUnload := func() {
		m2BmAfterUnload()
		select {
		case unloaded <- struct{}{}:
		default:
		}
	}

	jobs := make(chan *m2BmEntry, 4)
	done := make(chan struct{})
	go func() {
		defer close(done)
		m2BmRunWorker(jobs, 15*time.Millisecond, load, afterUnload)
	}()
	defer func() {
		closeGate()
		close(jobs)
		<-done
	}()

	run := func(src string) *m2BmEntry {
		e := &m2BmEntry{code: src, done: make(chan struct{}), ds: map[merColors]*merDiagram{}}
		m2Bm.mu.Lock()
		m2Bm.pending++
		m2Bm.mu.Unlock()
		jobs <- e
		select {
		case <-e.done:
		case <-time.After(20 * time.Second):
			t.Fatal("render timed out")
		}
		return e
	}

	e1 := run(code)
	if e1.doc == nil {
		t.Fatal("first render produced no SVG")
	}

	runtime.GC()
	runtime.GC()
	var warm runtime.MemStats
	runtime.ReadMemStats(&warm)

	closeGate()
	select {
	case <-unloaded:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for idle unload")
	}

	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	var freed uint64
	if warm.HeapAlloc > after.HeapAlloc {
		freed = warm.HeapAlloc - after.HeapAlloc
	}
	t.Logf("m2Bm goja VM heap: warm=%.1f MiB, after idle unload=%.1f MiB, freed=%.1f MiB",
		float64(warm.HeapAlloc)/(1<<20), float64(after.HeapAlloc)/(1<<20), float64(freed)/(1<<20))
	if freed < 20<<20 {
		t.Fatalf("expected >= 20 MiB freed after unloading idle goja VM, got %.1f MiB (warm=%.1f MiB, after=%.1f MiB)",
			float64(freed)/(1<<20), float64(warm.HeapAlloc)/(1<<20), float64(after.HeapAlloc)/(1<<20))
	}

	// Render again after unload to confirm transparent reload produces the same diagram.
	e2 := run(code)
	if e2.doc == nil {
		t.Fatal("post-unload render produced no SVG")
	}
	if e2.doc.w != e1.doc.w || e2.doc.h != e1.doc.h {
		t.Fatalf("post-unload size = %v×%v, want %v×%v", e2.doc.w, e2.doc.h, e1.doc.w, e1.doc.h)
	}
}
