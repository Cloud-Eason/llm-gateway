package admin

import (
	"net/http"
	"runtime"
)

// debugGC runs a garbage collection and returns the heap afterwards. Heap in use read from /metrics includes garbage
// that an idle process has no reason to collect, so it cannot tell a leak from uncollected memory; the load tests read
// it here after a forced collection (DESIGN.md §18.7 scenario 2). A POST, so it needs X-Admin-Actor like any write; it
// changes no state and is not audited.
func (h *handler) debugGC(w http.ResponseWriter, _ *http.Request) {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	writeJSON(w, http.StatusOK, map[string]any{
		"heap_inuse_bytes": ms.HeapInuse,
		"heap_alloc_bytes": ms.HeapAlloc,
		"heap_objects":     ms.HeapObjects,
		"goroutines":       runtime.NumGoroutine(),
		"num_gc":           ms.NumGC,
	})
}
