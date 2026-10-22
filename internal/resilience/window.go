// Package resilience 提供与业务无关的容错原语：熔断器、退避、重试预算。
// 编排（选目标、换 key、重试、fallback）在 internal/router，设计见 docs/DESIGN.md §14。
package resilience

import "time"

// window 是基于时间的滑动窗口：n 个等长的桶组成环形数组，O(1) 记录，读取时对未过期的桶求和。
// 相比“周期性整体清零”的翻滚窗口，它在边界处平滑淘汰旧数据。不是并发安全的，由调用方加锁。
type window struct {
	bucketDur time.Duration
	buckets   []windowBucket
}

type windowBucket struct {
	epoch  int64 // 桶对应的时间片编号（UnixNano / bucketDur）
	counts [3]int
}

// 计数的种类。
const (
	cTotal = iota
	cFailure
	cSlow
)

func newWindow(size time.Duration, n int) *window {
	if n < 1 {
		n = 1
	}
	if size <= 0 {
		size = 10 * time.Second
	}
	return &window{bucketDur: size / time.Duration(n), buckets: make([]windowBucket, n)}
}

func (w *window) bucket(now time.Time) *windowBucket {
	epoch := now.UnixNano() / int64(w.bucketDur)
	b := &w.buckets[epoch%int64(len(w.buckets))]
	if b.epoch != epoch {
		*b = windowBucket{epoch: epoch}
	}
	return b
}

func (w *window) add(now time.Time, kind, n int) { w.bucket(now).counts[kind] += n }

// sum 返回窗口内（最近 n 个时间片）某一种计数的总和。
func (w *window) sum(now time.Time, kind int) int {
	cur := now.UnixNano() / int64(w.bucketDur)
	total := 0
	for i := range w.buckets {
		if b := &w.buckets[i]; b.epoch > cur-int64(len(w.buckets)) && b.epoch <= cur {
			total += b.counts[kind]
		}
	}
	return total
}

func (w *window) reset() {
	for i := range w.buckets {
		w.buckets[i] = windowBucket{}
	}
}
