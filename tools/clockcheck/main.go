// Command clockcheck checks the WSL2 VM's clock before load tests (DESIGN.md §12 items 9-10, §18.5).
//
//	go run ./tools/clockcheck -ratio 60s   # rate of the VM's monotonic clock against the Windows host clock
//	go run ./tools/clockcheck -steps 120s  # steps of the wall clock against the monotonic clock (NTP corrections)
//
// A ratio near 1.000 means the VM keeps time; k6 computes request durations from wall-clock timestamps, so any wall-clock
// step during a run corrupts the requests in flight.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

func main() {
	ratio := flag.Duration("ratio", 0, "measure the VM/host clock ratio over this long (two samples)")
	steps := flag.Duration("steps", 0, "watch for wall-clock steps for this long")
	flag.Parse()
	if *ratio == 0 && *steps == 0 {
		flag.Usage()
		os.Exit(2)
	}
	if src, err := os.ReadFile("/sys/devices/system/clocksource/clocksource0/current_clocksource"); err == nil {
		fmt.Printf("clocksource: %s", src)
	}
	if *ratio > 0 {
		for i := 0; i < 2; i++ {
			r, err := measureRatio(*ratio)
			if err != nil {
				fmt.Fprintln(os.Stderr, "clockcheck:", err)
				os.Exit(1)
			}
			fmt.Printf("host seconds per VM second over %s: %.4f\n", *ratio, r)
		}
	}
	if *steps > 0 {
		watchSteps(*steps)
	}
}

// windowsNow reads the Windows host clock through PowerShell interop and returns it with the VM's monotonic time taken
// halfway through the call (the call takes about half a second).
func windowsNow() (time.Time, time.Time, error) {
	m0 := time.Now()
	out, err := exec.Command("powershell.exe", "-NoProfile", "-Command", "[DateTime]::UtcNow.ToString('o')").Output()
	m1 := time.Now()
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("powershell.exe: %w", err)
	}
	w, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(string(out)))
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	return w, m0.Add(m1.Sub(m0) / 2), nil
}

func measureRatio(d time.Duration) (float64, error) {
	w0, m0, err := windowsNow()
	if err != nil {
		return 0, err
	}
	time.Sleep(d)
	w1, m1, err := windowsNow()
	if err != nil {
		return 0, err
	}
	return w1.Sub(w0).Seconds() / m1.Sub(m0).Seconds(), nil
}

// watchSteps wakes every 100 ms and reports jumps of the wall clock against the monotonic clock, and wake-ups more than
// 100 ms late (the process or the VM did not run).
func watchSteps(d time.Duration) {
	start := time.Now()
	wall0 := start.Round(0) // strips the monotonic reading
	prev, prevDrift := start, time.Duration(0)
	steps, stalls := 0, 0
	for time.Since(start) < d {
		time.Sleep(100 * time.Millisecond)
		now := time.Now()
		if late := now.Sub(prev) - 100*time.Millisecond; late > 100*time.Millisecond {
			stalls++
			fmt.Printf("t=%6.1fs stall: woke %v late\n", now.Sub(start).Seconds(), late.Round(time.Millisecond))
		}
		drift := now.Round(0).Sub(wall0) - now.Sub(start)
		if step := drift - prevDrift; step > 50*time.Millisecond || step < -50*time.Millisecond {
			steps++
			fmt.Printf("t=%6.1fs wall clock stepped %+v\n", now.Sub(start).Seconds(), step.Round(time.Millisecond))
		}
		prev, prevDrift = now, drift
	}
	fmt.Printf("%s watched: %d wall-clock steps, %d stalls\n", d, steps, stalls)
}
