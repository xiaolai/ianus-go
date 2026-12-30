//go:build darwin

package proc

import "testing"

func TestDarwinPSParser(t *testing.T) {
	// Single-digit day uses double space padding in time.ANSIC.
	sec, err := parseDarwinPSStatAndStart("Ss+  Fri Jan  2 03:04:05 2026\n")
	if err != nil || sec == 0 {
		t.Fatalf("expected valid timestamp, got sec=%d err=%v", sec, err)
	}
	if _, err := parseDarwinPSStatAndStart("Z+   Wed Dec 30 01:04:17 2026\n"); err == nil {
		t.Fatalf("zombie state Z+ must return error")
	}
	if _, err := parseDarwinPSStatAndStart(""); err == nil {
		t.Fatalf("empty output must return error")
	}
}
