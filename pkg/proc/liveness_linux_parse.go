package proc

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
)

var errMalformedProcStat = errors.New("proc: malformed /proc/<pid>/stat")

// parseLinuxProcStat extracts process state (field 3) and starttime ticks
// (field 22) from Linux /proc/<pid>/stat contents. It locates the last ')'
// so process names containing spaces or parentheses parse accurately.
func parseLinuxProcStat(data []byte) (byte, uint64, error) {
	closeIdx := bytes.LastIndexByte(data, ')')
	if closeIdx < 0 || closeIdx+2 >= len(data) {
		return 0, 0, errMalformedProcStat
	}
	fields := bytes.Fields(data[closeIdx+1:])
	// Field 3 (state) is fields[0]; field 22 (starttime) is fields[19].
	if len(fields) < 20 || len(fields[0]) == 0 {
		return 0, 0, errMalformedProcStat
	}
	state := fields[0][0]
	start, err := strconv.ParseUint(string(fields[19]), 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("proc: parse linux starttime: %w", err)
	}
	return state, start, nil
}

func isLinuxStateAlive(state byte) bool {
	switch state {
	case 'Z', 'X', 'x': // zombie or dead (fixes Rust ianus EV-019)
		return false
	default:
		return state != 0
	}
}
