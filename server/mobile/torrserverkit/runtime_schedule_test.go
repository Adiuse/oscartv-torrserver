package torrserverkit

import "testing"

func TestForwardAssignmentPartitionsDemand(t *testing.T) {
	primary, helper, extra := &runtimeCandidate{}, &runtimeCandidate{}, &runtimeCandidate{}
	for _, split := range []int64{256, 512, 1024} {
		a := forwardAssignment{primary:primary, helper:helper, split:split}
		start, urgent, length := a.window(primary, 17, 256, 1024)
		next, otherUrgent, remaining := a.window(helper, 17, 256, 1024)
		if start != 17 || urgent != 256 || length < urgent || next != start+length ||
			otherUrgent != 0 || remaining+length != 1024 {
			t.Fatalf("invalid reservation at split %d", split)
		}
		if _, _, size := a.window(extra, 17, 256, 1024); size != 0 {
			t.Fatal("unassigned reader requested data")
		}
	}
}
