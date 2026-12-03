package saga

import "testing"

func TestIsTerminal(t *testing.T) {
	terminal := []string{StatusCommitted, StatusCompensated, StatusFailed}
	open := []string{StatusStarted, StatusReserved, StatusRiskApproved, StatusCompensating}

	for _, s := range terminal {
		if !IsTerminal(s) {
			t.Errorf("%s should be terminal", s)
		}
	}
	for _, s := range open {
		if IsTerminal(s) {
			t.Errorf("%s should not be terminal", s)
		}
	}
}
