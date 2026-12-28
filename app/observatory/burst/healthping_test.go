package burst

import (
	"context"
	"testing"
	"time"
)

func TestNewHealthPingIntervalClamp(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		in   time.Duration
		want time.Duration
	}{
		{"zero", 0, time.Minute},
		{"nine nanoseconds", 9, 10 * time.Second},
		{"sub-second", 500 * time.Millisecond, 10 * time.Second},
		{"five seconds", 5 * time.Second, 10 * time.Second},
		{"ten seconds", 10 * time.Second, 10 * time.Second},
		{"an hour", time.Hour, time.Hour},
	}
	for _, c := range cases {
		h := NewHealthPing(ctx, nil, &HealthPingConfig{Interval: int64(c.in)})
		if got := h.Settings.Interval; got != c.want {
			t.Errorf("%s: interval %v, want %v", c.name, got, c.want)
		}
	}
}

func TestNewHealthPingProbeSettings(t *testing.T) {
	h := NewHealthPing(context.Background(), nil, &HealthPingConfig{
		ProbeBatch: 2,
		Lazy:       true,
	})
	if h.Settings.ProbeBatch != 2 {
		t.Errorf("probe batch %d, want 2", h.Settings.ProbeBatch)
	}
	if !h.Settings.Lazy {
		t.Error("lazy is false, want true")
	}

	// Without the fields a config keeps the old behaviour: one batch, no early stop.
	h = NewHealthPing(context.Background(), nil, &HealthPingConfig{})
	if h.Settings.ProbeBatch != 0 || h.Settings.Lazy {
		t.Errorf("defaults are probe batch %d, lazy %v; want 0, false",
			h.Settings.ProbeBatch, h.Settings.Lazy)
	}
}

func TestSplitBatches(t *testing.T) {
	tags := []string{"p-01", "p-02", "p-03", "p-04", "p-05"}
	cases := []struct {
		name string
		size int
		want [][]string
	}{
		{"no batch limit", 0, [][]string{tags}},
		{"negative size", -1, [][]string{tags}},
		{"size equals count", 5, [][]string{tags}},
		{"size above count", 9, [][]string{tags}},
		{"pairs", 2, [][]string{{"p-01", "p-02"}, {"p-03", "p-04"}, {"p-05"}}},
		{"threes", 3, [][]string{{"p-01", "p-02", "p-03"}, {"p-04", "p-05"}}},
		{"singles", 1, [][]string{{"p-01"}, {"p-02"}, {"p-03"}, {"p-04"}, {"p-05"}}},
	}
	for _, c := range cases {
		got := splitBatches(tags, c.size)
		if len(got) != len(c.want) {
			t.Fatalf("%s: %d batches (%v), want %d", c.name, len(got), got, len(c.want))
		}
		for i := range got {
			if len(got[i]) != len(c.want[i]) {
				t.Fatalf("%s: batch %d is %v, want %v", c.name, i, got[i], c.want[i])
			}
			for j := range got[i] {
				if got[i][j] != c.want[i][j] {
					t.Errorf("%s: batch %d tag %d is %q, want %q", c.name, i, j, got[i][j], c.want[i][j])
				}
			}
		}
	}
}

func TestAnyAlive(t *testing.T) {
	rttOf := func(values ...time.Duration) []*rtt {
		results := make([]*rtt, 0, len(values))
		for _, v := range values {
			results = append(results, &rtt{handler: "p-01", value: v})
		}
		return results
	}
	cases := []struct {
		name    string
		results []*rtt
		want    bool
	}{
		{"nothing measured", nil, false},
		{"all failed", rttOf(rttFailed, rttFailed), false},
		{"network down", rttOf(0), false},
		{"failed then alive", rttOf(rttFailed, 120*time.Millisecond), true},
		{"alive and failed", rttOf(120*time.Millisecond, rttFailed), true},
		{"alive", rttOf(35 * time.Millisecond), true},
	}
	for _, c := range cases {
		if got := anyAlive(c.results); got != c.want {
			t.Errorf("%s: anyAlive = %v, want %v", c.name, got, c.want)
		}
	}
}
