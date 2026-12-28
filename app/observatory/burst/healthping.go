package burst

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/xtls/xray-core/common/dice"
	"github.com/xtls/xray-core/common/errors"
	"github.com/xtls/xray-core/features/routing"
)

// HealthPingSettings holds settings for health Checker
type HealthPingSettings struct {
	Destination   string        `json:"destination"`
	Connectivity  string        `json:"connectivity"`
	Interval      time.Duration `json:"interval"`
	SamplingCount int           `json:"sampling"`
	Timeout       time.Duration `json:"timeout"`
	HttpMethod    string        `json:"httpMethod"`
	// ProbeBatch is how many outbounds are checked at a time; 0 checks all at once.
	ProbeBatch int `json:"probeBatch"`
	// Lazy stops a check after the first batch that has a live outbound.
	Lazy bool `json:"lazy"`
}

// HealthPing is the health checker for balancers
type HealthPing struct {
	ctx         context.Context
	dispatcher  routing.Dispatcher
	access      sync.Mutex
	ticker      *time.Ticker
	tickerClose chan struct{}

	Settings *HealthPingSettings
	Results  map[string]*HealthPingRTTS
}

// NewHealthPing creates a new HealthPing with settings
func NewHealthPing(ctx context.Context, dispatcher routing.Dispatcher, config *HealthPingConfig) *HealthPing {
	settings := &HealthPingSettings{}
	if config != nil {

		var httpMethod string
		if config.HttpMethod == "" {
			httpMethod = "HEAD"
		} else {
			httpMethod = strings.TrimSpace(config.HttpMethod)
		}

		settings = &HealthPingSettings{
			Connectivity:  strings.TrimSpace(config.Connectivity),
			Destination:   strings.TrimSpace(config.Destination),
			Interval:      time.Duration(config.Interval),
			SamplingCount: int(config.SamplingCount),
			Timeout:       time.Duration(config.Timeout),
			HttpMethod:    httpMethod,
			ProbeBatch:    int(config.ProbeBatch),
			Lazy:          config.Lazy,
		}
	}
	if settings.Destination == "" {
		// Destination URL, need 204 for success return default to chromium
		// https://github.com/chromium/chromium/blob/main/components/safety_check/url_constants.cc#L10
		// https://chromium.googlesource.com/chromium/src/+/refs/heads/main/components/safety_check/url_constants.cc#10
		settings.Destination = "https://connectivitycheck.gstatic.com/generate_204"
	}
	if settings.Interval == 0 {
		settings.Interval = time.Duration(1) * time.Minute
	} else if settings.Interval < 10*time.Second {
		// Interval is a duration in nanoseconds; the check used to compare it with a
		// bare 10 (ten nanoseconds), so the clamp never fired and sub-second
		// intervals went through. Upstream fixed the same way in ca4b156b (PR #6106);
		// taken on its own, without that commit's context cancellation.
		errors.LogWarning(ctx, "health check interval is too small, 10s is applied")
		settings.Interval = time.Duration(10) * time.Second
	}
	if settings.SamplingCount <= 0 {
		settings.SamplingCount = 10
	}
	if settings.ProbeBatch < 0 {
		settings.ProbeBatch = 0
	}
	if settings.Timeout <= 0 {
		// results are saved after all health pings finish,
		// a larger timeout could possibly makes checks run longer
		settings.Timeout = time.Duration(5) * time.Second
	}
	return &HealthPing{
		ctx:        ctx,
		dispatcher: dispatcher,
		Settings:   settings,
		Results:    nil,
	}
}

// StartScheduler implements the HealthChecker
func (h *HealthPing) StartScheduler(selector func() ([]string, error)) {
	if h.ticker != nil {
		return
	}
	interval := h.Settings.Interval * time.Duration(h.Settings.SamplingCount)
	ticker := time.NewTicker(interval)
	tickerClose := make(chan struct{})
	h.ticker = ticker
	h.tickerClose = tickerClose
	go func() {
		tags, err := selector()
		if err != nil {
			errors.LogWarning(h.ctx, "error select outbounds for initial health check: ", err)
			return
		}
		h.Check(tags)
	}()

	go func() {
		for {
			go func() {
				tags, err := selector()
				if err != nil {
					errors.LogWarning(h.ctx, "error select outbounds for scheduled health check: ", err)
					return
				}
				h.doCheck(tags, interval, h.Settings.SamplingCount)
				h.Cleanup(tags)
			}()
			select {
			case <-ticker.C:
				continue
			case <-tickerClose:
				return
			}
		}
	}()
}

// StopScheduler implements the HealthChecker
func (h *HealthPing) StopScheduler() {
	if h.ticker == nil {
		return
	}
	h.ticker.Stop()
	h.ticker = nil
	close(h.tickerClose)
	h.tickerClose = nil
}

// Check implements the HealthChecker
func (h *HealthPing) Check(tags []string) error {
	if len(tags) == 0 {
		return nil
	}
	errors.LogInfo(h.ctx, "perform one-time health check for tags ", tags)
	h.doCheck(tags, 0, 1)
	return nil
}

type rtt struct {
	handler string
	value   time.Duration
}

// doCheck performs the 'rounds' amount checks in given 'duration'. You should make
// sure all tags are valid for current balancer.
//
// With Settings.ProbeBatch > 0 the tags are checked in batches of that size, one
// batch after another, instead of all at once. With Settings.Lazy the check stops
// after the first batch that contains a live tag: the tags of the later batches
// are neither probed nor reported, so they keep no status in the observation and
// take no part in leastLoad's choice until a batch reaches them.
//
// Results are put as each probe answers, not when the batch is over: a tag that
// replies quickly becomes selectable at once even if another tag of its batch
// hangs until the timeout.
func (h *HealthPing) doCheck(tags []string, duration time.Duration, rounds int) {
	if len(tags)*rounds == 0 {
		return
	}
	for i, batch := range splitBatches(tags, h.Settings.ProbeBatch) {
		// A scheduled check spreads its rounds over 'duration' at random. Only the
		// first batch gets that spread: the next batch starts as soon as the
		// previous one is done, by which time the spread has been served.
		batchDelay := duration
		if i > 0 {
			batchDelay = 0
		}
		results := h.probeTags(batch, batchDelay, rounds)
		if h.Settings.Lazy && anyAlive(results) {
			return
		}
	}
}

// splitBatches cuts tags into batches of at most size. size <= 0 means a single
// batch holding every tag, which is the behaviour without probeBatch.
func splitBatches(tags []string, size int) [][]string {
	if size <= 0 || size >= len(tags) {
		return [][]string{tags}
	}
	batches := make([][]string, 0, (len(tags)+size-1)/size)
	for start := 0; start < len(tags); start += size {
		end := start + size
		if end > len(tags) {
			end = len(tags)
		}
		batches = append(batches, tags[start:end])
	}
	return batches
}

// anyAlive reports whether any of the measured tags came back with a real rtt: a
// failed probe carries rttFailed, and a zero value means the network itself was down.
func anyAlive(results []*rtt) bool {
	for _, r := range results {
		if r.value > 0 && r.value != rttFailed {
			return true
		}
	}
	return false
}

// probeTags runs 'rounds' checks of each tag in tags, staggered over 'duration'.
// It puts every result into the observation as soon as that probe answers — so a
// fast tag becomes selectable without waiting for a hung one — and returns all
// results of the batch once the last probe is done.
func (h *HealthPing) probeTags(tags []string, duration time.Duration, rounds int) []*rtt {
	count := len(tags) * rounds
	ch := make(chan *rtt, count)

	for _, tag := range tags {
		handler := tag
		client := newPingClient(
			h.ctx,
			h.dispatcher,
			h.Settings.Destination,
			h.Settings.Timeout,
			handler,
		)
		for i := 0; i < rounds; i++ {
			delay := time.Duration(0)
			if duration > 0 {
				delay = time.Duration(dice.RollInt63n(int64(duration)))
			}
			time.AfterFunc(delay, func() {
				// Bracket the probe in the log: the pair of lines plus the elapsed
				// time tells a hung probe from a fast failure.
				errors.LogDebug(h.ctx, "health check start: ", handler)
				start := time.Now()
				delay, err := client.MeasureDelay(h.Settings.HttpMethod)
				elapsed := time.Since(start)
				if err == nil {
					errors.LogDebug(h.ctx, "health check end: ", handler, " in ", elapsed, ", rtt ", delay)
					ch <- &rtt{
						handler: handler,
						value:   delay,
					}
					return
				}
				if !h.checkConnectivity() {
					errors.LogDebug(h.ctx, "health check end: ", handler, " in ", elapsed, ", network is down")
					errors.LogWarning(h.ctx, "network is down")
					ch <- &rtt{
						handler: handler,
						value:   0,
					}
					return
				}
				errors.LogDebug(h.ctx, "health check end: ", handler, " in ", elapsed, ", error: ", err)
				errors.LogWarning(h.ctx, fmt.Sprintf(
					"error ping %s with %s: %s",
					h.Settings.Destination,
					handler,
					err,
				))
				ch <- &rtt{
					handler: handler,
					value:   rttFailed,
				}
			})
		}
	}

	results := make([]*rtt, 0, count)
	for i := 0; i < count; i++ {
		r := <-ch
		if r.value > 0 {
			// should not put results when network is down
			h.PutResult(r.handler, r.value)
		}
		results = append(results, r)
	}
	return results
}

// PutResult put a ping rtt to results
func (h *HealthPing) PutResult(tag string, rtt time.Duration) {
	h.access.Lock()
	defer h.access.Unlock()
	if h.Results == nil {
		h.Results = make(map[string]*HealthPingRTTS)
	}
	r, ok := h.Results[tag]
	if !ok {
		// validity is 2 times to sampling period, since the check are
		// distributed in the time line randomly, in extreme cases,
		// Previous checks are distributed on the left, and later ones
		// on the right
		validity := h.Settings.Interval * time.Duration(h.Settings.SamplingCount) * 2
		r = NewHealthPingResult(h.Settings.SamplingCount, validity)
		h.Results[tag] = r
	}
	r.Put(rtt)
}

// Cleanup removes results of removed handlers,
// tags should be all valid tags of the Balancer now
func (h *HealthPing) Cleanup(tags []string) {
	h.access.Lock()
	defer h.access.Unlock()
	for tag := range h.Results {
		found := false
		for _, v := range tags {
			if tag == v {
				found = true
				break
			}
		}
		if !found {
			delete(h.Results, tag)
		}
	}
}

// checkConnectivity checks the network connectivity, it returns
// true if network is good or "connectivity check url" not set
func (h *HealthPing) checkConnectivity() bool {
	if h.Settings.Connectivity == "" {
		return true
	}
	tester := newDirectPingClient(
		h.Settings.Connectivity,
		h.Settings.Timeout,
	)
	if _, err := tester.MeasureDelay(h.Settings.HttpMethod); err != nil {
		return false
	}
	return true
}
