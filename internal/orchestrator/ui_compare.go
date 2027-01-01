package orchestrator

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/corylanou/litestream-soak/internal/model"
)

const perfDeltaNoisePct = 5.0

type perfCompareInput struct {
	Run    model.PerfRun
	Points []model.PerfPoint
	Bench  []model.PerfBenchResult
}

type perfRunOption struct {
	DeploymentID int    `json:"deployment_id"`
	Label        string `json:"label"`
	Active       bool   `json:"active"`
}

type perfRunSummary struct {
	DeploymentID  int        `json:"deployment_id"`
	Source        string     `json:"source"`
	Ref           string     `json:"ref"`
	LitestreamSHA string     `json:"litestream_sha"`
	ShortSHA      string     `json:"short_sha"`
	GitSHA        string     `json:"git_sha"`
	StartedAt     time.Time  `json:"started_at"`
	EndedAt       *time.Time `json:"ended_at,omitempty"`
	Active        bool       `json:"active"`
	DurationText  string     `json:"duration_text"`
	StatusLabel   string     `json:"status_label"`
	StatusClass   string     `json:"status_class"`
	CommitURL     string     `json:"commit_url"`
}

type perfProfileTab struct {
	Name      string `json:"name"`
	Active    bool   `json:"active"`
	Unmatched bool   `json:"unmatched"`
	Tip       string `json:"tip,omitempty"`
	URL       string `json:"url"`
}

type perfDeltaView struct {
	HasDelta   bool    `json:"has_delta"`
	Pct        float64 `json:"pct"`
	Multiplier float64 `json:"multiplier,omitempty"`
	Direction  string  `json:"direction"` // "good", "bad", "flat"
	Arrow      string  `json:"arrow"`
	Text       string  `json:"text"`
	SRText     string  `json:"sr_text"`
}

type perfKPICard struct {
	ID         string        `json:"id"`
	Label      string        `json:"label"`
	Tooltip    string        `json:"tooltip"`
	ValueB     string        `json:"value_b"`
	ValueMain  string        `json:"value_main,omitempty"`
	ValueUnit  string        `json:"value_unit,omitempty"`
	ValueClass string        `json:"value_class,omitempty"`
	Sub        string        `json:"sub"`
	Delta      perfDeltaView `json:"delta"`
}

type perfBenchBarCard struct {
	Scenario      string        `json:"scenario"`
	ScenarioLabel string        `json:"scenario_label"`
	Subtitle      string        `json:"subtitle,omitempty"`
	Metric        string        `json:"metric"`
	MetricLabel   string        `json:"metric_label"`
	Variant       string        `json:"variant,omitempty"`
	ValueA        string        `json:"value_a"`
	ValueB        string        `json:"value_b"`
	WidthA        float64       `json:"width_a"`
	WidthB        float64       `json:"width_b"`
	Delta         perfDeltaView `json:"delta"`
}

type perfTableRow struct {
	Profile string        `json:"profile"`
	Metric  string        `json:"metric"`
	ValueA  string        `json:"value_a"`
	ValueB  string        `json:"value_b"`
	Delta   perfDeltaView `json:"delta"`
}

type perfChartSeries struct {
	Run    string        `json:"run"`
	Label  string        `json:"label"`
	Dashed bool          `json:"dashed"`
	Points [][2]any      `json:"points"` // [hours, value|null]
}

type perfChartSpec struct {
	ID        string            `json:"id"`
	Title     string            `json:"title"`
	Tooltip   string            `json:"tooltip"`
	Unit      string            `json:"unit"` // "pct", "mb", "ms"
	AriaLabel string            `json:"aria_label"`
	HasData   bool              `json:"has_data"`
	Series    []perfChartSeries `json:"series"`
}

type perfCompareChartPayload struct {
	Compare struct {
		BucketMinutes int                      `json:"bucket_minutes"`
		MaxHours      float64                  `json:"max_hours,omitempty"`
		Charts        map[string]perfChartSpec `json:"charts"`
	} `json:"compare"`
}

type perfChecksSummary struct {
	PassedA  int `json:"passed_a"`
	FailedA  int `json:"failed_a"`
	AbortedA int `json:"aborted_a"`
	TotalA   int `json:"total_a"`
	PassedB  int `json:"passed_b"`
	FailedB  int `json:"failed_b"`
	AbortedB int `json:"aborted_b"`
	TotalB   int `json:"total_b"`
}

type perfDBSizeSummary struct {
	HasData bool   `json:"has_data"`
	ValueA  string `json:"value_a"`
	ValueB  string `json:"value_b"`
	Note    string `json:"note"`
}

type perfPhaseBreakdownSection struct {
	Profile       string             `json:"profile"`
	DBSizeText    string             `json:"db_size_text,omitempty"`
	Subtitle      string             `json:"subtitle"`
	Cards         []perfBenchBarCard `json:"cards"`
}

type perfComparisonView struct {
	HasPair           bool                       `json:"has_pair"`
	RunA              *perfRunSummary            `json:"run_a,omitempty"`
	RunB              *perfRunSummary            `json:"run_b,omitempty"`
	Profile           string                     `json:"profile"`
	ProfileTabs       []perfProfileTab           `json:"profile_tabs,omitempty"`
	BucketMinutes     int                        `json:"bucket_minutes"`
	CommonWindowText  string                     `json:"common_window_text"`
	CommonBuckets     int                        `json:"common_buckets"`
	Caveats           []string                   `json:"caveats,omitempty"`
	SoakCards         []perfKPICard              `json:"soak_cards,omitempty"`
	Charts            []perfChartSpec            `json:"charts,omitempty"`
	ChartData         perfCompareChartPayload    `json:"chart_data"`
	HasSoakData       bool                       `json:"has_soak_data"`
	LargeDB           *perfPhaseBreakdownSection `json:"large_db,omitempty"`
	BenchCards        []perfKPICard              `json:"bench_cards,omitempty"`
	BenchBars         []perfBenchBarCard      `json:"bench_bars,omitempty"`
	HasBenchData      bool                    `json:"has_bench_data"`
	BenchProvenanceA  string                  `json:"bench_provenance_a,omitempty"`
	BenchProvenanceB  string                  `json:"bench_provenance_b,omitempty"`
	Checks            perfChecksSummary       `json:"checks"`
	DBSize            perfDBSizeSummary       `json:"db_size"`
	SummaryRows       []perfTableRow          `json:"summary_rows,omitempty"`
	CopyMarkdown      string                  `json:"copy_markdown"`
	GeneratedAt       time.Time               `json:"generated_at"`
}

type perfComparePageData struct {
	ActiveOptions   []perfRunOption
	ArchivedOptions []perfRunOption
	SelectedA       int
	SelectedB       int
	SwapURL         string
	APIURL          string
	BannerWarn      string
	Comparison      perfComparisonView
}

var perfFleetProfileOrder = []string{
	"sentinel-single",
	"sentinel-manydb",
	"sentinel-vfs",
	"gate-remote",
	"gate-stress",
	"gate-manydb-500",
	"gate-large-db",
	"gate-vfs",
	"gate-walreset",
}

func perfRunDisplayRef(r model.PerfRun) string {
	if ref := strings.TrimSpace(r.LitestreamRef); ref != "" {
		if len(ref) >= 32 && isHexString(ref) {
			return trimSHA(ref)
		}
		return ref
	}
	switch {
	case strings.HasPrefix(r.Source, "rcbase-"):
		if s := trimSHA(r.LitestreamSHA); s != "" {
			return "baseline " + s
		}
		return "baseline"
	case strings.HasPrefix(r.Source, "rc-"):
		if s := trimSHA(r.LitestreamSHA); s != "" {
			return "rc " + s
		}
		return "rc"
	default:
		if lbl := strings.TrimSpace(sourceLabel(r.Source)); lbl != "" {
			return lbl
		}
		return trimSHA(r.LitestreamSHA)
	}
}

func isHexString(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')) {
			return false
		}
	}
	return len(s) > 0
}

func formatPerfRunDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	totalMin := int(d.Minutes())
	hours := totalMin / 60
	mins := totalMin % 60
	if hours >= 48 {
		return fmt.Sprintf("%dd %dh", hours/24, hours%24)
	}
	if hours > 0 {
		return fmt.Sprintf("%dh %02dm", hours, mins)
	}
	if mins > 0 {
		return fmt.Sprintf("%dm", mins)
	}
	return fmt.Sprintf("%ds", int(d.Seconds()))
}

func perfRunDuration(r model.PerfRun, now time.Time) time.Duration {
	end := now
	if r.EndedAt != nil && !r.EndedAt.IsZero() {
		end = *r.EndedAt
	}
	if end.Before(r.StartedAt) {
		return 0
	}
	return end.Sub(r.StartedAt)
}

func buildPerfRunSummary(r model.PerfRun, now time.Time) perfRunSummary {
	active := r.EndedAt == nil
	statusLabel := "archived"
	statusClass := "neutral"
	if active {
		statusLabel = "running"
		statusClass = "info"
	}
	return perfRunSummary{
		DeploymentID:  r.DeploymentID,
		Source:        r.Source,
		Ref:           perfRunDisplayRef(r),
		LitestreamSHA: r.LitestreamSHA,
		ShortSHA:      trimSHA(r.LitestreamSHA),
		GitSHA:        r.GitSHA,
		StartedAt:     r.StartedAt,
		EndedAt:       r.EndedAt,
		Active:        active,
		DurationText:  formatPerfRunDuration(perfRunDuration(r, now)),
		StatusLabel:   statusLabel,
		StatusClass:   statusClass,
		CommitURL:     litestreamCommitURL(r.LitestreamSHA),
	}
}

func perfBucketWidthMinutes(maxDur time.Duration) int {
	switch {
	case maxDur <= 12*time.Hour:
		return 5
	case maxDur <= 48*time.Hour:
		return 15
	default:
		return 60
	}
}

func computePerfDelta(a, b *float64, useMultiplier bool) perfDeltaView {
	if a == nil || b == nil || *a <= 0 {
		return perfDeltaView{}
	}
	va, vb := *a, *b
	pct := ((vb - va) / va) * 100.0
	absPct := math.Abs(pct)

	if useMultiplier && vb > 0 {
		if va/vb >= 1.5 {
			mult := va / vb
			return perfDeltaView{
				HasDelta:   true,
				Pct:        pct,
				Multiplier: mult,
				Direction:  "good",
				Arrow:      "▼",
				Text:       fmt.Sprintf("%.1f× faster", mult),
				SRText:     fmt.Sprintf("%.1f times faster than baseline", mult),
			}
		}
		if vb/va >= 1.5 {
			mult := vb / va
			return perfDeltaView{
				HasDelta:   true,
				Pct:        pct,
				Multiplier: mult,
				Direction:  "bad",
				Arrow:      "▲",
				Text:       fmt.Sprintf("%.1f× slower", mult),
				SRText:     fmt.Sprintf("%.1f times slower than baseline", mult),
			}
		}
	}

	if absPct < perfDeltaNoisePct {
		return perfDeltaView{
			HasDelta:  true,
			Pct:       pct,
			Direction: "flat",
			Arrow:     "≈",
			Text:      "same",
			SRText:    "about the same as baseline",
		}
	}
	if pct < 0 {
		return perfDeltaView{
			HasDelta:  true,
			Pct:       pct,
			Direction: "good",
			Arrow:     "▼",
			Text:      fmt.Sprintf("%.0f%% lower", absPct),
			SRText:    fmt.Sprintf("%.0f percent lower than baseline", absPct),
		}
	}
	return perfDeltaView{
		HasDelta:  true,
		Pct:       pct,
		Direction: "bad",
		Arrow:     "▲",
		Text:      fmt.Sprintf("%.0f%% higher", absPct),
		SRText:    fmt.Sprintf("%.0f percent higher than baseline", absPct),
	}
}

type bucketAgg struct {
	cpuSum, cpuN         float64
	rssMax, rssN         float64
	heapMax, heapN       float64
	syncP50Sum, syncP50N float64
	syncP95Sum, syncP95N float64
	restP50Vals          []float64
	restP95Max, restP95N float64
	dbSizeSum, dbSizeN   float64
}

func bucketPerfPoints(run model.PerfRun, points []model.PerfPoint, profile string, bucketMin int) map[int]*bucketAgg {
	buckets := make(map[int]*bucketAgg)
	step := time.Duration(bucketMin) * time.Minute
	for _, pt := range points {
		if profile != "" && pt.Profile != profile {
			continue
		}
		if pt.At.Before(run.StartedAt) {
			continue
		}
		idx := int(pt.At.Sub(run.StartedAt) / step)
		agg := buckets[idx]
		if agg == nil {
			agg = &bucketAgg{}
			buckets[idx] = agg
		}
		if pt.CPUPct != nil {
			agg.cpuSum += *pt.CPUPct
			agg.cpuN++
		}
		if pt.RSSMB != nil {
			if agg.rssN == 0 || *pt.RSSMB > agg.rssMax {
				agg.rssMax = *pt.RSSMB
			}
			agg.rssN++
		}
		if pt.HeapMB != nil {
			if agg.heapN == 0 || *pt.HeapMB > agg.heapMax {
				agg.heapMax = *pt.HeapMB
			}
			agg.heapN++
		}
		if pt.SyncP50MS != nil {
			agg.syncP50Sum += *pt.SyncP50MS
			agg.syncP50N++
		}
		if pt.SyncP95MS != nil {
			agg.syncP95Sum += *pt.SyncP95MS
			agg.syncP95N++
		}
		if pt.RestoreP50MS != nil {
			agg.restP50Vals = append(agg.restP50Vals, *pt.RestoreP50MS)
		}
		if pt.RestoreP95MS != nil {
			if agg.restP95N == 0 || *pt.RestoreP95MS > agg.restP95Max {
				agg.restP95Max = *pt.RestoreP95MS
			}
			agg.restP95N++
		}
		if pt.DBSizeMB != nil {
			agg.dbSizeSum += *pt.DBSizeMB
			agg.dbSizeN++
		}
	}
	return buckets
}

func medianFloat(vals []float64) *float64 {
	if len(vals) == 0 {
		return nil
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	mid := len(cp) / 2
	if len(cp)%2 == 1 {
		v := cp[mid]
		return &v
	}
	v := (cp[mid-1] + cp[mid]) / 2.0
	return &v
}

func avgFloat(vals []float64) *float64 {
	if len(vals) == 0 {
		return nil
	}
	var sum float64
	for _, v := range vals {
		sum += v
	}
	v := sum / float64(len(vals))
	return &v
}

func maxFloat(vals []float64) *float64 {
	if len(vals) == 0 {
		return nil
	}
	m := vals[0]
	for _, v := range vals[1:] {
		if v > m {
			m = v
		}
	}
	return &m
}

func formatMetricUnit(v *float64, unit string) string {
	if v == nil {
		return "--"
	}
	val := *v
	switch unit {
	case "pct":
		return fmt.Sprintf("%.1f%%", val)
	case "mb":
		if val >= 1024 {
			return fmt.Sprintf("%.1f GB", val/1024.0)
		}
		return fmt.Sprintf("%.1f MB", val)
	case "ms":
		if val >= 60000 {
			return fmt.Sprintf("%.1fm", val/60000.0)
		}
		if val >= 1000 {
			return fmt.Sprintf("%.2fs", val/1000.0)
		}
		return fmt.Sprintf("%.0fms", val)
	case "count":
		return fmt.Sprintf("%.0f", val)
	default:
		return fmt.Sprintf("%.2f", val)
	}
}

func orderCompareProfiles(profsA, profsB []string) ([]string, map[string]bool, map[string]bool) {
	inA := make(map[string]bool, len(profsA))
	inB := make(map[string]bool, len(profsB))
	allSet := make(map[string]struct{})
	for _, p := range profsA {
		inA[p] = true
		allSet[p] = struct{}{}
	}
	for _, p := range profsB {
		inB[p] = true
		allSet[p] = struct{}{}
	}
	var ordered []string
	seen := make(map[string]bool)
	for _, p := range perfFleetProfileOrder {
		if _, ok := allSet[p]; ok {
			ordered = append(ordered, p)
			seen[p] = true
		}
	}
	var extras []string
	for p := range allSet {
		if !seen[p] {
			extras = append(extras, p)
		}
	}
	sort.Strings(extras)
	ordered = append(ordered, extras...)
	return ordered, inA, inB
}

func buildPerfComparison(a, b perfCompareInput, requestedProfile string, metering []model.MeteringWindow, now time.Time) perfComparisonView {
	runA := buildPerfRunSummary(a.Run, now)
	runB := buildPerfRunSummary(b.Run, now)

	view := perfComparisonView{
		HasPair:     true,
		RunA:        &runA,
		RunB:        &runB,
		GeneratedAt: now.UTC(),
	}

	// Profile tabs & selection.
	orderedProfiles, inA, inB := orderCompareProfiles(a.Run.Profiles, b.Run.Profiles)
	selected := strings.TrimSpace(requestedProfile)
	if selected == "" || (!inA[selected] && !inB[selected]) {
		for _, p := range orderedProfiles {
			if inA[p] && inB[p] {
				selected = p
				break
			}
		}
		if selected == "" && len(orderedProfiles) > 0 {
			selected = orderedProfiles[0]
		}
	}
	view.Profile = selected

	for _, p := range orderedProfiles {
		unmatched := !(inA[p] && inB[p])
		tip := ""
		if !inA[p] {
			tip = fmt.Sprintf("Missing in baseline (%s)", runA.Ref)
		} else if !inB[p] {
			tip = fmt.Sprintf("Missing in candidate (%s)", runB.Ref)
		}
		view.ProfileTabs = append(view.ProfileTabs, perfProfileTab{
			Name:      p,
			Active:    p == selected,
			Unmatched: unmatched,
			Tip:       tip,
			URL:       fmt.Sprintf("/ui/compare?a=%d&b=%d&profile=%s", a.Run.DeploymentID, b.Run.DeploymentID, p),
		})
	}

	// Durations, common window, bucket width.
	durA := perfRunDuration(a.Run, now)
	durB := perfRunDuration(b.Run, now)
	maxDur := max(durA, durB)
	commonDur := min(durA, durB)
	bucketMin := perfBucketWidthMinutes(maxDur)
	view.BucketMinutes = bucketMin
	view.CommonWindowText = formatPerfRunDuration(commonDur)

	// Caveats.
	if maxDur > 0 && commonDur > 0 {
		diffRatio := float64(maxDur-commonDur) / float64(maxDur)
		if diffRatio > 0.20 {
			view.Caveats = append(view.Caveats, fmt.Sprintf("Run durations differ by %.0f%% (A %s vs B %s); headline deltas use only the first %s.", diffRatio*100, runA.DurationText, runB.DurationText, view.CommonWindowText))
		}
	}
	if a.Run.GitSHA != "" && b.Run.GitSHA != "" && a.Run.GitSHA != b.Run.GitSHA {
		view.Caveats = append(view.Caveats, fmt.Sprintf("Soak harness SHA differs (A %s vs B %s); workload or verifier behavior may have changed.", trimSHA(a.Run.GitSHA), trimSHA(b.Run.GitSHA)))
	}
	if runA.Active || runB.Active {
		view.Caveats = append(view.Caveats, "At least one run is still active; reload to refresh live metrics.")
	}
	for _, mw := range metering {
		if meteringWindowOverlaps(mw, a.Run.Source, a.Run.StartedAt, a.Run.EndedAt) ||
			meteringWindowOverlaps(mw, b.Run.Source, b.Run.StartedAt, b.Run.EndedAt) {
			view.Caveats = append(view.Caveats, "A metering-window observe proxy overlaps one or both runs; object-store overhead may affect latency.")
			break
		}
	}

	// Count checks for the selected profile over the common window.
	for _, pt := range a.Points {
		if pt.Profile == selected && !pt.At.Before(a.Run.StartedAt) && pt.At.Sub(a.Run.StartedAt) <= commonDur {
			view.Checks.PassedA += pt.ChecksPassed
			view.Checks.FailedA += pt.ChecksFailed
			view.Checks.AbortedA += pt.ChecksAborted
		}
	}
	view.Checks.TotalA = view.Checks.PassedA + view.Checks.FailedA + view.Checks.AbortedA
	for _, pt := range b.Points {
		if pt.Profile == selected && !pt.At.Before(b.Run.StartedAt) && pt.At.Sub(b.Run.StartedAt) <= commonDur {
			view.Checks.PassedB += pt.ChecksPassed
			view.Checks.FailedB += pt.ChecksFailed
			view.Checks.AbortedB += pt.ChecksAborted
		}
	}
	view.Checks.TotalB = view.Checks.PassedB + view.Checks.FailedB + view.Checks.AbortedB

	// Bucket points & compute common-window aggregates if profile is matched in both runs.
	matchedProfile := selected != "" && inA[selected] && inB[selected]
	bucketsA := bucketPerfPoints(a.Run, a.Points, selected, bucketMin)
	bucketsB := bucketPerfPoints(b.Run, b.Points, selected, bucketMin)

	commonLimitIdx := int(commonDur / (time.Duration(bucketMin) * time.Minute))
	commonBucketSet := make(map[int]struct{})
	for idx := range bucketsA {
		if idx <= commonLimitIdx {
			commonBucketSet[idx] = struct{}{}
		}
	}
	for idx := range bucketsB {
		if idx <= commonLimitIdx {
			commonBucketSet[idx] = struct{}{}
		}
	}
	view.CommonBuckets = len(commonBucketSet)
	if matchedProfile && (len(bucketsA) > 0 || len(bucketsB) > 0) && view.CommonBuckets < 6 {
		view.Caveats = append(view.Caveats, fmt.Sprintf("Only %d common %d-minute bucket(s) recorded so far — too early to compare reliably.", view.CommonBuckets, bucketMin))
	}

	// Extract common-window headline metrics.
	type headlineMetrics struct {
		syncP95, restP50, restP95, cpuAvg, peakRSS, peakHeap, maxDBSize *float64
	}
	extractHeadline := func(buckets map[int]*bucketAgg) headlineMetrics {
		var syncP95s, restP50s, restP95s, cpus, rsss, heaps, dbSizes []float64
		for idx, agg := range buckets {
			if idx > commonLimitIdx {
				continue
			}
			if agg.syncP95N > 0 {
				syncP95s = append(syncP95s, agg.syncP95Sum/agg.syncP95N)
			}
			if m := medianFloat(agg.restP50Vals); m != nil {
				restP50s = append(restP50s, *m)
			}
			if agg.restP95N > 0 {
				restP95s = append(restP95s, agg.restP95Max)
			}
			if agg.cpuN > 0 {
				cpus = append(cpus, agg.cpuSum/agg.cpuN)
			}
			if agg.rssN > 0 {
				rsss = append(rsss, agg.rssMax)
			}
			if agg.heapN > 0 {
				heaps = append(heaps, agg.heapMax)
			}
			if agg.dbSizeN > 0 {
				dbSizes = append(dbSizes, agg.dbSizeSum/agg.dbSizeN)
			}
		}
		return headlineMetrics{
			syncP95:   avgFloat(syncP95s),
			restP50:   medianFloat(restP50s),
			restP95:   maxFloat(restP95s),
			cpuAvg:    avgFloat(cpus),
			peakRSS:   maxFloat(rsss),
			peakHeap:  maxFloat(heaps),
			maxDBSize: maxFloat(dbSizes),
		}
	}

	hA := extractHeadline(bucketsA)
	hB := extractHeadline(bucketsB)

	if hA.maxDBSize != nil || hB.maxDBSize != nil {
		view.DBSize = perfDBSizeSummary{
			HasData: true,
			ValueA:  formatMetricUnit(hA.maxDBSize, "mb"),
			ValueB:  formatMetricUnit(hB.maxDBSize, "mb"),
			Note:    "same workload",
		}
		if hA.maxDBSize != nil && hB.maxDBSize != nil && *hA.maxDBSize > 0 {
			diff := math.Abs(*hB.maxDBSize-*hA.maxDBSize) / *hA.maxDBSize * 100
			if diff > 15 {
				view.DBSize.Note = fmt.Sprintf("%.0f%% diff", diff)
			}
		}
	}

	makeCard := func(id, label, tip, unit string, va, vb *float64, useMult bool) perfKPICard {
		return perfKPICard{
			ID:      id,
			Label:   label,
			Tooltip: tip,
			ValueB:  formatMetricUnit(vb, unit),
			Sub:     fmt.Sprintf("A %s → B %s", formatMetricUnit(va, unit), formatMetricUnit(vb, unit)),
			Delta:   computePerfDelta(va, vb, useMult),
		}
	}

	// Detect whether the selected profile uses restore_validate (manydb) vs plain restore.
	isRestoreValidate := strings.Contains(selected, "manydb")
	for _, pt := range a.Points {
		if pt.Profile == selected && pt.RestoreStepKind == "restore_validate" {
			isRestoreValidate = true
			break
		}
	}
	if !isRestoreValidate {
		for _, pt := range b.Points {
			if pt.Profile == selected && pt.RestoreStepKind == "restore_validate" {
				isRestoreValidate = true
				break
			}
		}
	}
	restoreP50Label := "Restore wall p50"
	restoreP95Label := "Restore wall p95"
	restoreChartTitle := "Restore wall clock · p50 solid, p95 dashed"
	restoreTip := "Wall-clock time of the restore phase alone (litestream restore inside each verification), median per bucket. Integrity check and compare are not included."
	if isRestoreValidate {
		restoreP50Label = "Restore + validate wall p50"
		restoreP95Label = "Restore + validate wall p95"
		restoreChartTitle = "Restore + validate wall clock · p50 solid, p95 dashed"
		restoreTip = "Wall-clock time of combined per-database restore_validate steps on manydb profiles."
	}

	if matchedProfile {
		view.SoakCards = []perfKPICard{
			makeCard("sync-p95", "Sync age p95", "Average p95 seconds since last successful replica sync over the common window (freshness, not sync operation duration).", "ms", hA.syncP95, hB.syncP95, false),
			makeCard("restore-p50", restoreP50Label, restoreTip, "ms", hA.restP50, hB.restP50, false),
			makeCard("restore-p95", restoreP95Label, "Maximum bucket wall-clock restore p95 over the common window (exploratory).", "ms", hA.restP95, hB.restP95, false),
			makeCard("cpu-avg", "CPU avg", "Mean Litestream CPU % derived from uninterrupted process CPU deltas.", "pct", hA.cpuAvg, hB.cpuAvg, false),
			makeCard("peak-rss", "Peak RSS", "Peak sampled Litestream resident set size over the common window.", "mb", hA.peakRSS, hB.peakRSS, false),
			makeCard("peak-heap", "Peak heap", "Peak sampled Litestream Go heap-in-use over the common window.", "mb", hA.peakHeap, hB.peakHeap, false),
		}

		// Build 2x2 Chart.js specs over each run's full elapsed range.
		buildSeries := func(runTag, label string, dashed bool, buckets map[int]*bucketAgg, fn func(*bucketAgg) *float64) (perfChartSeries, bool) {
			var keys []int
			for idx := range buckets {
				keys = append(keys, idx)
			}
			sort.Ints(keys)
			pts := make([][2]any, 0, len(keys))
			hasVal := false
			for _, idx := range keys {
				hrs := math.Round((float64(idx*bucketMin)/60.0)*1000) / 1000
				v := fn(buckets[idx])
				if v != nil {
					hasVal = true
					pts = append(pts, [2]any{hrs, math.Round(*v*100) / 100})
				} else {
					pts = append(pts, [2]any{hrs, nil})
				}
			}
			return perfChartSeries{Run: runTag, Label: label, Dashed: dashed, Points: pts}, hasVal
		}

		ariaSummary := func(metricName, unit string, va, vb *float64) string {
			d := computePerfDelta(va, vb, false)
			base := fmt.Sprintf("%s over elapsed hours. %s was %s, %s was %s", metricName, runA.Ref, formatMetricUnit(va, unit), runB.Ref, formatMetricUnit(vb, unit))
			if d.HasDelta {
				return base + ", " + d.Text + "."
			}
			return base + "."
		}

		cpuA, hasCA := buildSeries("a", runA.Ref+" CPU", false, bucketsA, func(g *bucketAgg) *float64 {
			if g.cpuN == 0 {
				return nil
			}
			v := g.cpuSum / g.cpuN
			return &v
		})
		cpuB, hasCB := buildSeries("b", runB.Ref+" CPU", false, bucketsB, func(g *bucketAgg) *float64 {
			if g.cpuN == 0 {
				return nil
			}
			v := g.cpuSum / g.cpuN
			return &v
		})

		rssA, hasRA := buildSeries("a", runA.Ref+" RSS", false, bucketsA, func(g *bucketAgg) *float64 {
			if g.rssN == 0 {
				return nil
			}
			v := g.rssMax
			return &v
		})
		heapA, hasHA := buildSeries("a", runA.Ref+" Heap", true, bucketsA, func(g *bucketAgg) *float64 {
			if g.heapN == 0 {
				return nil
			}
			v := g.heapMax
			return &v
		})
		rssB, hasRB := buildSeries("b", runB.Ref+" RSS", false, bucketsB, func(g *bucketAgg) *float64 {
			if g.rssN == 0 {
				return nil
			}
			v := g.rssMax
			return &v
		})
		heapB, hasHB := buildSeries("b", runB.Ref+" Heap", true, bucketsB, func(g *bucketAgg) *float64 {
			if g.heapN == 0 {
				return nil
			}
			v := g.heapMax
			return &v
		})

		s50A, hasS50A := buildSeries("a", runA.Ref+" p50", false, bucketsA, func(g *bucketAgg) *float64 {
			if g.syncP50N == 0 {
				return nil
			}
			v := g.syncP50Sum / g.syncP50N
			return &v
		})
		s95A, hasS95A := buildSeries("a", runA.Ref+" p95", true, bucketsA, func(g *bucketAgg) *float64 {
			if g.syncP95N == 0 {
				return nil
			}
			v := g.syncP95Sum / g.syncP95N
			return &v
		})
		s50B, hasS50B := buildSeries("b", runB.Ref+" p50", false, bucketsB, func(g *bucketAgg) *float64 {
			if g.syncP50N == 0 {
				return nil
			}
			v := g.syncP50Sum / g.syncP50N
			return &v
		})
		s95B, hasS95B := buildSeries("b", runB.Ref+" p95", true, bucketsB, func(g *bucketAgg) *float64 {
			if g.syncP95N == 0 {
				return nil
			}
			v := g.syncP95Sum / g.syncP95N
			return &v
		})

		r50A, hasR50A := buildSeries("a", runA.Ref+" p50", false, bucketsA, func(g *bucketAgg) *float64 {
			return medianFloat(g.restP50Vals)
		})
		r95A, hasR95A := buildSeries("a", runA.Ref+" p95", true, bucketsA, func(g *bucketAgg) *float64 {
			if g.restP95N == 0 {
				return nil
			}
			v := g.restP95Max
			return &v
		})
		r50B, hasR50B := buildSeries("b", runB.Ref+" p50", false, bucketsB, func(g *bucketAgg) *float64 {
			return medianFloat(g.restP50Vals)
		})
		r95B, hasR95B := buildSeries("b", runB.Ref+" p95", true, bucketsB, func(g *bucketAgg) *float64 {
			if g.restP95N == 0 {
				return nil
			}
			v := g.restP95Max
			return &v
		})

		charts := []perfChartSpec{
			{
				ID:        "cpu",
				Title:     "CPU % · elapsed hours",
				Tooltip:   "Litestream process CPU at the same elapsed hour of each soak. Both runs start at 0h regardless of when they ran.",
				Unit:      "pct",
				AriaLabel: ariaSummary("CPU percentage", "pct", hA.cpuAvg, hB.cpuAvg),
				HasData:   hasCA || hasCB,
				Series:    []perfChartSeries{cpuA, cpuB},
			},
			{
				ID:        "memory",
				Title:     "Memory · RSS solid, heap dashed",
				Tooltip:   "Resident memory and Go heap in use. A line that keeps climbing while the other levels off is the shape of a leak.",
				Unit:      "mb",
				AriaLabel: ariaSummary("Peak RSS memory", "mb", hA.peakRSS, hB.peakRSS),
				HasData:   hasRA || hasHA || hasRB || hasHB,
				Series:    []perfChartSeries{rssA, heapA, rssB, heapB},
			},
			{
				ID:        "sync",
				Title:     "Sync age · p50 solid, p95 dashed",
				Tooltip:   "Time since the last successful replica sync (freshness, not sync operation duration).",
				Unit:      "ms",
				AriaLabel: ariaSummary("Sync age p95", "ms", hA.syncP95, hB.syncP95),
				HasData:   hasS50A || hasS95A || hasS50B || hasS95B,
				Series:    []perfChartSeries{s50A, s95A, s50B, s95B},
			},
			{
				ID:        "restore",
				Title:     restoreChartTitle,
				Tooltip:   restoreTip,
				Unit:      "ms",
				AriaLabel: ariaSummary(restoreP50Label, "ms", hA.restP50, hB.restP50),
				HasData:   hasR50A || hasR95A || hasR50B || hasR95B,
				Series:    []perfChartSeries{r50A, r95A, r50B, r95B},
			},
		}

		view.Charts = charts
		view.ChartData.Compare.BucketMinutes = bucketMin
		if maxH := math.Ceil(maxDur.Hours()); maxH > 0 {
			view.ChartData.Compare.MaxHours = maxH
		}
		view.ChartData.Compare.Charts = make(map[string]perfChartSpec, len(charts))
		for _, c := range charts {
			if c.HasData {
				view.HasSoakData = true
			}
			view.ChartData.Compare.Charts[c.ID] = c
		}

		// Summary table rows for selected profile.
		addRow := func(metric, unit string, va, vb *float64) {
			view.SummaryRows = append(view.SummaryRows, perfTableRow{
				Profile: selected,
				Metric:  metric,
				ValueA:  formatMetricUnit(va, unit),
				ValueB:  formatMetricUnit(vb, unit),
				Delta:   computePerfDelta(va, vb, false),
			})
		}
		addRow("Sync age p95", "ms", hA.syncP95, hB.syncP95)
		addRow(restoreP50Label, "ms", hA.restP50, hB.restP50)
		addRow(restoreP95Label, "ms", hA.restP95, hB.restP95)
		addRow("CPU avg", "pct", hA.cpuAvg, hB.cpuAvg)
		addRow("Peak RSS", "mb", hA.peakRSS, hB.peakRSS)
		addRow("Peak heap", "mb", hA.peakHeap, hB.peakHeap)
	}

	// Large database restore phase breakdown (gate-large-db when present in both runs, or selected profile if it has phase steps).
	phaseProfile := ""
	if inA["gate-large-db"] && inB["gate-large-db"] {
		phaseProfile = "gate-large-db"
	} else if matchedProfile {
		phaseProfile = selected
	}
	if phaseProfile != "" {
		view.LargeDB = buildPerfPhaseBreakdown(phaseProfile, a.Points, b.Points)
	}

	// Benchmark results (fixed-size end-to-end benchmarks linked by deployment ID with explicit provenance).
	buildPerfBenchmarksSection(&view, a.Bench, b.Bench)

	// Copyable Markdown summary for release notes.
	view.CopyMarkdown = buildPerfCopyMarkdown(view)
	return view
}

func buildPerfPhaseBreakdown(profile string, ptsA, ptsB []model.PerfPoint) *perfPhaseBreakdownSection {
	collect := func(pts []model.PerfPoint) (rest, integ, cmp, total, dbSizes []float64, isRV bool) {
		for _, pt := range pts {
			if pt.Profile != profile {
				continue
			}
			if pt.RestoreStepKind == "restore_validate" {
				isRV = true
			}
			if pt.RestoreP50MS != nil {
				rest = append(rest, *pt.RestoreP50MS)
			}
			if pt.IntegrityCheckMS != nil {
				integ = append(integ, *pt.IntegrityCheckMS)
			}
			if pt.CompareMS != nil {
				cmp = append(cmp, *pt.CompareMS)
			}
			if pt.VerifyTotalMS != nil {
				total = append(total, *pt.VerifyTotalMS)
			}
			if pt.DBSizeMB != nil {
				dbSizes = append(dbSizes, *pt.DBSizeMB)
			}
		}
		return
	}
	rA, iA, cA, tA, dbA, rvA := collect(ptsA)
	rB, iB, cB, tB, dbB, rvB := collect(ptsB)

	// Only render the phase breakdown section when we have actual multi-phase timings (integrity_check or compare).
	if len(iA)+len(iB)+len(cA)+len(cB) == 0 {
		return nil
	}

	makePhaseCard := func(key, title, sub string, aVals, bVals []float64) *perfBenchBarCard {
		ma := medianFloat(aVals)
		mb := medianFloat(bVals)
		if ma == nil && mb == nil {
			return nil
		}
		maxV := 0.0
		if ma != nil && *ma > maxV {
			maxV = *ma
		}
		if mb != nil && *mb > maxV {
			maxV = *mb
		}
		var wA, wB float64
		if maxV > 0 {
			if ma != nil {
				wA = math.Round((*ma/maxV)*1000) / 10
			}
			if mb != nil {
				wB = math.Round((*mb/maxV)*1000) / 10
			}
		}
		return &perfBenchBarCard{
			Scenario:      key,
			ScenarioLabel: title,
			Subtitle:      sub,
			Metric:        "duration_ms",
			MetricLabel:   "Wall clock",
			ValueA:        formatMetricUnit(ma, "ms"),
			ValueB:        formatMetricUnit(mb, "ms"),
			WidthA:        wA,
			WidthB:        wB,
			Delta:         computePerfDelta(ma, mb, true),
		}
	}

	restTitle := "Restore"
	restSub := "restore phase · litestream restore only"
	if rvA || rvB || strings.Contains(profile, "manydb") {
		restTitle = "Restore + validate"
		restSub = "combined restore_validate steps"
	}

	var cards []perfBenchBarCard
	for _, c := range []*perfBenchBarCard{
		makePhaseCard("restore", restTitle, restSub, rA, rB),
		makePhaseCard("integrity_check", "Integrity check", "integrity_check phase on the restored copy", iA, iB),
		makePhaseCard("compare", "Compare", "compare phase · logical compare to source", cA, cB),
	} {
		if c != nil {
			cards = append(cards, *c)
		}
	}
	if len(cards) == 0 {
		return nil
	}

	sec := &perfPhaseBreakdownSection{
		Profile: profile,
		Cards:   cards,
	}
	if maxDB := maxFloat(append(dbA, dbB...)); maxDB != nil {
		sec.DBSizeText = formatMetricUnit(maxDB, "mb")
	}
	mTotA, mTotB := medianFloat(tA), medianFloat(tB)
	count := min(len(rA), len(rB))
	if count == 0 {
		count = max(len(rA), len(rB))
	}
	if mTotA != nil && mTotB != nil {
		sec.Subtitle = fmt.Sprintf("median of %d verifications · verification total A %s → B %s", count, formatMetricUnit(mTotA, "ms"), formatMetricUnit(mTotB, "ms"))
	} else {
		sec.Subtitle = fmt.Sprintf("median of %d verifications per run", count)
	}
	return sec
}

func perfBenchScenarioLabel(s string) string {
	switch s {
	case "first_copy":
		return "First copy"
	case "snapshot_restore":
		return "Snapshot restore"
	case "restore_with_updates":
		return "Restore + updates"
	case "url_restore_s3_lists":
		return "URL restore LISTs"
	case "paced_writer":
		return "Paced writer"
	default:
		return strings.ReplaceAll(s, "_", " ")
	}
}

func perfBenchMetricMeta(m string) (label, unit string) {
	switch m {
	case "duration_ms":
		return "Duration", "ms"
	case "cpu_ms":
		return "CPU time", "ms"
	case "peak_rss_mb":
		return "Peak RSS", "mb"
	case "s3_list_requests":
		return "S3 LIST requests", "count"
	case "lag_p95_ms":
		return "Visibility lag p95", "ms"
	default:
		return strings.ReplaceAll(m, "_", " "), ""
	}
}

func buildPerfBenchmarksSection(view *perfComparisonView, benchA, benchB []model.PerfBenchResult) {
	type bKey struct {
		scenario, metric, variant string
	}
	mapA := make(map[bKey]float64, len(benchA))
	mapB := make(map[bKey]float64, len(benchB))
	allKeys := make(map[bKey]struct{})

	for _, r := range benchA {
		k := bKey{r.Scenario, r.Metric, r.Variant}
		mapA[k] = r.Value
		allKeys[k] = struct{}{}
		if view.BenchProvenanceA == "" && r.Provenance != "" {
			view.BenchProvenanceA = r.Provenance
		}
	}
	for _, r := range benchB {
		k := bKey{r.Scenario, r.Metric, r.Variant}
		mapB[k] = r.Value
		allKeys[k] = struct{}{}
		if view.BenchProvenanceB == "" && r.Provenance != "" {
			view.BenchProvenanceB = r.Provenance
		}
	}

	if len(allKeys) > 0 {
		view.HasBenchData = true
	}

	// Headline benchmark cards: First copy, Snapshot restore, Restore + updates (duration_ms, preferring mixed/empty variant).
	findHeadline := func(scenario string) (*float64, *float64) {
		for _, variant := range []string{"mixed", ""} {
			k := bKey{scenario, "duration_ms", variant}
			va, okA := mapA[k]
			vb, okB := mapB[k]
			if okA || okB {
				var pa, pb *float64
				if okA {
					v := va
					pa = &v
				}
				if okB {
					v := vb
					pb = &v
				}
				return pa, pb
			}
		}
		return nil, nil
	}

	for _, sc := range []struct{ id, scenario, label, tip string }{
		{"bench-first-copy", "first_copy", "First copy", "Fixed-size local benchmark: initial full snapshot copy duration."},
		{"bench-snapshot-restore", "snapshot_restore", "Snapshot restore", "Fixed-size local benchmark: single complete snapshot restore duration."},
		{"bench-restore-updates", "restore_with_updates", "Restore + updates", "Fixed-size local benchmark: multi-file restore duration with incremental LTX updates."},
	} {
		pa, pb := findHeadline(sc.scenario)
		delta := computePerfDelta(pa, pb, true)
		card := perfKPICard{
			ID:      sc.id,
			Label:   sc.label,
			Tooltip: sc.tip,
			ValueB:  formatMetricUnit(pb, "ms"),
			Sub:     fmt.Sprintf("A %s → B %s", formatMetricUnit(pa, "ms"), formatMetricUnit(pb, "ms")),
			Delta:   delta,
		}
		if delta.Multiplier >= 1.5 {
			card.ValueMain = fmt.Sprintf("%.1f", delta.Multiplier)
			if delta.Direction == "good" {
				card.ValueUnit = "× faster"
				card.ValueClass = "kpi-good"
			} else {
				card.ValueUnit = "× slower"
				card.ValueClass = "kpi-bad"
			}
		}
		view.BenchCards = append(view.BenchCards, card)
	}

	// Small-multiples horizontal bar cards.
	scenarioOrder := []string{"first_copy", "snapshot_restore", "restore_with_updates", "url_restore_s3_lists", "paced_writer"}
	metricOrder := []string{"duration_ms", "cpu_ms", "peak_rss_mb", "s3_list_requests", "lag_p95_ms"}
	rankOf := func(list []string, v string) int {
		if idx := slices.Index(list, v); idx >= 0 {
			return idx
		}
		return len(list)
	}

	keys := make([]bKey, 0, len(allKeys))
	for k := range allKeys {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if ri, rj := rankOf(scenarioOrder, keys[i].scenario), rankOf(scenarioOrder, keys[j].scenario); ri != rj {
			return ri < rj
		}
		if keys[i].scenario != keys[j].scenario {
			return keys[i].scenario < keys[j].scenario
		}
		if keys[i].variant != keys[j].variant {
			return keys[i].variant < keys[j].variant
		}
		if mi, mj := rankOf(metricOrder, keys[i].metric), rankOf(metricOrder, keys[j].metric); mi != mj {
			return mi < mj
		}
		return keys[i].metric < keys[j].metric
	})

	for _, k := range keys {
		va, okA := mapA[k]
		vb, okB := mapB[k]
		var pa, pb *float64
		if okA {
			v := va
			pa = &v
		}
		if okB {
			v := vb
			pb = &v
		}
		maxV := 0.0
		if okA && va > maxV {
			maxV = va
		}
		if okB && vb > maxV {
			maxV = vb
		}
		var wA, wB float64
		if maxV > 0 {
			if okA {
				wA = math.Round((va/maxV)*1000) / 10
			}
			if okB {
				wB = math.Round((vb/maxV)*1000) / 10
			}
		}
		mLabel, unit := perfBenchMetricMeta(k.metric)
		delta := computePerfDelta(pa, pb, true)
		sub := mLabel
		if k.variant != "" {
			sub += " · " + k.variant
		}
		view.BenchBars = append(view.BenchBars, perfBenchBarCard{
			Scenario:      k.scenario,
			ScenarioLabel: perfBenchScenarioLabel(k.scenario),
			Subtitle:      sub,
			Metric:        k.metric,
			MetricLabel:   mLabel,
			Variant:       k.variant,
			ValueA:        formatMetricUnit(pa, unit),
			ValueB:        formatMetricUnit(pb, unit),
			WidthA:        wA,
			WidthB:        wB,
			Delta:         delta,
		})
		rowMetric := perfBenchScenarioLabel(k.scenario) + " · " + mLabel
		if k.variant != "" {
			rowMetric += " (" + k.variant + ")"
		}
		view.SummaryRows = append(view.SummaryRows, perfTableRow{
			Profile: "benchmark",
			Metric:  rowMetric,
			ValueA:  formatMetricUnit(pa, unit),
			ValueB:  formatMetricUnit(pb, unit),
			Delta:   delta,
		})
	}
}

func buildPerfCopyMarkdown(view perfComparisonView) string {
	if !view.HasPair || view.RunA == nil || view.RunB == nil {
		return ""
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "## Litestream Soak Comparison: %s (`%s`) vs %s (`%s`)\n",
		view.RunA.Ref, view.RunA.ShortSHA, view.RunB.Ref, view.RunB.ShortSHA)
	fmt.Fprintf(&sb, "- Profile: `%s` · Common window: %s (%dm buckets)\n\n",
		view.Profile, view.CommonWindowText, view.BucketMinutes)
	sb.WriteString("| Metric | Baseline (A) | Candidate (B) | Delta |\n")
	sb.WriteString("| --- | --- | --- | --- |\n")
	for _, row := range view.SummaryRows {
		d := "--"
		if row.Delta.HasDelta {
			d = row.Delta.Arrow + " " + row.Delta.Text
		}
		fmt.Fprintf(&sb, "| %s | %s | %s | %s |\n", row.Metric, row.ValueA, row.ValueB, d)
	}
	return sb.String()
}

func buildPerfPickerOptions(runs []model.PerfRun, now time.Time) (active, archived []perfRunOption) {
	for _, r := range runs {
		dur := formatPerfRunDuration(perfRunDuration(r, now))
		ref := perfRunDisplayRef(r)
		short := trimSHA(r.LitestreamSHA)
		if len(short) > 8 {
			short = short[:8]
		}
		head := fmt.Sprintf("#%d · %s", r.DeploymentID, ref)
		if short != "" && !strings.Contains(ref, short) {
			head += " · " + short
		}
		if r.EndedAt == nil {
			label := fmt.Sprintf("%s · %s · running", head, dur)
			active = append(active, perfRunOption{DeploymentID: r.DeploymentID, Label: label, Active: true})
		} else {
			label := fmt.Sprintf("%s · %s · ended %s", head, dur, r.EndedAt.UTC().Format("Jan 2"))
			archived = append(archived, perfRunOption{DeploymentID: r.DeploymentID, Label: label, Active: false})
		}
	}
	return active, archived
}

func defaultPerfSelection(runs []model.PerfRun) (int, int) {
	var bRun *model.PerfRun
	for i := range runs {
		if runs[i].Source == "main" && len(runs[i].Profiles) > 0 {
			bRun = &runs[i]
			break
		}
	}
	if bRun == nil && len(runs) > 0 {
		bRun = &runs[0]
	}
	if bRun == nil {
		return 0, 0
	}
	for i := range runs {
		if runs[i].DeploymentID != bRun.DeploymentID && runs[i].LitestreamSHA != bRun.LitestreamSHA {
			return runs[i].DeploymentID, bRun.DeploymentID
		}
	}
	return 0, bRun.DeploymentID
}

func (a *API) loadPerfComparison(r *http.Request) (perfComparePageData, int, error) {
	now := time.Now().UTC()
	runs, err := a.db.ListPerfRuns(60)
	if err != nil {
		return perfComparePageData{}, http.StatusInternalServerError, err
	}
	activeOpts, archivedOpts := buildPerfPickerOptions(runs, now)
	data := perfComparePageData{
		ActiveOptions:   activeOpts,
		ArchivedOptions: archivedOpts,
	}

	rawA := strings.TrimSpace(r.URL.Query().Get("a"))
	rawB := strings.TrimSpace(r.URL.Query().Get("b"))
	profile := strings.TrimSpace(r.URL.Query().Get("profile"))

	if rawA == "" && rawB == "" {
		defA, defB := defaultPerfSelection(runs)
		data.SelectedA = defA
		data.SelectedB = defB
		data.APIURL = "/api/perf/runs"
		return data, http.StatusOK, nil
	}

	idA, errA := strconv.Atoi(rawA)
	idB, errB := strconv.Atoi(rawB)
	if rawA == "" || rawB == "" || errA != nil || errB != nil || idA <= 0 || idB <= 0 {
		return data, http.StatusBadRequest, fmt.Errorf("a and b must be positive numeric deployment IDs")
	}
	data.SelectedA = idA
	data.SelectedB = idB
	data.SwapURL = fmt.Sprintf("/ui/compare?a=%d&b=%d", idB, idA)
	data.APIURL = fmt.Sprintf("/api/perf/compare?a=%d&b=%d", idA, idB)
	if profile != "" {
		data.SwapURL += "&profile=" + profile
		data.APIURL += "&profile=" + profile
	}

	if idA == idB {
		data.BannerWarn = fmt.Sprintf("Baseline (A) and Candidate (B) are both deployment #%d. Select two distinct runs to compare.", idA)
		return data, http.StatusOK, nil
	}

	runA, err := a.db.GetPerfRun(idA)
	if err != nil {
		return data, http.StatusInternalServerError, err
	}
	runB, err := a.db.GetPerfRun(idB)
	if err != nil {
		return data, http.StatusInternalServerError, err
	}
	if runA == nil || runB == nil {
		data.BannerWarn = fmt.Sprintf("Deployment not found (A=#%d found=%v, B=#%d found=%v).", idA, runA != nil, idB, runB != nil)
		return data, http.StatusOK, nil
	}

	ptsA, err := a.db.ListPerfPoints(idA, "")
	if err != nil {
		return data, http.StatusInternalServerError, err
	}
	ptsB, err := a.db.ListPerfPoints(idB, "")
	if err != nil {
		return data, http.StatusInternalServerError, err
	}
	benchA, err := a.db.ListPerfBenchResults(idA)
	if err != nil {
		return data, http.StatusInternalServerError, err
	}
	benchB, err := a.db.ListPerfBenchResults(idB)
	if err != nil {
		return data, http.StatusInternalServerError, err
	}

	var metering []model.MeteringWindow
	for _, src := range []string{runA.Source, runB.Source} {
		if mws, err := a.db.ListMeteringWindows(src); err == nil {
			metering = append(metering, mws...)
		}
	}

	comp := buildPerfComparison(
		perfCompareInput{Run: *runA, Points: ptsA, Bench: benchA},
		perfCompareInput{Run: *runB, Points: ptsB, Bench: benchB},
		profile,
		metering,
		now,
	)
	data.Comparison = comp
	if !comp.HasSoakData && !comp.HasBenchData {
		data.BannerWarn = "No perf history or benchmark results recorded for these runs yet."
	}
	return data, http.StatusOK, nil
}

func (a *API) handleComparePage(w http.ResponseWriter, r *http.Request) {
	data, status, err := a.loadPerfComparison(r)
	if err != nil {
		http.Error(w, err.Error(), status)
		return
	}
	renderHTML(w, "compare", data)
}

func (a *API) handleListPerfRuns(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n <= 0 || n > 200 {
			respondError(w, r, http.StatusBadRequest, err, "limit must be between 1 and 200")
			return
		}
		limit = n
	}
	runs, err := a.db.ListPerfRuns(limit)
	if err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to list perf runs")
		return
	}
	writeAPIJSON(w, map[string]any{"runs": runs})
}

func (a *API) handleGetPerfCompare(w http.ResponseWriter, r *http.Request) {
	data, status, err := a.loadPerfComparison(r)
	if err != nil {
		respondError(w, r, status, err, err.Error())
		return
	}
	writeAPIJSON(w, map[string]any{
		"warning":    data.BannerWarn,
		"comparison": data.Comparison,
	})
}

type ingestPerfBenchmarksRequest struct {
	DeploymentID int                     `json:"deployment_id"`
	Provenance   string                  `json:"provenance"`
	Results      []model.PerfBenchResult `json:"results"`
}

func (a *API) handleIngestPerfBenchmarks(w http.ResponseWriter, r *http.Request) {
	var req ingestPerfBenchmarksRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		respondError(w, r, http.StatusBadRequest, err, "invalid JSON payload")
		return
	}
	if req.DeploymentID <= 0 || len(req.Results) == 0 {
		respondError(w, r, http.StatusBadRequest, nil, "deployment_id and non-empty results are required")
		return
	}
	run, err := a.db.GetPerfRun(req.DeploymentID)
	if err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to look up deployment")
		return
	}
	if run == nil {
		respondError(w, r, http.StatusNotFound, nil, fmt.Sprintf("deployment #%d not found", req.DeploymentID))
		return
	}
	if err := a.db.UpsertPerfBenchResults(req.DeploymentID, req.Provenance, req.Results); err != nil {
		respondError(w, r, http.StatusBadRequest, err, err.Error())
		return
	}
	saved, err := a.db.ListPerfBenchResults(req.DeploymentID)
	if err != nil {
		respondError(w, r, http.StatusInternalServerError, err, "failed to read saved benchmark results")
		return
	}
	writeAPIJSON(w, map[string]any{
		"deployment_id": req.DeploymentID,
		"count":         len(saved),
		"results":       saved,
	})
}

func meteringWindowOverlaps(mw model.MeteringWindow, source string, start time.Time, end *time.Time) bool {
	if mw.Source != "" && source != "" && mw.Source != source {
		return false
	}
	if end != nil && mw.StartedAt.After(*end) {
		return false
	}
	if mw.EndedAt != nil && mw.EndedAt.Before(start) {
		return false
	}
	return true
}
