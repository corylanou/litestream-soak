package orchestrator

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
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
	ProfilesCSV  string `json:"profiles_csv,omitempty"`
	ShortSHA     string `json:"short_sha,omitempty"`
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
	CommitURL     string     `json:"commit_url"`
	WorkerURL     string     `json:"worker_url,omitempty"`
}

type perfProfileOption struct {
	Name   string `json:"name"`
	Active bool   `json:"active"`
}

type perfDeltaView struct {
	HasDelta   bool    `json:"has_delta"`
	Pct        float64 `json:"pct"`
	Multiplier float64 `json:"multiplier,omitempty"`
	Direction  string  `json:"direction"` // "good", "bad", "flat"
	Tone       string  `json:"tone"`      // "tone-good", "tone-bad", "tone-flat"
	Num        string  `json:"num"`       // e.g. "3.8×", "19%", "—"
	Word       string  `json:"word"`      // e.g. "faster", "lower", "higher", "about the same"
	Text       string  `json:"text"`      // e.g. "3.8× faster", "19% lower", "about the same"
	SRText     string  `json:"sr_text"`
}

type CompareHeadline struct {
	ID      string        `json:"id"`
	Label   string        `json:"label"`
	WinName string        `json:"-"` // short phrase for verdict, e.g. "restore", "first copy", "CPU", "memory"
	Num     string        `json:"num"`
	Word    string        `json:"word"`
	Tone    string        `json:"tone"`
	Values  string        `json:"values"`
	Context string        `json:"context"`
	Delta   perfDeltaView `json:"delta"`
}

type compareBarRow struct {
	Name      string        `json:"name"`
	Sub       string        `json:"sub,omitempty"`
	ValueA    string        `json:"value_a"`
	ValueB    string        `json:"value_b"`
	WidthA    float64       `json:"width_a"`
	WidthB    float64       `json:"width_b"`
	Change    string        `json:"change"`
	Tone      string        `json:"tone"`
	AriaLabel string        `json:"aria_label"`
	Delta     perfDeltaView `json:"delta"`
}

type compareFact struct {
	Label string `json:"label"`
	Value string `json:"value"`
	Sub   string `json:"sub"`
}

type compareChartPoint struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
}

type compareChartDataSpec struct {
	Unit string              `json:"unit"` // "%", "MB", "s"
	A    []compareChartPoint `json:"a"`
	B    []compareChartPoint `json:"b"`
}

type perfCompareChartPayload struct {
	Compare struct {
		Hours  float64                         `json:"hours"`
		A      string                          `json:"a"`
		B      string                          `json:"b"`
		Charts map[string]compareChartDataSpec `json:"charts"`
	} `json:"compare"`
}

type compareChartCard struct {
	ID        string        `json:"id"`
	Title     string        `json:"title"`
	Note      string        `json:"note"`
	StatLabel string        `json:"stat_label"`
	ValueA    string        `json:"value_a"`
	ValueB    string        `json:"value_b"`
	Change    string        `json:"change"`
	Tone      string        `json:"tone"`
	AriaLabel string        `json:"aria_label"`
	HasData   bool          `json:"has_data"`
	Delta     perfDeltaView `json:"delta"`
}

type comparePhaseSection struct {
	Profile     string          `json:"profile"`
	DBSizeText  string          `json:"db_size_text,omitempty"`
	Subtitle    string          `json:"subtitle"`
	Rows        []compareBarRow `json:"rows"`
	TotalValues string          `json:"total_values,omitempty"`
	TotalChange string          `json:"total_change,omitempty"`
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

type perfSuggestedPair struct {
	Label string `json:"label"`
	URL   string `json:"url"`
}

type perfComparisonView struct {
	HasPair            bool                    `json:"has_pair"`
	HasSharedProfile   bool                    `json:"has_shared_profile"`
	NoSharedProfileMsg string                  `json:"no_shared_profile_msg,omitempty"`
	SuggestedPairs     []perfSuggestedPair     `json:"suggested_pairs,omitempty"`
	RunA               *perfRunSummary         `json:"run_a,omitempty"`
	RunB               *perfRunSummary         `json:"run_b,omitempty"`
	Profile            string                  `json:"profile"`
	ProfileOptions     []perfProfileOption     `json:"profile_options,omitempty"`
	BucketMinutes      int                     `json:"bucket_minutes"`
	CommonWindowText   string                  `json:"common_window_text"`
	CommonWindowShort  string                  `json:"common_window_short"`
	CommonBuckets      int                     `json:"common_buckets"`
	Verdict            string                  `json:"verdict"`
	Caveat             string                  `json:"caveat"`
	Headlines          []CompareHeadline       `json:"headlines,omitempty"`
	BenchRows          []compareBarRow         `json:"bench_rows,omitempty"`
	SteadyCharts       []compareChartCard      `json:"steady_charts,omitempty"`
	VerifyCharts       []compareChartCard      `json:"verify_charts,omitempty"`
	Facts              []compareFact           `json:"facts,omitempty"`
	LargeDB            *comparePhaseSection    `json:"large_db,omitempty"`
	ChartData          perfCompareChartPayload `json:"chart_data"`
	HasSoakData        bool                    `json:"has_soak_data"`
	HasBenchData       bool                    `json:"has_bench_data"`
	Checks             perfChecksSummary       `json:"checks"`
	CopyMarkdown       string                  `json:"copy_markdown"`
	GeneratedAt        time.Time               `json:"generated_at"`
}

type perfComparePageData struct {
	ActiveOptions   []perfRunOption
	ArchivedOptions []perfRunOption
	SelectedA       int
	SelectedB       int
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
			return short8(ref)
		}
		return ref
	}
	switch {
	case strings.HasPrefix(r.Source, "rcbase-"):
		if s := short8(r.LitestreamSHA); s != "" {
			return "baseline " + s
		}
		return "baseline"
	case strings.HasPrefix(r.Source, "rc-"):
		if s := short8(r.LitestreamSHA); s != "" {
			return "rc " + s
		}
		return "rc"
	default:
		if lbl := strings.TrimSpace(sourceLabel(r.Source)); lbl != "" {
			return lbl
		}
		return short8(r.LitestreamSHA)
	}
}

func short8(s string) string {
	s = strings.TrimSpace(s)
	if len(s) > 8 {
		return s[:8]
	}
	return s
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

func formatCommonWindowShort(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	hours := d.Hours()
	if hours >= 1 {
		if math.Abs(hours-math.Round(hours)) < 0.1 {
			return fmt.Sprintf("%.0f h", math.Round(hours))
		}
		return fmt.Sprintf("%.1f h", hours)
	}
	mins := int(math.Round(d.Minutes()))
	if mins < 1 {
		return "<1 min"
	}
	return fmt.Sprintf("%d min", mins)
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
	if active {
		statusLabel = "running"
	}
	return perfRunSummary{
		DeploymentID:  r.DeploymentID,
		Source:        r.Source,
		Ref:           perfRunDisplayRef(r),
		LitestreamSHA: r.LitestreamSHA,
		ShortSHA:      short8(r.LitestreamSHA),
		GitSHA:        r.GitSHA,
		StartedAt:     r.StartedAt,
		EndedAt:       r.EndedAt,
		Active:        active,
		DurationText:  formatPerfRunDuration(perfRunDuration(r, now)),
		StatusLabel:   statusLabel,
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

// computePerfDelta evaluates candidate (b) against baseline (a) where lower is better.
// |pct| < 5% reads "about the same" in muted tone; ratio >= 1.5 uses N.N× faster / slower.
func computePerfDelta(a, b *float64, useMultiplier bool) perfDeltaView {
	if a == nil || b == nil || *a <= 0 {
		return perfDeltaView{
			Direction: "flat",
			Tone:      "tone-flat",
			Num:       "—",
			Text:      "—",
		}
	}
	va, vb := *a, *b
	pct := ((vb - va) / va) * 100.0
	absPct := math.Abs(pct)

	if absPct < perfDeltaNoisePct {
		return perfDeltaView{
			HasDelta:  true,
			Pct:       pct,
			Direction: "flat",
			Tone:      "tone-flat",
			Num:       "≈",
			Word:      "about the same",
			Text:      "about the same",
			SRText:    "about the same as baseline",
		}
	}

	if useMultiplier && vb > 0 {
		if va/vb >= 1.5 {
			mult := va / vb
			return perfDeltaView{
				HasDelta:   true,
				Pct:        pct,
				Multiplier: mult,
				Direction:  "good",
				Tone:       "tone-good",
				Num:        fmt.Sprintf("%.1f×", mult),
				Word:       "faster",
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
				Tone:       "tone-bad",
				Num:        fmt.Sprintf("%.1f×", mult),
				Word:       "slower",
				Text:       fmt.Sprintf("%.1f× slower", mult),
				SRText:     fmt.Sprintf("%.1f times slower than baseline", mult),
			}
		}
	}

	if pct < 0 {
		word := "lower"
		if useMultiplier {
			word = "faster"
		}
		return perfDeltaView{
			HasDelta:  true,
			Pct:       pct,
			Direction: "good",
			Tone:      "tone-good",
			Num:       fmt.Sprintf("%.0f%%", absPct),
			Word:      word,
			Text:      fmt.Sprintf("%.0f%% %s", absPct, word),
			SRText:    fmt.Sprintf("%.0f percent %s than baseline", absPct, word),
		}
	}

	word := "higher"
	if useMultiplier {
		word = "slower"
	}
	return perfDeltaView{
		HasDelta:  true,
		Pct:       pct,
		Direction: "bad",
		Tone:      "tone-bad",
		Num:       fmt.Sprintf("%.0f%%", absPct),
		Word:      word,
		Text:      fmt.Sprintf("%.0f%% %s", absPct, word),
		SRText:    fmt.Sprintf("%.0f percent %s than baseline", absPct, word),
	}
}

// buildCompareTitle returns a clean factual H1 title: "<RefB> (<ShortSHAB>) vs <RefA> (<ShortSHAA>)".
func buildCompareTitle(runA, runB perfRunSummary) string {
	fmtRun := func(r perfRunSummary) string {
		label := strings.TrimSpace(r.Ref)
		if r.ShortSHA != "" && !strings.Contains(label, r.ShortSHA) {
			if label == "" {
				return r.ShortSHA
			}
			return fmt.Sprintf("%s (%s)", label, r.ShortSHA)
		}
		return label
	}
	return fmt.Sprintf("%s vs %s", fmtRun(runB), fmtRun(runA))
}

type bucketAgg struct {
	cpuSum, cpuN         float64
	rssMax, rssN         float64
	syncP95Sum, syncP95N float64
	restP50Vals          []float64
	dbSizeMax, dbSizeN   float64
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
		if pt.SyncP95MS != nil {
			agg.syncP95Sum += *pt.SyncP95MS
			agg.syncP95N++
		}
		if pt.RestoreP50MS != nil {
			agg.restP50Vals = append(agg.restP50Vals, *pt.RestoreP50MS)
		}
		if pt.DBSizeMB != nil {
			if agg.dbSizeN == 0 || *pt.DBSizeMB > agg.dbSizeMax {
				agg.dbSizeMax = *pt.DBSizeMB
			}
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
		return "—"
	}
	val := *v
	switch unit {
	case "pct":
		return fmt.Sprintf("%.1f%%", val)
	case "mb":
		if val >= 1024 {
			return fmt.Sprintf("%.1f GB", val/1024.0)
		}
		return fmt.Sprintf("%.0f MB", math.Round(val))
	case "ms":
		if val >= 60000 {
			return fmt.Sprintf("%.1f min", val/60000.0)
		}
		if val >= 10000 {
			return fmt.Sprintf("%.0f s", val/1000.0)
		}
		if val >= 1000 {
			return fmt.Sprintf("%.1f s", val/1000.0)
		}
		return fmt.Sprintf("%.0f ms", val)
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

func makeBarRow(name, sub, refA, refB, unit string, va, vb *float64, scaleMax float64, useMult bool) compareBarRow {
	d := computePerfDelta(va, vb, useMult)
	valA := formatMetricUnit(va, unit)
	valB := formatMetricUnit(vb, unit)
	maxV := scaleMax
	if maxV <= 0 {
		if va != nil && *va > maxV {
			maxV = *va
		}
		if vb != nil && *vb > maxV {
			maxV = *vb
		}
	}
	var wA, wB float64
	if maxV > 0 {
		if va != nil {
			wA = math.Round((*va/maxV)*1000) / 10
		}
		if vb != nil {
			wB = math.Round((*vb/maxV)*1000) / 10
		}
	}
	return compareBarRow{
		Name:      name,
		Sub:       sub,
		ValueA:    valA,
		ValueB:    valB,
		WidthA:    wA,
		WidthB:    wB,
		Change:    d.Text,
		Tone:      d.Tone,
		AriaLabel: fmt.Sprintf("%s: %s %s, %s %s, %s", name, refA, valA, refB, valB, d.Text),
		Delta:     d,
	}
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

	// Profiles & selection.
	orderedProfiles, inA, inB := orderCompareProfiles(a.Run.Profiles, b.Run.Profiles)
	var sharedProfiles []string
	for _, p := range orderedProfiles {
		if inA[p] && inB[p] {
			sharedProfiles = append(sharedProfiles, p)
		}
	}
	selected := strings.TrimSpace(requestedProfile)
	if selected == "" || !(inA[selected] && inB[selected]) {
		if len(sharedProfiles) > 0 {
			selected = sharedProfiles[0]
		} else {
			selected = ""
		}
	}
	view.Profile = selected
	view.HasSharedProfile = len(sharedProfiles) > 0
	for _, p := range sharedProfiles {
		view.ProfileOptions = append(view.ProfileOptions, perfProfileOption{Name: p, Active: p == selected})
	}

	// Clean factual title (no generated verdict prose).
	view.Verdict = buildCompareTitle(runA, runB)

	// Common window & bucket width.
	durA := perfRunDuration(a.Run, now)
	durB := perfRunDuration(b.Run, now)
	commonDur := min(durA, durB)
	bucketMin := perfBucketWidthMinutes(max(durA, durB))
	view.BucketMinutes = bucketMin
	view.CommonWindowText = formatPerfRunDuration(commonDur)
	view.CommonWindowShort = formatCommonWindowShort(commonDur)
	commonHours := math.Round(commonDur.Hours()*100) / 100
	if commonHours <= 0 {
		commonHours = 1
	}

	// Benchmark lookup (first_copy, snapshot_restore, restore_with_updates).
	type bKey struct{ scenario, metric, variant string }
	bMapA := make(map[bKey]float64, len(a.Bench))
	bMapB := make(map[bKey]float64, len(b.Bench))
	for _, r := range a.Bench {
		bMapA[bKey{r.Scenario, r.Metric, r.Variant}] = r.Value
	}
	for _, r := range b.Bench {
		bMapB[bKey{r.Scenario, r.Metric, r.Variant}] = r.Value
	}
	if len(bMapA) > 0 || len(bMapB) > 0 {
		view.HasBenchData = true
	}
	findBench := func(scenario, metric string) (*float64, *float64) {
		for _, variant := range []string{"mixed", ""} {
			k := bKey{scenario, metric, variant}
			va, okA := bMapA[k]
			vb, okB := bMapB[k]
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

	fcA, fcB := findBench("first_copy", "duration_ms")
	srA, srB := findBench("snapshot_restore", "duration_ms")
	ruA, ruB := findBench("restore_with_updates", "duration_ms")

	if !view.HasSharedProfile {
		profsAStr := "no recorded profiles"
		if len(a.Run.Profiles) > 0 {
			profsAStr = strings.Join(a.Run.Profiles, ", ")
		}
		profsBStr := "no recorded profiles"
		if len(b.Run.Profiles) > 0 {
			profsBStr = strings.Join(b.Run.Profiles, ", ")
		}
		view.NoSharedProfileMsg = fmt.Sprintf("No shared soak profile: #%d ran %s; #%d ran %s.", a.Run.DeploymentID, profsAStr, b.Run.DeploymentID, profsBStr)
		if fcA != nil || fcB != nil {
			view.BenchRows = append(view.BenchRows, makeBarRow("First copy", "initial snapshot to empty replica", runA.Ref, runB.Ref, "ms", fcA, fcB, 0, true))
		}
		if srA != nil || srB != nil {
			view.BenchRows = append(view.BenchRows, makeBarRow("Snapshot restore", "single full snapshot", runA.Ref, runB.Ref, "ms", srA, srB, 0, true))
		}
		if ruA != nil || ruB != nil {
			view.BenchRows = append(view.BenchRows, makeBarRow("Restore with updates", "snapshot plus incremental LTX files", runA.Ref, runB.Ref, "ms", ruA, ruB, 0, true))
		}
		view.CopyMarkdown = buildPerfCopyMarkdown(view)
		return view
	}

	// Count checks over common window.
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

	// Bucket points & compute common-window stats.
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

	type summaryStats struct {
		cpuMean, rssMax, restMed, syncMed, dbMax *float64
	}
	extractStats := func(buckets map[int]*bucketAgg) summaryStats {
		var cpus, rsss, rests, syncs, dbs []float64
		for idx, agg := range buckets {
			if idx > commonLimitIdx {
				continue
			}
			if agg.cpuN > 0 {
				cpus = append(cpus, agg.cpuSum/agg.cpuN)
			}
			if agg.rssN > 0 {
				rsss = append(rsss, agg.rssMax)
			}
			if m := medianFloat(agg.restP50Vals); m != nil {
				rests = append(rests, *m)
			}
			if agg.syncP95N > 0 {
				syncs = append(syncs, agg.syncP95Sum/agg.syncP95N)
			}
			if agg.dbSizeN > 0 {
				dbs = append(dbs, agg.dbSizeMax)
			}
		}
		return summaryStats{
			cpuMean: avgFloat(cpus),
			rssMax:  maxFloat(rsss),
			restMed: medianFloat(rests),
			syncMed: medianFloat(syncs),
			dbMax:   maxFloat(dbs),
		}
	}
	stA := extractStats(bucketsA)
	stB := extractStats(bucketsB)

	// Large DB phase section (rendered only when both runs have gate-large-db data).
	var largeRestA, largeRestB *float64
	var largeDBSizeText string
	if inA["gate-large-db"] && inB["gate-large-db"] {
		sec, rA, rB := buildLargeDBPhaseSection(runA.Ref, runB.Ref, a.Points, b.Points)
		view.LargeDB = sec
		largeRestA, largeRestB = rA, rB
		if sec != nil {
			largeDBSizeText = sec.DBSizeText
		}
	}

	// 4 giant headline numbers per v2 spec.
	// Prefer the controlled snapshot restore benchmark (no S3/internet jitter) when both runs have it.
	var restHeadlineA, restHeadlineB *float64
	var restContext string
	if srA != nil && srB != nil {
		restHeadlineA, restHeadlineB = srA, srB
		restContext = "snapshot restore benchmark"
	} else if largeRestA != nil && largeRestB != nil {
		restHeadlineA, restHeadlineB = largeRestA, largeRestB
		restContext = largeDBSizeText + " database"
	} else if stA.restMed != nil && stB.restMed != nil {
		restHeadlineA, restHeadlineB = stA.restMed, stB.restMed
		if stB.dbMax != nil {
			restContext = fmt.Sprintf("%s · %s", formatMetricUnit(stB.dbMax, "mb"), selected)
		} else {
			restContext = selected + " restore p50"
		}
	} else {
		restHeadlineA, restHeadlineB = srA, srB
		restContext = "snapshot restore benchmark"
	}

	makeHeadline := func(id, label, winName, unit, ctx string, va, vb *float64, useMult bool) CompareHeadline {
		d := computePerfDelta(va, vb, useMult)
		if unit == "pct" && va != nil && vb != nil && math.Abs(*vb-*va) < 1.0 {
			d = perfDeltaView{
				HasDelta:  true,
				Pct:       d.Pct,
				Direction: "flat",
				Tone:      "tone-flat",
				Num:       "≈",
				Word:      "about the same",
				Text:      "about the same",
				SRText:    "about the same",
			}
		}
		return CompareHeadline{
			ID:      id,
			Label:   label,
			WinName: winName,
			Num:     d.Num,
			Word:    d.Word,
			Tone:    d.Tone,
			Values:  fmt.Sprintf("%s → %s", formatMetricUnit(va, unit), formatMetricUnit(vb, unit)),
			Context: ctx,
			Delta:   d,
		}
	}

	view.Headlines = []CompareHeadline{
		makeHeadline("restore", "Restore speed", "restore", "ms", strings.TrimSpace(restContext), restHeadlineA, restHeadlineB, true),
		makeHeadline("first-copy", "First copy", "first copy", "ms", "fixed-size benchmark", fcA, fcB, true),
		makeHeadline("cpu", "Steady CPU", "CPU", "pct", view.CommonWindowShort+" average", stA.cpuMean, stB.cpuMean, false),
		makeHeadline("rss", "Peak memory", "memory", "mb", "RSS high-water mark", stA.rssMax, stB.rssMax, false),
	}

	failuresB := view.Checks.FailedB + view.Checks.AbortedB

	// Single muted caveat line (zero banners).
	var caveatParts []string
	if runB.Active {
		caveatParts = append(caveatParts, "Candidate still soaking")
	}
	if runA.Active {
		caveatParts = append(caveatParts, "Baseline still soaking")
	}
	caveatParts = append(caveatParts, view.CommonWindowShort+" common window")
	if selected != "" {
		caveatParts = append(caveatParts, selected)
	}
	if !runA.Active && runA.EndedAt != nil {
		caveatParts = append(caveatParts, "baseline archived "+runA.EndedAt.UTC().Format("Jan 2"))
	}
	if a.Run.GitSHA != "" && b.Run.GitSHA != "" && a.Run.GitSHA != b.Run.GitSHA {
		caveatParts = append(caveatParts, fmt.Sprintf("harness %s vs %s", short8(a.Run.GitSHA), short8(b.Run.GitSHA)))
	}
	for _, mw := range metering {
		if meteringWindowOverlaps(mw, a.Run.Source, a.Run.StartedAt, a.Run.EndedAt) ||
			meteringWindowOverlaps(mw, b.Run.Source, b.Run.StartedAt, b.Run.EndedAt) {
			caveatParts = append(caveatParts, "metering proxy active")
			break
		}
	}
	view.Caveat = strings.Join(caveatParts, " · ")

	// Hero horizontal before/after bars ("Restore speed and first copy").
	if largeRestA != nil && largeRestB != nil {
		sub := "gate-large-db"
		if largeDBSizeText != "" {
			sub = largeDBSizeText + " · gate-large-db"
		}
		view.BenchRows = append(view.BenchRows, makeBarRow("Large database restore", sub, runA.Ref, runB.Ref, "ms", largeRestA, largeRestB, 0, true))
	}
	if fcA != nil || fcB != nil {
		view.BenchRows = append(view.BenchRows, makeBarRow("First copy", "initial snapshot to empty replica", runA.Ref, runB.Ref, "ms", fcA, fcB, 0, true))
	}
	if srA != nil || srB != nil {
		view.BenchRows = append(view.BenchRows, makeBarRow("Snapshot restore", "single full snapshot", runA.Ref, runB.Ref, "ms", srA, srB, 0, true))
	}
	if ruA != nil || ruB != nil {
		view.BenchRows = append(view.BenchRows, makeBarRow("Restore with updates", "snapshot plus incremental LTX files", runA.Ref, runB.Ref, "ms", ruA, ruB, 0, true))
	}

	// Verification & sync freshness 3-fact strip.
	failA := view.Checks.FailedA + view.Checks.AbortedA
	failNote := "no verification failures in either run"
	if failA > 0 || failuresB > 0 {
		failNote = fmt.Sprintf("%s %d · %s %d", runA.Ref, failA, runB.Ref, failuresB)
	}
	syncDelta := computePerfDelta(stA.syncMed, stB.syncMed, false)
	view.Facts = []compareFact{
		{
			Label: "Verifications passed",
			Value: fmt.Sprintf("%d of %d → %d of %d", view.Checks.PassedA, view.Checks.TotalA, view.Checks.PassedB, view.Checks.TotalB),
			Sub:   fmt.Sprintf("%s → %s · common window", runA.Ref, runB.Ref),
		},
		{
			Label: "Failed or aborted",
			Value: fmt.Sprintf("%d → %d", failA, failuresB),
			Sub:   failNote,
		},
		{
			Label: "Sync age p95",
			Value: fmt.Sprintf("%s → %s", formatMetricUnit(stA.syncMed, "ms"), formatMetricUnit(stB.syncMed, "ms")),
			Sub:   syncDelta.Text,
		},
	}

	// Build 4 single-metric 2-line charts trimmed to common window.
	buildPoints := func(buckets map[int]*bucketAgg, scale float64, fn func(*bucketAgg) *float64) []compareChartPoint {
		var keys []int
		for idx := range buckets {
			if idx <= commonLimitIdx {
				keys = append(keys, idx)
			}
		}
		sort.Ints(keys)
		pts := make([]compareChartPoint, 0, len(keys))
		for _, idx := range keys {
			v := fn(buckets[idx])
			if v == nil {
				continue
			}
			hrs := math.Round((float64(idx*bucketMin)/60.0)*1000) / 1000
			if hrs > commonHours {
				continue
			}
			pts = append(pts, compareChartPoint{
				X: hrs,
				Y: math.Round((*v*scale)*1000) / 1000,
			})
		}
		return pts
	}

	cpuPtsA := buildPoints(bucketsA, 1, func(g *bucketAgg) *float64 {
		if g.cpuN == 0 {
			return nil
		}
		v := g.cpuSum / g.cpuN
		return &v
	})
	cpuPtsB := buildPoints(bucketsB, 1, func(g *bucketAgg) *float64 {
		if g.cpuN == 0 {
			return nil
		}
		v := g.cpuSum / g.cpuN
		return &v
	})
	rssPtsA := buildPoints(bucketsA, 1, func(g *bucketAgg) *float64 {
		if g.rssN == 0 {
			return nil
		}
		v := g.rssMax
		return &v
	})
	rssPtsB := buildPoints(bucketsB, 1, func(g *bucketAgg) *float64 {
		if g.rssN == 0 {
			return nil
		}
		v := g.rssMax
		return &v
	})
	restPtsA := buildPoints(bucketsA, 0.001, func(g *bucketAgg) *float64 { return medianFloat(g.restP50Vals) })
	restPtsB := buildPoints(bucketsB, 0.001, func(g *bucketAgg) *float64 { return medianFloat(g.restP50Vals) })
	syncPtsA := buildPoints(bucketsA, 0.001, func(g *bucketAgg) *float64 {
		if g.syncP95N == 0 {
			return nil
		}
		v := g.syncP95Sum / g.syncP95N
		return &v
	})
	syncPtsB := buildPoints(bucketsB, 0.001, func(g *bucketAgg) *float64 {
		if g.syncP95N == 0 {
			return nil
		}
		v := g.syncP95Sum / g.syncP95N
		return &v
	})

	isManyDB := strings.Contains(selected, "manydb")
	for _, pt := range a.Points {
		if pt.Profile == selected && pt.RestoreStepKind == "restore_validate" {
			isManyDB = true
			break
		}
	}
	restoreChartNote := "p50 per verification · restore step only"
	if isManyDB {
		restoreChartNote = "p50 per verification · restore + validate steps"
	}

	makeChartCard := func(id, title, note, statLabel, unit string, va, vb *float64, hasData, useMult bool) compareChartCard {
		d := computePerfDelta(va, vb, useMult)
		sA := formatMetricUnit(va, unit)
		sB := formatMetricUnit(vb, unit)
		return compareChartCard{
			ID:        id,
			Title:     title,
			Note:      note,
			StatLabel: statLabel,
			ValueA:    sA,
			ValueB:    sB,
			Change:    d.Text,
			Tone:      d.Tone,
			AriaLabel: fmt.Sprintf("%s over %s. %s %s %s, %s %s %s: %s.", title, view.CommonWindowShort, runA.Ref, statLabel, sA, runB.Ref, statLabel, sB, d.Text),
			HasData:   hasData,
			Delta:     d,
		}
	}

	if matchedProfile {
		cpuHas := len(cpuPtsA) > 0 || len(cpuPtsB) > 0
		rssHas := len(rssPtsA) > 0 || len(rssPtsB) > 0
		restHas := len(restPtsA) > 0 || len(restPtsB) > 0
		syncHas := len(syncPtsA) > 0 || len(syncPtsB) > 0
		view.HasSoakData = cpuHas || rssHas || restHas || syncHas

		view.SteadyCharts = []compareChartCard{
			makeChartCard("cpu", "Steady-state CPU", fmt.Sprintf("percent of one core · %d-minute average", bucketMin), "mean", "pct", stA.cpuMean, stB.cpuMean, cpuHas, false),
			makeChartCard("rss", "RSS memory", fmt.Sprintf("resident set size · %d-minute peak", bucketMin), "max", "mb", stA.rssMax, stB.rssMax, rssHas, false),
		}
		view.VerifyCharts = []compareChartCard{
			makeChartCard("restore", "Restore wall time", restoreChartNote, "median", "ms", stA.restMed, stB.restMed, restHas, true),
			makeChartCard("sync", "Sync age", "p95 · time since last successful sync", "median", "ms", stA.syncMed, stB.syncMed, syncHas, false),
		}

		view.ChartData.Compare.Hours = commonHours
		view.ChartData.Compare.A = runA.Ref
		view.ChartData.Compare.B = runB.Ref
		view.ChartData.Compare.Charts = map[string]compareChartDataSpec{
			"cpu":     {Unit: "%", A: cpuPtsA, B: cpuPtsB},
			"rss":     {Unit: "MB", A: rssPtsA, B: rssPtsB},
			"restore": {Unit: "s", A: restPtsA, B: restPtsB},
			"sync":    {Unit: "s", A: syncPtsA, B: syncPtsB},
		}
	}

	view.CopyMarkdown = buildPerfCopyMarkdown(view)
	return view
}

func buildLargeDBPhaseSection(refA, refB string, ptsA, ptsB []model.PerfPoint) (*comparePhaseSection, *float64, *float64) {
	collect := func(pts []model.PerfPoint) (rest, integ, cmp, total, dbs []float64) {
		for _, pt := range pts {
			if pt.Profile != "gate-large-db" {
				continue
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
				dbs = append(dbs, *pt.DBSizeMB)
			}
		}
		return
	}
	rA, iA, cA, tA, dbA := collect(ptsA)
	rB, iB, cB, tB, dbB := collect(ptsB)
	mrA, mrB := medianFloat(rA), medianFloat(rB)
	miA, miB := medianFloat(iA), medianFloat(iB)
	mcA, mcB := medianFloat(cA), medianFloat(cB)
	if mrA == nil || mrB == nil {
		return nil, mrA, mrB
	}
	// Shared scale across all phase rows.
	var sharedMax float64
	for _, p := range []*float64{mrA, mrB, miA, miB, mcA, mcB} {
		if p != nil && *p > sharedMax {
			sharedMax = *p
		}
	}
	rows := []compareBarRow{
		makeBarRow("restore", "download and rebuild the database", refA, refB, "ms", mrA, mrB, sharedMax, true),
	}
	if miA != nil || miB != nil {
		rows = append(rows, makeBarRow("integrity_check", "PRAGMA integrity_check on the restored file", refA, refB, "ms", miA, miB, sharedMax, true))
	}
	if mcA != nil || mcB != nil {
		rows = append(rows, makeBarRow("compare", "row-level compare against the source", refA, refB, "ms", mcA, mcB, sharedMax, true))
	}
	dbText := ""
	if maxDB := maxFloat(append(dbA, dbB...)); maxDB != nil {
		dbText = formatMetricUnit(maxDB, "mb")
	}
	count := min(len(rA), len(rB))
	subParts := []string{"gate-large-db"}
	if dbText != "" {
		subParts = append(subParts, dbText)
	}
	subParts = append(subParts, fmt.Sprintf("median of %d verifications per run", count), "all phases share one scale.")
	sec := &comparePhaseSection{
		Profile:    "gate-large-db",
		DBSizeText: dbText,
		Subtitle:   strings.Join(subParts, " · "),
		Rows:       rows,
	}
	if mtA, mtB := medianFloat(tA), medianFloat(tB); mtA != nil && mtB != nil {
		td := computePerfDelta(mtA, mtB, true)
		sec.TotalValues = fmt.Sprintf("%s → %s", formatMetricUnit(mtA, "ms"), formatMetricUnit(mtB, "ms"))
		sec.TotalChange = td.Text
	}
	return sec, mrA, mrB
}

func buildPerfCopyMarkdown(view perfComparisonView) string {
	if !view.HasPair || view.RunA == nil || view.RunB == nil {
		return ""
	}
	var sb strings.Builder
	fmt.Fprintf(&sb, "### %s\n", view.Verdict)
	if view.Caveat != "" {
		fmt.Fprintf(&sb, "_%s_\n\n", view.Caveat)
	}
	fmt.Fprintf(&sb, "| Metric | %s (%s) | %s (%s) | Change |\n",
		view.RunA.Ref, view.RunA.ShortSHA, view.RunB.Ref, view.RunB.ShortSHA)
	sb.WriteString("| --- | --- | --- | --- |\n")
	for _, h := range view.Headlines {
		parts := strings.SplitN(h.Values, " → ", 2)
		va, vb := h.Values, ""
		if len(parts) == 2 {
			va, vb = parts[0], parts[1]
		}
		fmt.Fprintf(&sb, "| %s | %s | %s | %s |\n", h.Label, va, vb, h.Delta.Text)
	}
	for _, r := range view.BenchRows {
		fmt.Fprintf(&sb, "| %s | %s | %s | %s |\n", r.Name, r.ValueA, r.ValueB, r.Change)
	}
	return sb.String()
}

func perfRunFleetTag(profiles []string) string {
	if len(profiles) == 0 {
		return ""
	}
	sentinelCount := 0
	for _, p := range profiles {
		if strings.HasPrefix(p, "sentinel-") {
			sentinelCount++
		}
	}
	if sentinelCount >= 2 && sentinelCount == len(profiles) {
		return "sentinels"
	}
	if len(profiles) == 1 {
		return profiles[0]
	}
	if len(profiles) == 2 {
		return profiles[0] + "+" + profiles[1]
	}
	if sentinelCount >= 2 {
		return "sentinels"
	}
	return fmt.Sprintf("%s +%d", profiles[0], len(profiles)-1)
}

func sharedProfilesBetween(a, b model.PerfRun) []string {
	if len(a.Profiles) == 0 || len(b.Profiles) == 0 {
		return nil
	}
	setA := make(map[string]bool, len(a.Profiles))
	for _, p := range a.Profiles {
		setA[p] = true
	}
	var shared []string
	for _, p := range perfFleetProfileOrder {
		if setA[p] {
			for _, bp := range b.Profiles {
				if bp == p {
					shared = append(shared, p)
					break
				}
			}
		}
	}
	if len(shared) > 0 {
		return shared
	}
	for _, bp := range b.Profiles {
		if setA[bp] {
			shared = append(shared, bp)
		}
	}
	sort.Strings(shared)
	return shared
}

func buildPerfPickerOptions(runs []model.PerfRun, now time.Time) (active, archived []perfRunOption) {
	for _, r := range runs {
		ref := perfRunDisplayRef(r)
		short := short8(r.LitestreamSHA)
		dur := formatPerfRunDuration(perfRunDuration(r, now))
		fleet := perfRunFleetTag(r.Profiles)
		parts := []string{ref}
		if short != "" && !strings.Contains(ref, short) {
			parts = append(parts, short)
		}
		if fleet != "" {
			parts = append(parts, fleet)
		}
		parts = append(parts, dur)
		profilesCSV := strings.Join(r.Profiles, ",")
		if r.EndedAt == nil {
			parts = append(parts, fmt.Sprintf("running (#%d)", r.DeploymentID))
			active = append(active, perfRunOption{DeploymentID: r.DeploymentID, Label: strings.Join(parts, " · "), ProfilesCSV: profilesCSV, ShortSHA: short, Active: true})
		} else {
			parts = append(parts, fmt.Sprintf("archived (#%d)", r.DeploymentID))
			archived = append(archived, perfRunOption{DeploymentID: r.DeploymentID, Label: strings.Join(parts, " · "), ProfilesCSV: profilesCSV, ShortSHA: short, Active: false})
		}
	}
	return active, archived
}

// defaultPerfSelection picks the newest pair of runs (baseline A, candidate B) that
// share at least one soak profile, preferring different Litestream SHAs.
func defaultPerfSelection(runs []model.PerfRun) (int, int) {
	// Pass 1: newest pair sharing >=1 profile with different Litestream SHAs.
	for i := 0; i < len(runs); i++ {
		for j := i + 1; j < len(runs); j++ {
			if runs[i].LitestreamSHA != runs[j].LitestreamSHA && len(sharedProfilesBetween(runs[i], runs[j])) > 0 {
				// Put older/baseline as A and newer/candidate as B (or v0.5.x tag as A).
				return orderDefaultPair(runs[j], runs[i])
			}
		}
	}
	// Pass 2: newest pair sharing >=1 profile (even if same SHA).
	for i := 0; i < len(runs); i++ {
		for j := i + 1; j < len(runs); j++ {
			if len(sharedProfilesBetween(runs[i], runs[j])) > 0 {
				return orderDefaultPair(runs[j], runs[i])
			}
		}
	}
	return 0, 0
}

func orderDefaultPair(older, newer model.PerfRun) (int, int) {
	// Prefer a tagged release or rcbase- as Baseline (A), and candidate/main as Candidate (B).
	if strings.HasPrefix(newer.Source, "rcbase-") || (strings.HasPrefix(newer.LitestreamRef, "v") && !strings.HasPrefix(older.LitestreamRef, "v")) {
		return newer.DeploymentID, older.DeploymentID
	}
	return older.DeploymentID, newer.DeploymentID
}

func findSuggestedPairs(runs []model.PerfRun, runA, runB model.PerfRun) []perfSuggestedPair {
	var out []perfSuggestedPair
	seen := make(map[string]bool)
	addSuggestion := func(target model.PerfRun) {
		for _, cand := range runs {
			if cand.DeploymentID == target.DeploymentID {
				continue
			}
			shared := sharedProfilesBetween(target, cand)
			if len(shared) == 0 {
				continue
			}
			// Prefer a different SHA first; if none, take any match.
			if cand.LitestreamSHA == target.LitestreamSHA {
				continue
			}
			aID, bID := orderDefaultPair(cand, target)
			key := fmt.Sprintf("%d:%d", aID, bID)
			if seen[key] {
				return
			}
			seen[key] = true
			prof := shared[0]
			out = append(out, perfSuggestedPair{
				Label: fmt.Sprintf("#%d (%s) vs #%d (%s) · %s", aID, perfRunDisplayRef(findRunByID(runs, aID)), bID, perfRunDisplayRef(findRunByID(runs, bID)), prof),
				URL:   fmt.Sprintf("/ui/compare?a=%d&b=%d&profile=%s", aID, bID, prof),
			})
			return
		}
	}
	addSuggestion(runA)
	addSuggestion(runB)
	return out
}

func findRunByID(runs []model.PerfRun, id int) model.PerfRun {
	for _, r := range runs {
		if r.DeploymentID == id {
			return r
		}
	}
	return model.PerfRun{DeploymentID: id}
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

	var idA, idB int
	if rawA == "" && rawB == "" {
		defA, defB := defaultPerfSelection(runs)
		if defA == 0 || defB == 0 {
			data.APIURL = "/api/perf/runs"
			return data, http.StatusOK, nil
		}
		idA, idB = defA, defB
	} else {
		var errA, errB error
		idA, errA = strconv.Atoi(rawA)
		idB, errB = strconv.Atoi(rawB)
		if rawA == "" || rawB == "" || errA != nil || errB != nil || idA <= 0 || idB <= 0 {
			return data, http.StatusBadRequest, fmt.Errorf("a and b must be positive numeric deployment IDs")
		}
	}
	data.SelectedA = idA
	data.SelectedB = idB
	data.APIURL = fmt.Sprintf("/api/perf/compare?a=%d&b=%d", idA, idB)
	if profile != "" {
		data.APIURL += "&profile=" + profile
	}

	if idA == idB {
		data.BannerWarn = fmt.Sprintf("Baseline and Candidate are both deployment #%d — pick two distinct runs", idA)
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
		data.BannerWarn = fmt.Sprintf("Deployment not found (A=#%d, B=#%d)", idA, idB)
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
	if !comp.HasSharedProfile {
		comp.SuggestedPairs = findSuggestedPairs(runs, *runA, *runB)
	}
	if comp.RunA != nil {
		if wid := a.db.FindWorkerIDForRun(runA.Source, comp.Profile); wid != "" {
			comp.RunA.WorkerURL = "/ui/workers/" + url.PathEscape(wid)
		}
	}
	if comp.RunB != nil {
		if wid := a.db.FindWorkerIDForRun(runB.Source, comp.Profile); wid != "" {
			comp.RunB.WorkerURL = "/ui/workers/" + url.PathEscape(wid)
		}
	}
	data.Comparison = comp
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
