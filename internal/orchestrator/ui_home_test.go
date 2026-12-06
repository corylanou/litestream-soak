package orchestrator

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/corylanou/litestream-soak/internal/model"
	"github.com/corylanou/litestream-soak/internal/reporting"
)

func TestBuildAttentionItemsFlagsStaleHeartbeats(t *testing.T) {
	t.Parallel()

	staleAt := time.Now().UTC().Add(-30 * time.Minute)
	freshAt := time.Now().UTC().Add(-10 * time.Second)
	workers := []homeWorker{
		{Worker: model.Worker{ID: "w-stale", Name: "w-stale", Status: model.WorkerRunning, LastHeartbeatAt: &staleAt}},
		{Worker: model.Worker{ID: "w-fresh", Name: "w-fresh", Status: model.WorkerRunning, LastHeartbeatAt: &freshAt}},
	}

	items := buildAttentionItems("main", diagnosisSnapshot{}, homeSummary{TotalWorkers: 2, HealthyWorkers: 2}, workers, nil, nil, "", "", failureClassificationContext{})

	var staleItem *attentionItem
	for i := range items {
		if strings.Contains(items[i].Title, "stale heartbeat") {
			staleItem = &items[i]
		}
	}
	if staleItem == nil {
		t.Fatalf("no stale-heartbeat attention item in %+v", items)
	}
	if staleItem.Severity != "warn" {
		t.Fatalf("stale heartbeat severity = %q, want warn", staleItem.Severity)
	}
	if !strings.Contains(staleItem.Detail, "w-stale") {
		t.Fatalf("stale heartbeat detail %q should name w-stale", staleItem.Detail)
	}
	if strings.Contains(staleItem.Detail, "w-fresh") {
		t.Fatalf("stale heartbeat detail %q must not name w-fresh", staleItem.Detail)
	}
}

func TestBuildAttentionItemsPrioritizesDormantFleetCondition(t *testing.T) {
	t.Parallel()

	rollout := &DeploymentRolloutResponse{
		Deployment:          model.Deployment{Source: "pr-155"},
		Status:              "needs_attention",
		TotalWorkers:        2,
		DormantWorkers:      2,
		AttentionWorkers:    2,
		DormantFleetAlert:   true,
		GraceWindowExceeded: true,
	}
	workers := []homeWorker{
		{Worker: model.Worker{ID: "pr-155-a", Name: "pr-155-a", Status: model.WorkerDormant}},
		{Worker: model.Worker{ID: "pr-155-b", Name: "pr-155-b", Status: model.WorkerDormant}},
	}

	items := buildAttentionItems(
		"pr-155",
		diagnosisSnapshot{},
		homeSummary{TotalWorkers: 2, AttentionWorkers: 2},
		workers,
		rollout,
		nil,
		"",
		"",
		failureClassificationContext{},
	)
	if len(items) != 1 {
		t.Fatalf("items = %+v, want one dormant fleet item without generic duplicates", items)
	}
	item := items[0]
	if item.Severity != "bad" {
		t.Fatalf("Severity = %q, want bad", item.Severity)
	}
	if !strings.Contains(item.Title+" "+item.Detail, "zero soak coverage") {
		t.Fatalf("item = %+v, want zero soak coverage", item)
	}
	actions := make(map[string]string)
	for _, action := range item.Actions {
		actions[action.Label] = action.URL
	}
	if actions["Workers"] != "/api/workers?source=pr-155" {
		t.Fatalf("Workers URL = %q, want source-specific URL", actions["Workers"])
	}
	if actions["Rollout"] != "/api/deployments/latest?source=pr-155" {
		t.Fatalf("Rollout URL = %q, want source-specific URL", actions["Rollout"])
	}
	if actions["Alerts"] != "/api/alerts" {
		t.Fatalf("Alerts URL = %q, want /api/alerts", actions["Alerts"])
	}

	inactive := *rollout
	inactive.DormantFleetAlert = false
	inactive.GraceWindowExceeded = false
	inactiveItems := buildAttentionItems(
		"pr-155",
		diagnosisSnapshot{},
		homeSummary{},
		nil,
		&inactive,
		nil,
		"",
		"",
		failureClassificationContext{},
	)
	for _, inactiveItem := range inactiveItems {
		if strings.Contains(inactiveItem.Title+" "+inactiveItem.Detail, "zero soak coverage") {
			t.Fatalf("inactive items retained dormant fleet condition: %+v", inactiveItems)
		}
	}
}

func TestHomeBodyRendersStalestHeartbeatState(t *testing.T) {
	t.Parallel()

	staleHeartbeatAt := time.Now().UTC().Add(-24 * time.Hour)
	staleRuntimeAt := staleHeartbeatAt.Add(-time.Hour)
	cases := []struct {
		name         string
		kpis         homeKPIs
		wantBad      bool
		wantTornDown bool
	}{
		{
			name: "passed fleet",
			kpis: homeKPIs{
				FleetPassed:        true,
				StalestHeartbeatAt: &staleHeartbeatAt,
				StalestRuntimeAt:   &staleRuntimeAt,
			},
			wantTornDown: true,
		},
		{
			name: "running stale fleet",
			kpis: homeKPIs{
				StalestHeartbeatAt: &staleHeartbeatAt,
				StalestRuntimeAt:   &staleRuntimeAt,
			},
			wantBad: true,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var body bytes.Buffer
			if err := uiTemplates.ExecuteTemplate(&body, "home_body", homePageData{KPIs: tc.kpis}); err != nil {
				t.Fatalf("ExecuteTemplate(home_body) error = %v", err)
			}
			rendered := body.String()
			tile := homeKPITile(t, rendered, "Stalest heartbeat")
			if tc.wantBad && !strings.Contains(tile, "status-bad") {
				t.Fatalf("stalest-heartbeat tile = %q, want status-bad", tile)
			}
			if !tc.wantBad && strings.Contains(tile, "status-bad") {
				t.Fatalf("stalest-heartbeat tile = %q, want no status-bad", tile)
			}
			if tc.wantTornDown && !strings.Contains(tile, "torn down") {
				t.Fatalf("stalest-heartbeat tile = %q, want torn-down note", tile)
			}
		})
	}
}

func TestHomeBodyRendersVolumeGCSkippedStateAsWarning(t *testing.T) {
	t.Parallel()

	var body bytes.Buffer
	data := homePageData{
		Events: []model.Event{{
			EventType: volumeGCEventUnexpectedState,
			Message:   "Skipped stale unattached worker volume in unexpected state",
			CreatedAt: time.Now().UTC(),
		}},
	}
	if err := uiTemplates.ExecuteTemplate(&body, "home_body", data); err != nil {
		t.Fatalf("ExecuteTemplate(home_body) error = %v", err)
	}
	if rendered := body.String(); !strings.Contains(rendered, `badge badge-warn">volume_gc_skipped_state</span>`) {
		t.Fatalf("rendered home body does not mark skipped volume GC event as warning: %s", rendered)
	}
}

func homeKPITile(t *testing.T, rendered, label string) string {
	t.Helper()

	start := strings.Index(rendered, `<div class="kpi-label">`+label)
	if start < 0 {
		t.Fatalf("rendered home body missing KPI label %q", label)
	}
	rest := rendered[start:]
	end := strings.Index(rest, "\n      </div>")
	if end < 0 {
		t.Fatalf("rendered home body missing end of KPI %q: %s", label, rest[:min(500, len(rest))])
	}
	return rest[:end+len("\n      </div>")]
}

func TestBuildHomePageDataTreatsStoppedSuccessArchiveAsPassed(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	source := "pr-1312"
	completedAt := time.Now().UTC().Add(-30 * time.Minute)
	for _, workerID := range []string{"worker-pr-1312-low", "worker-pr-1312-high"} {
		createTestWorker(t, db, model.Worker{
			ID:            workerID,
			Name:          workerID,
			Status:        model.WorkerStopped,
			Source:        source,
			GitSHA:        "sha-pr",
			LitestreamSHA: "litestream-pr",
			PRNumber:      1312,
			ProfileName:   "low-volume",
			ProfileConfig: "{}",
		})
		mustRecordVerification(t, db, &model.Verification{
			WorkerID:    workerID,
			StartedAt:   completedAt.Add(-15 * time.Second),
			CompletedAt: &completedAt,
			Status:      "passed",
			CheckType:   "integrity",
			Passed:      true,
		})
	}
	if _, err := db.RecordRunArchive(&model.RunArchive{
		DeploymentID:  1312,
		Source:        source,
		ArchiveType:   "success",
		GitSHA:        "sha-pr",
		LitestreamSHA: "litestream-pr",
		Status:        "stable",
		Summary:       "PR #1312 completed a clean soak.",
		Payload:       `{"rollout":{"status":"stable"}}`,
		ArchivedAt:    completedAt,
	}); err != nil {
		t.Fatalf("RecordRunArchive() error = %v", err)
	}

	api := NewAPI(db, nil, nil, nil, nil, nil)
	request := httptest.NewRequest(http.MethodGet, "/ui?source=pr-1312", nil)
	data, err := api.buildHomePageData(request)
	if err != nil {
		t.Fatalf("buildHomePageData() error = %v", err)
	}

	if data.Summary.AttentionWorkers != 0 {
		t.Fatalf("AttentionWorkers = %d, want 0", data.Summary.AttentionWorkers)
	}
	if data.Summary.HealthyWorkers != 0 {
		t.Fatalf("HealthyWorkers = %d, want 0 (torn-down workers are not active fleet)", data.Summary.HealthyWorkers)
	}
	if data.Summary.TotalWorkers != 0 {
		t.Fatalf("TotalWorkers = %d, want 0 (active-only count)", data.Summary.TotalWorkers)
	}
	if !data.KPIs.FleetPassed {
		t.Fatal("FleetPassed = false, want true")
	}
	if len(data.Attention) != 0 {
		t.Fatalf("Attention = %+v, want none", data.Attention)
	}
	for _, worker := range data.Workers {
		if !worker.CompletedSuccess {
			t.Fatalf("worker %s CompletedSuccess = false, want true", worker.Worker.ID)
		}
		if homeWorkerNeedsAttention(worker) {
			t.Fatalf("worker %s needs attention, want passed", worker.Worker.ID)
		}
	}
	foundSourceCard := false
	for _, card := range data.ActiveSources {
		if card.Source != source {
			continue
		}
		foundSourceCard = true
		if card.Attention != 0 {
			t.Fatalf("source card attention = %d, want 0", card.Attention)
		}
		if !card.Passed {
			t.Fatal("source card Passed = false, want true")
		}
	}
	if !foundSourceCard {
		t.Fatalf("source card for %s not found in %+v", source, data.ActiveSources)
	}

	var body bytes.Buffer
	if err := uiTemplates.ExecuteTemplate(&body, "home_body", data); err != nil {
		t.Fatalf("ExecuteTemplate(home_body) error = %v", err)
	}
	rendered := body.String()
	if !strings.Contains(rendered, "Passed") || !strings.Contains(rendered, "clean soak, torn down") {
		t.Fatalf("rendered home body missing passed state: %s", rendered[:min(500, len(rendered))])
	}
	if strings.Contains(rendered, "row-bad") {
		t.Fatalf("rendered home body includes row-bad for completed success: %s", rendered[:min(500, len(rendered))])
	}
}

func TestHomeBodyRendersPassedComparisonWithoutDeltas(t *testing.T) {
	t.Parallel()

	data := homePageData{
		ReleaseComparison: &DeploymentComparisonResponse{
			BaseSource:     "main",
			HeadSource:     "pr-1312",
			ComparisonKind: "cross_source",
			Verdict:        "passed",
			Summary:        "PR #1312 passed a clean soak and was torn down on success.",
			PassDelta:      -7,
			FailDelta:      -2,
			Head: DeploymentScorecard{
				Deployment: model.Deployment{Source: "pr-1312", PRNumber: 1312},
			},
			Base: &DeploymentScorecard{
				Deployment: model.Deployment{Source: "main"},
			},
		},
	}

	var body bytes.Buffer
	if err := uiTemplates.ExecuteTemplate(&body, "home_body", data); err != nil {
		t.Fatalf("ExecuteTemplate(home_body) error = %v", err)
	}
	rendered := body.String()
	for _, want := range []string{
		"v-better",
		"PR #1312 passed its soak",
		"completed &amp; torn down",
		"badge-good",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("rendered home body missing %q: %s", want, rendered[:min(700, len(rendered))])
		}
	}
	for _, unwanted := range []string{
		"insufficient_data",
		"pass <strong>-7</strong>",
		"fail <strong>-2</strong>",
		"pass delta: -7",
		"fail delta: -2",
	} {
		if strings.Contains(rendered, unwanted) {
			t.Fatalf("rendered home body includes %q: %s", unwanted, rendered[:min(1200, len(rendered))])
		}
	}
}

func TestBuildHomePageDataTreatsStoppedSourceAsRetired(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	source := "pr-1313"
	completedAt := time.Now().UTC().Add(-30 * time.Minute)
	createTestWorker(t, db, model.Worker{
		ID:            "worker-pr-1313-low",
		Name:          "worker-pr-1313-low",
		Status:        model.WorkerStopped,
		Source:        source,
		GitSHA:        "sha-pr",
		LitestreamSHA: "litestream-pr",
		PRNumber:      1313,
		ProfileName:   "low-volume",
		ProfileConfig: "{}",
	})
	mustRecordVerification(t, db, &model.Verification{
		WorkerID:    "worker-pr-1313-low",
		StartedAt:   completedAt.Add(-15 * time.Second),
		CompletedAt: &completedAt,
		Status:      "passed",
		CheckType:   "integrity",
		Passed:      true,
	})

	staleHeartbeat := time.Now().UTC().Add(-72 * time.Hour)
	createTestWorker(t, db, model.Worker{
		ID:              "worker-pr-1313-failed",
		Name:            "worker-pr-1313-failed",
		Status:          model.WorkerFailed,
		Source:          source,
		GitSHA:          "sha-pr",
		LitestreamSHA:   "litestream-pr",
		PRNumber:        1313,
		ProfileName:     "high-volume",
		ProfileConfig:   "{}",
		LastHeartbeatAt: &staleHeartbeat,
	})

	api := NewAPI(db, nil, nil, nil, nil, nil)
	request := httptest.NewRequest(http.MethodGet, "/ui?source=pr-1313", nil)
	data, err := api.buildHomePageData(request)
	if err != nil {
		t.Fatalf("buildHomePageData() error = %v", err)
	}

	if len(data.Attention) != 0 {
		t.Fatalf("Attention = %d items, want none on a retired source (got %+v)", len(data.Attention), data.Attention[0])
	}
	if data.Summary.AttentionWorkers != 0 {
		t.Fatalf("AttentionWorkers = %d, want 0 (stopped is an intentional terminal state)", data.Summary.AttentionWorkers)
	}
	if !data.Summary.Retired {
		t.Fatal("Summary.Retired = false, want true for an all-stopped source without a success archive")
	}
	if data.Summary.CompletedSuccess {
		t.Fatal("Summary.CompletedSuccess = true, want false without a success archive")
	}
	for _, item := range data.Attention {
		if strings.Contains(item.Title, "need attention") {
			t.Fatalf("retired source rendered attention item %q", item.Title)
		}
	}
	var selectedCard *homeSourceCard
	for i := range data.ActiveSources {
		if data.ActiveSources[i].Source == source {
			selectedCard = &data.ActiveSources[i]
		}
	}
	if selectedCard == nil {
		t.Fatal("selected retired source missing from tab cards")
	}
	if !selectedCard.Retired {
		t.Fatal("selected retired source card not marked Retired")
	}

	var body bytes.Buffer
	if err := uiTemplates.ExecuteTemplate(&body, "home_body", data); err != nil {
		t.Fatalf("ExecuteTemplate(home_body) error = %v", err)
	}
	tile := homeKPITile(t, body.String(), "Fleet health")
	if !strings.Contains(tile, "Retired") {
		t.Fatalf("fleet-health tile = %q, want Retired state", tile)
	}
	if strings.Contains(tile, "kpi-bad") {
		t.Fatalf("fleet-health tile = %q, must not render red on a retired page", tile)
	}
}

func TestBuildHomePageDataTagsCorrelatedS3TransportFailureEnvironmental(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	createTestWorker(t, db, model.Worker{
		ID:            "worker-main-high",
		Name:          "worker-main-high",
		Status:        model.WorkerRunning,
		Source:        "main",
		GitSHA:        "sha-main",
		LitestreamSHA: "litestream-main",
		ProfileName:   "high-volume",
		ProfileConfig: "{}",
	})
	createTestWorker(t, db, model.Worker{
		ID:            "worker-pr-1302-high",
		Name:          "worker-pr-1302-high",
		Status:        model.WorkerRunning,
		Source:        "pr-1302",
		GitSHA:        "sha-pr",
		LitestreamSHA: "litestream-pr",
		PRNumber:      1302,
		ProfileName:   "high-volume",
		ProfileConfig: "{}",
	})
	mainWorker, err := db.GetWorker("worker-main-high")
	if err != nil {
		t.Fatalf("GetWorker(main) error = %v", err)
	}
	prWorker, err := db.GetWorker("worker-pr-1302-high")
	if err != nil {
		t.Fatalf("GetWorker(pr) error = %v", err)
	}

	mainPassAt := mainWorker.CreatedAt.Add(time.Minute).UTC()
	prPassAt := prWorker.CreatedAt.Add(time.Minute).UTC()
	mainFailAt := mainPassAt.Add(10 * time.Minute)
	prFailAt := mainFailAt.Add(5 * time.Minute)
	transportErr := `wait for sync: sync returned 500: sync database: replica sync: operation error S3: PutObject, https response error StatusCode: 0, RequestID: , request send failed: unexpected EOF`
	mustRecordVerification(t, db, &model.Verification{
		WorkerID:    mainWorker.ID,
		StartedAt:   mainPassAt.Add(-15 * time.Second),
		CompletedAt: &mainPassAt,
		Status:      "passed",
		CheckType:   "integrity",
		Passed:      true,
	})
	mustRecordVerification(t, db, &model.Verification{
		WorkerID:    prWorker.ID,
		StartedAt:   prPassAt.Add(-15 * time.Second),
		CompletedAt: &prPassAt,
		Status:      "passed",
		CheckType:   "integrity",
		Passed:      true,
	})
	mustRecordVerification(t, db, &model.Verification{
		WorkerID:     mainWorker.ID,
		StartedAt:    mainFailAt.Add(-15 * time.Second),
		CompletedAt:  &mainFailAt,
		Status:       "failed",
		CheckType:    "integrity",
		Passed:       false,
		ErrorMessage: transportErr,
	})
	mustRecordVerification(t, db, &model.Verification{
		WorkerID:     prWorker.ID,
		StartedAt:    prFailAt.Add(-15 * time.Second),
		CompletedAt:  &prFailAt,
		Status:       "failed",
		CheckType:    "integrity",
		Passed:       false,
		ErrorMessage: transportErr,
	})

	api := NewAPI(db, nil, nil, nil, nil, nil)
	request := httptest.NewRequest(http.MethodGet, "/ui?source=pr-1302", nil)
	data, err := api.buildHomePageData(request)
	if err != nil {
		t.Fatalf("buildHomePageData() error = %v", err)
	}

	if data.KPIs.Failures24h != 1 {
		t.Fatalf("Failures24h = %d, want 1", data.KPIs.Failures24h)
	}
	if data.KPIs.EnvironmentalFailures24h != 1 {
		t.Fatalf("EnvironmentalFailures24h = %d, want 1", data.KPIs.EnvironmentalFailures24h)
	}
	if data.KPIs.ActionableFailures24h != 0 {
		t.Fatalf("ActionableFailures24h = %d, want 0", data.KPIs.ActionableFailures24h)
	}
	if data.Spotlight == nil {
		t.Fatal("Spotlight = nil, want environmental failure")
	}
	if data.Spotlight.FailureCategory != "environmental" {
		t.Fatalf("FailureCategory = %q, want environmental", data.Spotlight.FailureCategory)
	}
	if data.Spotlight.FailureSeverity != "warn" {
		t.Fatalf("FailureSeverity = %q, want warn", data.Spotlight.FailureSeverity)
	}

	var s3Item *attentionItem
	for i := range data.Attention {
		if strings.Contains(data.Attention[i].Title, "S3 degraded") {
			s3Item = &data.Attention[i]
			break
		}
	}
	if s3Item == nil {
		t.Fatalf("attention items = %+v, want S3 degraded item", data.Attention)
	}
	if s3Item.Severity != "warn" {
		t.Fatalf("S3 item severity = %q, want warn", s3Item.Severity)
	}
	if !strings.Contains(s3Item.Detail, "main branch") || !strings.Contains(s3Item.Detail, "PR #1302") {
		t.Fatalf("S3 item detail = %q, want both fleet names", s3Item.Detail)
	}
}

func TestBuildHomePageDataSplitsRampUpFailures(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	createTestWorker(t, db, model.Worker{
		ID:            "worker-pr-1305-low",
		Name:          "worker-pr-1305-low",
		Status:        model.WorkerRunning,
		Source:        "pr-1305",
		GitSHA:        "sha-pr",
		LitestreamSHA: "litestream-pr",
		PRNumber:      1305,
		ProfileName:   "low-volume",
		ProfileConfig: "{}",
	})
	worker, err := db.GetWorker("worker-pr-1305-low")
	if err != nil {
		t.Fatalf("GetWorker() error = %v", err)
	}
	failedAt := worker.CreatedAt.Add(30 * time.Minute).UTC()
	mustRecordVerification(t, db, &model.Verification{
		WorkerID:     worker.ID,
		StartedAt:    failedAt.Add(-15 * time.Second),
		CompletedAt:  &failedAt,
		Status:       "failed",
		CheckType:    "integrity",
		Passed:       false,
		ErrorMessage: `validation failed (exit 1): unexpected EOF reading stdout`,
	})

	api := NewAPI(db, nil, nil, nil, nil, nil)
	request := httptest.NewRequest(http.MethodGet, "/ui?source=pr-1305", nil)
	data, err := api.buildHomePageData(request)
	if err != nil {
		t.Fatalf("buildHomePageData() error = %v", err)
	}

	if data.KPIs.Failures24h != 1 {
		t.Fatalf("Failures24h = %d, want 1", data.KPIs.Failures24h)
	}
	if data.KPIs.RampUpFailures24h != 1 {
		t.Fatalf("RampUpFailures24h = %d, want 1", data.KPIs.RampUpFailures24h)
	}
	if data.KPIs.ActionableFailures24h != 0 {
		t.Fatalf("ActionableFailures24h = %d, want 0", data.KPIs.ActionableFailures24h)
	}
	if data.Spotlight == nil {
		t.Fatal("Spotlight = nil, want ramp-up failure")
	}
	if data.Spotlight.FailureCategory != "ramp-up" {
		t.Fatalf("FailureCategory = %q, want ramp-up", data.Spotlight.FailureCategory)
	}
	if data.Spotlight.FailureSeverity != "warn" {
		t.Fatalf("FailureSeverity = %q, want warn", data.Spotlight.FailureSeverity)
	}
}

func TestBuildHomePageDataKeepsFixtureFailuresVisible(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	createTestWorker(t, db, model.Worker{
		ID:            "worker-main-fixture-disk",
		Name:          "worker-main-fixture-disk",
		Status:        model.WorkerDegraded,
		Source:        "main",
		GitSHA:        "sha-main",
		LitestreamSHA: "litestream-main",
		ProfileName:   "low-volume",
		ProfileConfig: "{}",
	})

	failedAt := time.Now().UTC().Add(-time.Minute)
	mustRecordVerification(t, db, &model.Verification{
		WorkerID:     "worker-main-fixture-disk",
		StartedAt:    failedAt.Add(-15 * time.Second),
		CompletedAt:  &failedAt,
		Status:       "failed",
		CheckType:    "integrity",
		Passed:       false,
		ErrorMessage: "sync database: db sync: stage-write ltx file: disk full: write header",
		FailureClassification: &reporting.FailureClassification{
			Stage:     "disk_capacity",
			Signature: "soak_fixture_disk_exhausted",
		},
	})

	api := NewAPI(db, nil, nil, nil, nil, nil)
	request := httptest.NewRequest(http.MethodGet, "/ui?source=main", nil)
	data, err := api.buildHomePageData(request)
	if err != nil {
		t.Fatalf("buildHomePageData() error = %v", err)
	}

	if data.KPIs.Failures24h != 1 {
		t.Fatalf("Failures24h = %d, want 1", data.KPIs.Failures24h)
	}
	if data.KPIs.FixtureFailures24h != 1 {
		t.Fatalf("FixtureFailures24h = %d, want 1", data.KPIs.FixtureFailures24h)
	}
	if data.KPIs.ActionableFailures24h != 0 {
		t.Fatalf("ActionableFailures24h = %d, want 0", data.KPIs.ActionableFailures24h)
	}
	if !data.KPIs.HasPassRate || data.KPIs.PassRatePct != 0 {
		t.Fatalf("PassRate = (has=%t, value=%v), want visible 0%% failure", data.KPIs.HasPassRate, data.KPIs.PassRatePct)
	}
	if data.Spotlight == nil {
		t.Fatal("Spotlight = nil, want fixture failure")
	}
	if data.Spotlight.FailureCategory != "soak-fixture" {
		t.Fatalf("FailureCategory = %q, want soak-fixture", data.Spotlight.FailureCategory)
	}
	if data.Spotlight.FailureSeverity != "warn" {
		t.Fatalf("FailureSeverity = %q, want warn", data.Spotlight.FailureSeverity)
	}
	if data.Spotlight.ProbableSubsystem != "Soak fixture disk consumption" {
		t.Fatalf("ProbableSubsystem = %q, want Soak fixture disk consumption", data.Spotlight.ProbableSubsystem)
	}
}

func TestBuildHomePageDataEscalatesRampUpAfterDeadline(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	createTestWorker(t, db, model.Worker{
		ID:            "worker-pr-1305-stuck",
		Name:          "worker-pr-1305-stuck",
		Status:        model.WorkerRunning,
		Source:        "pr-1305",
		GitSHA:        "sha-pr",
		LitestreamSHA: "litestream-pr",
		PRNumber:      1305,
		ProfileName:   "high-volume",
		ProfileConfig: "{}",
	})
	worker, err := db.GetWorker("worker-pr-1305-stuck")
	if err != nil {
		t.Fatalf("GetWorker() error = %v", err)
	}
	failedAt := worker.CreatedAt.Add(91 * time.Minute).UTC()
	mustRecordVerification(t, db, &model.Verification{
		WorkerID:     worker.ID,
		StartedAt:    failedAt.Add(-15 * time.Second),
		CompletedAt:  &failedAt,
		Status:       "failed",
		CheckType:    "integrity",
		Passed:       false,
		ErrorMessage: `validation failed (exit 1): unexpected EOF reading stdout`,
	})

	api := NewAPI(db, nil, nil, nil, nil, nil)
	request := httptest.NewRequest(http.MethodGet, "/ui?source=pr-1305", nil)
	data, err := api.buildHomePageData(request)
	if err != nil {
		t.Fatalf("buildHomePageData() error = %v", err)
	}

	if data.KPIs.RampUpFailures24h != 0 {
		t.Fatalf("RampUpFailures24h = %d, want 0", data.KPIs.RampUpFailures24h)
	}
	if data.KPIs.ActionableFailures24h != 1 {
		t.Fatalf("ActionableFailures24h = %d, want 1", data.KPIs.ActionableFailures24h)
	}
	if data.Spotlight == nil {
		t.Fatal("Spotlight = nil, want actionable failure")
	}
	if data.Spotlight.FailureCategory != "actionable" {
		t.Fatalf("FailureCategory = %q, want actionable", data.Spotlight.FailureCategory)
	}
	if data.Spotlight.FailureSeverity != "bad" {
		t.Fatalf("FailureSeverity = %q, want bad", data.Spotlight.FailureSeverity)
	}
}

func TestBuildHomePageDataIgnoresStoppedWorkersForStalestHeartbeat(t *testing.T) {
	t.Parallel()

	db := openTestDB(t)
	now := time.Now().UTC().Truncate(time.Second)
	activeAt := now.Add(-30 * time.Second)
	retiredAt := now.Add(-157 * 24 * time.Hour)

	createTestWorker(t, db, model.Worker{
		ID:            "worker-main-sentinel-single",
		Name:          "worker-main-sentinel-single",
		Status:        model.WorkerRunning,
		Source:        "main",
		GitSHA:        "ca2129073a379a30dee102108d6ecfdcbebdffab",
		LitestreamSHA: "1da5cb222d3366f9c89063541171189aeeb8fd5d",
		ProfileName:   "sentinel-single",
		ProfileConfig: `{"verify_type":"integrity","ltx_coverage_check":true}`,
	})
	if err := db.UpdateWorkerHeartbeat("worker-main-sentinel-single"); err != nil {
		t.Fatalf("UpdateWorkerHeartbeat(active) error = %v", err)
	}
	if err := db.UpdateWorkerRuntimeSnapshot("worker-main-sentinel-single", reporting.RuntimePayload{
		LitestreamSnapshotHealthy: true,
		SnapshotCollectedAt:       activeAt,
	}); err != nil {
		t.Fatalf("UpdateWorkerRuntimeSnapshot(active) error = %v", err)
	}

	createTestWorker(t, db, model.Worker{
		ID:            "worker-main-retired",
		Name:          "worker-main-retired",
		Status:        model.WorkerStopped,
		Source:        "main",
		GitSHA:        "oldsha",
		LitestreamSHA: "oldls",
		ProfileName:   "high-volume",
		ProfileConfig: `{"verify_type":"integrity"}`,
	})
	if err := db.UpdateWorkerRuntimeSnapshot("worker-main-retired", reporting.RuntimePayload{
		LitestreamSnapshotHealthy: true,
		SnapshotCollectedAt:       retiredAt,
	}); err != nil {
		t.Fatalf("UpdateWorkerRuntimeSnapshot(retired) error = %v", err)
	}

	activeWorker, err := db.GetWorker("worker-main-sentinel-single")
	if err != nil || activeWorker.LastHeartbeatAt == nil {
		t.Fatalf("GetWorker(active) = %+v, err = %v", activeWorker, err)
	}

	metrics := NewControlMetrics(db)
	metrics.observeMissingFlyMachines(0)
	metrics.observeS3OrphanPrefixes(0)

	api := NewAPI(db, nil, metrics, nil, nil, nil)
	data, err := api.buildHomePageData(httptest.NewRequest(http.MethodGet, "/ui?source=main", nil))
	if err != nil {
		t.Fatalf("buildHomePageData() error = %v", err)
	}
	if data.Summary.StalestHeartbeatAt == nil || !data.Summary.StalestHeartbeatAt.Equal(*activeWorker.LastHeartbeatAt) {
		t.Fatalf("StalestHeartbeatAt = %v, want %v (must exclude stopped worker)", data.Summary.StalestHeartbeatAt, activeWorker.LastHeartbeatAt)
	}
	if data.Summary.StalestRuntimeAt == nil || !data.Summary.StalestRuntimeAt.Equal(activeAt) {
		t.Fatalf("StalestRuntimeAt = %v, want %v (must exclude stopped worker)", data.Summary.StalestRuntimeAt, activeAt)
	}
	if data.Summary.StoppedWorkers != 1 {
		t.Fatalf("StoppedWorkers = %d, want 1", data.Summary.StoppedWorkers)
	}
	if data.Hygiene.NeedsAttention || !data.Hygiene.HasMissingFlyMachines || !data.Hygiene.HasS3OrphanPrefixes {
		t.Fatalf("unexpected Hygiene = %+v", data.Hygiene)
	}
	var foundSentinel bool
	for _, w := range data.Workers {
		if w.Worker.ID == "worker-main-sentinel-single" {
			foundSentinel = true
			if strings.Join(w.CheckTypes, ",") != "integrity,coverage" {
				t.Fatalf("sentinel CheckTypes = %v, want [integrity coverage]", w.CheckTypes)
			}
		}
	}
	if !foundSentinel {
		t.Fatal("missing worker-main-sentinel-single in home Workers")
	}
}

func TestHomeBodyRendersRolloutSHAsHygieneAndStoppedRows(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	activeHB := now.Add(-15 * time.Second)
	stoppedHB := now.Add(-39 * 24 * time.Hour)

	data := homePageData{
		GeneratedAt:         now,
		SelectedSource:      "main",
		SelectedSourceLabel: "main branch",
		Summary: homeSummary{
			TotalWorkers:   1,
			HealthyWorkers: 1,
			StoppedWorkers: 1,
		},
		KPIs: homeKPIs{
			TotalWorkers:              1,
			HealthyWorkers:            1,
			FleetHealthPct:            100,
			HasRollout:                true,
			RolloutUpdated:            1,
			RolloutTotal:              1,
			RolloutStatus:             "stable",
			RolloutGitSHA:             "ca2129073a379a30dee102108d6ecfdcbebdffab",
			RolloutGitShortSHA:        "ca21290",
			RolloutLitestreamSHA:      "1da5cb222d3366f9c89063541171189aeeb8fd5d",
			RolloutLitestreamShortSHA: "1da5cb222d33",
			StalestHeartbeatAt:        &activeHB,
			StalestRuntimeAt:          &activeHB,
		},
		Hygiene: homeHygiene{
			EvidenceHoldCount:        0,
			EvidenceHoldsAvailable:   true,
			PendingCleanupsAvailable: true,
			MissingFlyMachines:       0,
			HasMissingFlyMachines:    true,
			S3OrphanPrefixes:         2,
			HasS3OrphanPrefixes:      true,
			Complete:                 true,
			NeedsAttention:           true,
		},
		Workers: []homeWorker{
			{
				Worker: model.Worker{
					ID:              "worker-main-sentinel-single",
					Name:            "worker-main-sentinel-single",
					Status:          model.WorkerRunning,
					ProfileName:     "sentinel-single",
					LastHeartbeatAt: &activeHB,
				},
				CheckTypes: []string{"integrity", "coverage"},
			},
			{
				Worker: model.Worker{
					ID:              "worker-main-retired",
					Name:            "worker-main-retired",
					Status:          model.WorkerStopped,
					ProfileName:     "high-volume",
					LastHeartbeatAt: &stoppedHB,
				},
			},
		},
	}

	var body bytes.Buffer
	if err := uiTemplates.ExecuteTemplate(&body, "home_body", data); err != nil {
		t.Fatalf("ExecuteTemplate(home_body) error = %v", err)
	}
	rendered := body.String()

	for _, want := range []string{
		`ls 1da5cb222d33`,
		`soak ca21290`,
		`checks: integrity, coverage`,
		`hygiene attention`,
		`S3 orphans <strong>2</strong>`,
		`data-status-filter="stopped">Stopped (1)</button>`,
		`data-status="stopped"`,
		`<span class="cell-muted">stopped</span>`,
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("rendered home body missing %q", want)
		}
	}
}
