package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/mgh3326/fillwire/internal/eventscheduler"
	"github.com/mgh3326/fillwire/internal/naverresearch"
)

func runNaverResearchPreview(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("naver-research-preview", flag.ContinueOnError)
	flags.SetOutput(stderr)
	out := flags.String("out", "", "정규화한 미리보기 행을 저장할 파일")
	baselineText := flags.String("baseline-before", "", "기준 수신 시각 하한(포함 전, RFC3339)")
	configPath := flags.String("config", "event-scheduler.toml", "event-scheduler TOML 설정 파일")
	if err := flags.Parse(args); err != nil {
		return exitUsage
	}
	if flags.NArg() != 0 || *out == "" || *baselineText == "" {
		fmt.Fprintln(stderr, "사용법: event-scheduler naver-research-preview -baseline-before RFC3339 -out FILE [-config FILE]")
		return exitUsage
	}
	baseline, err := time.Parse(time.RFC3339, *baselineText)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler naver-research-preview: 기준 시각이 잘못되었습니다")
		return exitUsage
	}
	contents, err := os.ReadFile(*configPath)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler: 설정 파일을 읽을 수 없습니다")
		return exitConfiguration
	}
	cfg, err := eventscheduler.ParseConfig(contents)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return exitConfiguration
	}
	dsn := os.Getenv(cfg.WriterDSNEnv)
	store, err := naverresearch.OpenPG(ctx, dsn, cfg.WriterRole)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler naver-research-preview: 기준 저장소에 연결할 수 없습니다")
		if errors.Is(err, naverresearch.ErrDSN) || errors.Is(err, naverresearch.ErrWrongRole) || errors.Is(err, naverresearch.ErrMissingPrivilege) {
			return exitConfiguration
		}
		return exitFailed
	}
	defer store.Close()
	now := time.Now().UTC()
	source := &naverresearch.SourceCollector{Client: naverresearch.NewHTTPClient(), Store: store, Now: func() time.Time { return now }, BaselineBefore: &baseline}
	prior, priorErr := readResearchCaptureIfExists(*out)
	if priorErr != nil {
		fmt.Fprintln(stderr, "event-scheduler naver-research-preview: 기존 캡처 파일을 읽을 수 없습니다")
		return exitConfiguration
	}
	if prior.Rows != nil && (prior.BaselineBefore == nil || !prior.BaselineBefore.Equal(baseline)) {
		fmt.Fprintln(stderr, "event-scheduler naver-research-preview: 기존 캡처 기준 시각이 일치하지 않습니다")
		return exitConfiguration
	}
	if prior.Rows != nil {
		source.KnownIDsOverride = map[string]map[string]struct{}{}
		for _, row := range prior.Rows {
			category := row.Report.Category
			if source.KnownIDsOverride[category] == nil {
				source.KnownIDsOverride[category] = map[string]struct{}{}
			}
			source.KnownIDsOverride[category][row.Report.SourceReportID] = struct{}{}
		}
	}
	previewCursor := json.RawMessage(`{}`)
	if prior.Rows != nil {
		previewCursor = prior.Cursor
	}
	preview, partial, nextCursor := source.PreviewWithCursor(ctx, previewCursor)
	if preview == nil {
		fmt.Fprintln(stderr, "event-scheduler naver-research-preview: 미리보기에 실패했습니다")
		return exitFailed
	}
	capture := naverresearch.Capture{Rows: make([]naverresearch.CapturedRow, 0, len(preview.Rows)), BaselineBefore: &baseline, Cursor: nextCursor}
	for _, row := range preview.Rows {
		capture.Rows = append(capture.Rows, naverresearch.CapturedRow{ReceivedAt: now, Report: row})
	}
	statuses := map[string]bool{}
	for _, category := range preview.Categories {
		statuses[category.Category] = category.Error == "" && !category.Truncated
	}
	capture.Observations = []naverresearch.Observation{{At: now, Categories: statuses}}
	if prior.Rows != nil {
		byKey := map[string]naverresearch.CapturedRow{}
		for _, row := range append(prior.Rows, capture.Rows...) {
			existing, ok := byKey[row.Report.DedupKey]
			if !ok || row.ReceivedAt.Before(existing.ReceivedAt) {
				byKey[row.Report.DedupKey] = row
			}
		}
		capture.Rows = make([]naverresearch.CapturedRow, 0, len(byKey))
		for _, row := range byKey {
			capture.Rows = append(capture.Rows, row)
		}
		capture.Observations = append(prior.Observations, capture.Observations...)
	}
	data, err := json.MarshalIndent(capture, "", "  ")
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler naver-research-preview: 캡처 인코딩에 실패했습니다")
		return exitFailed
	}
	if err := atomicWriteResearchCapture(*out, append(data, '\n')); err != nil {
		fmt.Fprintln(stderr, "event-scheduler naver-research-preview: 캡처 파일 저장에 실패했습니다")
		return exitFailed
	}
	result := map[string]any{"capture_file": *out, "captured_at": now, "rows": len(capture.Rows), "categories": preview.Categories, "database_writes": 0}
	encoded, _ := json.Marshal(result)
	fmt.Fprintln(stdout, string(encoded))
	if partial {
		return exitFailed
	}
	return exitOK
}

func runCompareResearch(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("compare-research", flag.ContinueOnError)
	flags.SetOutput(stderr)
	fromText := flags.String("from", "", "수신 시각 하한(포함, RFC3339)")
	toText := flags.String("to", "", "수신 시각 상한(제외, RFC3339)")
	referencePath := flags.String("reference-file", "", "AT 기준 캡처 JSON 파일")
	atDSNEnv := flags.String("at-dsn-env", "", "AT 기준 DSN이 저장된 환경변수 이름(SELECT만 실행)")
	configPath := flags.String("config", "event-scheduler.toml", "event-scheduler TOML 설정 파일(writer 역할)")
	candidatePath := flags.String("candidate-file", "", "fillwire 미리보기 캡처 JSON 파일")
	if err := flags.Parse(args); err != nil {
		return exitUsage
	}
	if flags.NArg() != 0 || *fromText == "" || *toText == "" || (*referencePath == "") == (*atDSNEnv == "") || *candidatePath == "" {
		fmt.Fprintln(stderr, "사용법: event-scheduler compare-research -from RFC3339 -to RFC3339 {-reference-file FILE | -at-dsn-env NAME} -candidate-file FILE [-config FILE]")
		return exitUsage
	}
	from, err := time.Parse(time.RFC3339, *fromText)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-research: 비교 구간이 잘못되었습니다")
		return exitUsage
	}
	to, err := time.Parse(time.RFC3339, *toText)
	if err != nil || !to.After(from) {
		fmt.Fprintln(stderr, "event-scheduler compare-research: 비교 구간이 잘못되었습니다")
		return exitUsage
	}
	var ref naverresearch.Capture
	if *referencePath != "" {
		ref, err = readResearchCapture(*referencePath)
		if err != nil {
			fmt.Fprintln(stderr, "event-scheduler compare-research: 기준 캡처 파일을 읽을 수 없습니다")
			return exitConfiguration
		}
	} else {
		contents, readErr := os.ReadFile(*configPath)
		if readErr != nil {
			fmt.Fprintln(stderr, "event-scheduler compare-research: 설정 파일을 읽을 수 없습니다")
			return exitConfiguration
		}
		cfg, parseErr := eventscheduler.ParseConfig(contents)
		if parseErr != nil {
			fmt.Fprintln(stderr, "event-scheduler compare-research: 설정 파일이 잘못되었습니다")
			return exitConfiguration
		}
		dsn := os.Getenv(*atDSNEnv)
		if dsn == "" {
			fmt.Fprintf(stderr, "event-scheduler compare-research: %s 환경변수가 필요합니다\n", *atDSNEnv)
			return exitConfiguration
		}
		store, openErr := naverresearch.OpenPG(ctx, dsn, cfg.WriterRole)
		if openErr != nil {
			fmt.Fprintln(stderr, "event-scheduler compare-research: AT 기준 저장소를 사용할 수 없습니다")
			if errors.Is(openErr, naverresearch.ErrDSN) || errors.Is(openErr, naverresearch.ErrWrongRole) || errors.Is(openErr, naverresearch.ErrMissingPrivilege) {
				return exitConfiguration
			}
			return exitFailed
		}
		ref, err = store.ReferenceCapture(ctx, from, to)
		store.Close()
		if err != nil {
			fmt.Fprintln(stderr, "event-scheduler compare-research: AT 기준 행을 읽지 못했습니다")
			return exitFailed
		}
	}
	candidate, err := readResearchCapture(*candidatePath)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-research: 후보 캡처 파일을 읽을 수 없습니다")
		return exitConfiguration
	}
	report, err := naverresearch.CompareCaptures(ref, candidate, from, to)
	if err != nil {
		fmt.Fprintln(stderr, "event-scheduler compare-research: 캡처 형식이 잘못되었습니다")
		return exitConfiguration
	}
	data, _ := json.Marshal(report)
	fmt.Fprintln(stdout, string(data))
	if !report.Parity {
		return exitDifference
	}
	return exitOK
}

func readResearchCaptureIfExists(path string) (naverresearch.Capture, error) {
	_, err := os.Stat(path)
	if errors.Is(err, os.ErrNotExist) {
		return naverresearch.Capture{}, nil
	}
	if err != nil {
		return naverresearch.Capture{}, err
	}
	return readResearchCapture(path)
}

func atomicWriteResearchCapture(path string, data []byte) error {
	dir := filepath.Dir(path)
	temp, err := os.CreateTemp(dir, ".naver-research-capture-*")
	if err != nil {
		return err
	}
	tempName := temp.Name()
	defer os.Remove(tempName)
	if err := temp.Chmod(0o600); err != nil {
		temp.Close()
		return err
	}
	if _, err := temp.Write(data); err != nil {
		temp.Close()
		return err
	}
	if err := temp.Sync(); err != nil {
		temp.Close()
		return err
	}
	if err := temp.Close(); err != nil {
		return err
	}
	return os.Rename(tempName, path)
}

func readResearchCapture(path string) (naverresearch.Capture, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return naverresearch.Capture{}, err
	}
	var capture naverresearch.Capture
	if err := json.Unmarshal(data, &capture); err != nil {
		return naverresearch.Capture{}, err
	}
	if capture.Rows == nil {
		return naverresearch.Capture{}, errors.New("missing rows")
	}
	return capture, nil
}
