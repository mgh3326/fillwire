package eventscheduler

import (
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/fillwire/internal/krtradingflags"
)

func TestParseConfigDefaultsEverySourceOff(t *testing.T) {
	cfg, err := ParseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HealthListen != DefaultHealthListen || cfg.WriterDSNEnv != DefaultWriterDSNEnv ||
		cfg.WriterRole != DefaultWriterRole || cfg.CheckpointDSNEnv != DefaultCheckpointDSNEnv {
		t.Fatalf("defaults %+v", cfg)
	}
	if cfg.CryptoNotices.Enabled || cfg.CryptoNotices.Interval != DefaultCryptoInterval || cfg.CryptoNotices.Pages != DefaultCryptoPages {
		t.Fatalf("source defaults %+v", cfg.CryptoNotices)
	}
	if cfg.USMovers.Enabled || cfg.USMovers.Interval != DefaultUSMoversInterval || cfg.USMovers.CalendarFile != "" {
		t.Fatalf("US movers defaults %+v", cfg.USMovers)
	}
	if cfg.KRNews.Enabled || cfg.KRNews.Interval != DefaultCryptoInterval {
		t.Fatalf("KR news source defaults: %+v", cfg.KRNews)
	}
	if cfg.NaverResearch.Enabled || cfg.NaverResearch.Interval != 30*time.Minute {
		t.Fatalf("Naver research defaults: %+v", cfg.NaverResearch)
	}
	if cfg.KRXOfficialDaily.Enabled || cfg.KRXOfficialDaily.Write {
		t.Fatalf("KRX official daily defaults: %+v", cfg.KRXOfficialDaily)
	}
	if cfg.KRTradingFlagsKISMaster.Enabled || cfg.KRTradingFlagsKISMaster.Interval != DefaultKRTradingFlagsKISMasterInterval || DefaultKRTradingFlagsKISMasterInterval != 5*time.Minute {
		t.Fatalf("KR trading flags KIS master defaults %+v", cfg.KRTradingFlagsKISMaster)
	}
	if cfg.KRTradingFlagsNaverIntraday.Enabled || cfg.KRTradingFlagsNaverIntraday.Interval != DefaultKRTradingFlagsNaverIntradayInterval || cfg.KRTradingFlagsNaverIntraday.PageSize != DefaultKRTradingFlagsNaverPageSize {
		t.Fatalf("KR trading flags Naver intraday defaults %+v", cfg.KRTradingFlagsNaverIntraday)
	}
	if DefaultKRTradingFlagsNaverPageSize != krtradingflags.DefaultNaverPageSize || MaxKRTradingFlagsNaverPageSize != krtradingflags.MaxNaverPageSize {
		t.Fatalf("KR trading flags page size constants drift from the source package")
	}
}

func TestFnGuideConsensusIsDefaultOffAndWriteRequiresEnable(t *testing.T) {
	cfg, err := ParseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.FnGuideConsensus.Enabled || cfg.FnGuideConsensus.Write {
		t.Fatalf("FnGuide defaults: %+v", cfg.FnGuideConsensus)
	}
	if _, err := ParseConfig([]byte("[sources.fnguide_consensus]\nwrite=true\n")); err == nil {
		t.Fatal("accepted writes with the source disabled")
	}
	cfg, err = ParseConfig([]byte("[sources.fnguide_consensus]\nenabled=true\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.FnGuideConsensus.Enabled || cfg.FnGuideConsensus.Write {
		t.Fatalf("source/write defaults: %+v", cfg.FnGuideConsensus)
	}
}

func TestKRInvestorFlowIsDefaultOffAndWriteRequiresEnable(t *testing.T) {
	cfg, err := ParseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.KRInvestorFlow.Enabled || cfg.KRInvestorFlow.Write {
		t.Fatalf("investor flow defaults: %+v", cfg.KRInvestorFlow)
	}
	if _, err := ParseConfig([]byte("[sources.kr_investor_flow]\nwrite=true\n")); err == nil {
		t.Fatal("accepted writes with the source disabled")
	}
	cfg, err = ParseConfig([]byte("[sources.kr_investor_flow]\nenabled=true\n"))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.KRInvestorFlow.Enabled || cfg.KRInvestorFlow.Write {
		t.Fatalf("source/write defaults: %+v", cfg.KRInvestorFlow)
	}
}

func TestTossSymbolMasterIsDefaultOffAndWriteRequiresEnable(t *testing.T) {
	cfg, err := ParseConfig(nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TossSymbolMaster.Enabled || cfg.TossSymbolMaster.Write {
		t.Fatalf("Toss symbol master defaults: %+v", cfg.TossSymbolMaster)
	}
	if _, err := ParseConfig([]byte("[sources.toss_symbol_master]\nwrite=true\n")); err == nil {
		t.Fatal("write without enable accepted")
	}
	if _, err := ParseConfig([]byte("[sources.toss_symbol_master]\nenabled=true\n")); err == nil {
		t.Fatal("enabled source without gatewayd config accepted")
	}
	cfg, err = ParseConfig([]byte("[sources.toss_symbol_master]\nenabled=true\ngatewayd_url='http://127.0.0.1:8794'\ngatewayd_token_env='GW_TOKEN'\n"))
	if err != nil || !cfg.TossSymbolMaster.Enabled || cfg.TossSymbolMaster.Write {
		t.Fatalf("config=%+v err=%v", cfg.TossSymbolMaster, err)
	}
}

func TestParseConfigReadsSourceSettings(t *testing.T) {
	cfg, err := ParseConfig([]byte(`
health_listen = "127.0.0.1:9999"
writer_dsn_env = "W_DSN"
writer_role = "writer"
checkpoint_dsn_env = "C_DSN"
kr_targets_url = "https://at.example/trading/api/research-minutes/targets"

[sources.crypto_notices]
enabled = true
interval = "2m"
pages = 3

[sources.us_movers]
enabled = true
interval = "2m"
calendar_file = "calendar.json"

[sources.kr_news]
enabled = true
interval = "3m"

[sources.naver_research]
enabled = true
interval = "30m"

[sources.kr_trading_flags_kis_master]
enabled = true
interval = "2m"

[sources.kr_trading_flags_naver_intraday]
enabled = true
interval = "5m"
page_size = 250

[sources.krx_official_daily]
enabled = true
write = true
`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.HealthListen != "127.0.0.1:9999" || cfg.WriterDSNEnv != "W_DSN" || cfg.WriterRole != "writer" || cfg.CheckpointDSNEnv != "C_DSN" {
		t.Fatalf("cfg %+v", cfg)
	}
	if !cfg.CryptoNotices.Enabled || cfg.CryptoNotices.Interval != 2*time.Minute || cfg.CryptoNotices.Pages != 3 {
		t.Fatalf("source %+v", cfg.CryptoNotices)
	}
	if !cfg.USMovers.Enabled || cfg.USMovers.Interval != 2*time.Minute || cfg.USMovers.CalendarFile != "calendar.json" {
		t.Fatalf("US movers %+v", cfg.USMovers)
	}
	if cfg.KRTargetsURL != "https://at.example/trading/api/research-minutes/targets" || cfg.KRTargetsTokenEnv != "RESEARCH_MINUTES_INGEST_TOKEN" || cfg.KRTargetsTokenHeader != "X-Research-Minutes-Ingest-Token" {
		t.Fatalf("target API config %+v", cfg)
	}
	if !cfg.KRNews.Enabled || cfg.KRNews.Interval != 3*time.Minute {
		t.Fatalf("KR news source=%+v", cfg.KRNews)
	}
	if !cfg.NaverResearch.Enabled || cfg.NaverResearch.Interval != 30*time.Minute {
		t.Fatalf("Naver research source=%+v", cfg.NaverResearch)
	}
	if !cfg.KRTradingFlagsKISMaster.Enabled || cfg.KRTradingFlagsKISMaster.Interval != 2*time.Minute {
		t.Fatalf("KR trading flags KIS master %+v", cfg.KRTradingFlagsKISMaster)
	}
	if !cfg.KRTradingFlagsNaverIntraday.Enabled || cfg.KRTradingFlagsNaverIntraday.Interval != 5*time.Minute || cfg.KRTradingFlagsNaverIntraday.PageSize != 250 {
		t.Fatalf("KR trading flags Naver intraday %+v", cfg.KRTradingFlagsNaverIntraday)
	}
	if !cfg.KRXOfficialDaily.Enabled || !cfg.KRXOfficialDaily.Write {
		t.Fatalf("KRX official daily=%+v", cfg.KRXOfficialDaily)
	}
}

func TestParseConfigRejectsUnknownKeysAndInvalidValues(t *testing.T) {
	cases := []string{
		`unknown = true`,
		`[sources.unknown]
enabled = true`,
		`[sources.crypto_notices]
interval = "29s"`,
		`[sources.crypto_notices]
interval = "soon"`,
		`[sources.crypto_notices]
pages = 21`,
		`[sources.crypto_notices]
pages = 0`,
		`[sources.crypto_notices]
pages = -1`,
		`[sources.crypto_notices]
enabled = "yes"`,
		`[sources.us_movers]
enabled = true`,
		`[sources.kr_news]
interval = "29s"`,
		`[sources.krx_official_daily]
write = true`,
		`[sources.us_movers]
interval = "29s"`,
		`[sources.kr_trading_flags_kis_master]
interval = "29s"`,
		`[sources.kr_trading_flags_kis_master]
interval = "soon"`,
		`[sources.kr_trading_flags_naver_intraday]
interval = "29s"`,
		`[sources.kr_trading_flags_naver_intraday]
page_size = 0`,
		`[sources.kr_trading_flags_naver_intraday]
page_size = -1`,
		`[sources.kr_trading_flags_naver_intraday]
page_size = 1001`,
		`[sources.kr_trading_flags_naver_intraday]
enabled = "yes"`,
	}
	for _, input := range cases {
		if _, err := ParseConfig([]byte(input)); err == nil {
			t.Errorf("accepted invalid config %q", strings.TrimSpace(input))
		}
	}
}

func TestParseConfigClampsKRTradingFlagsKISMasterInterval(t *testing.T) {
	cfg, err := ParseConfig([]byte(`[sources.kr_trading_flags_kis_master]
enabled = true
interval = "1h"
`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.KRTradingFlagsKISMaster.Interval != MaxKRTradingFlagsKISMasterInterval {
		t.Fatalf("hourly KIS interval not clamped to the maximum: %+v", cfg.KRTradingFlagsKISMaster)
	}
	if cfg.KRTradingFlagsKISMaster.Interval != 5*time.Minute {
		t.Fatalf("KIS maximum interval is not five minutes: %v", cfg.KRTradingFlagsKISMaster.Interval)
	}
	fast, err := ParseConfig([]byte(`[sources.kr_trading_flags_kis_master]
enabled = true
interval = "2m"
`))
	if err != nil {
		t.Fatal(err)
	}
	if fast.KRTradingFlagsKISMaster.Interval != 2*time.Minute {
		t.Fatalf("short KIS interval changed: %+v", fast.KRTradingFlagsKISMaster)
	}
}

func TestParseConfigRejectsNaverResearchIntervalOverride(t *testing.T) {
	_, err := ParseConfig([]byte("[sources.naver_research]\nenabled=true\ninterval=\"45m\"\n"))
	if err == nil {
		t.Fatal("unsupported Naver research cadence accepted")
	}
}

func TestNaverDisclosuresSettings(t *testing.T) {
	cfg, err := ParseConfig([]byte("[sources.naver_disclosures]\nenabled = true\ninterval = \"5m\"\n"))
	if err != nil || !cfg.NaverDisclosures.Enabled || cfg.NaverDisclosures.Interval != 5*time.Minute {
		t.Fatalf("config=%+v err=%v", cfg.NaverDisclosures, err)
	}
	if _, err := ParseConfig([]byte("[sources.naver_disclosures]\ninterval = \"10m\"\n")); err == nil {
		t.Fatal("accepted a cadence other than 5m")
	}
}
