package gorm_sharding

import (
	"testing"
	"time"

	"gorm.io/gorm/clause"
)

// 首次不前进足以暴露非法策略，后续回退用于让未修复版本也能结束测试。
type stalledPeriodStrategy struct{ calls int }

func (*stalledPeriodStrategy) Suffix(at time.Time) string { return at.Format("20060102") }
func (strategy *stalledPeriodStrategy) Prev(at time.Time) time.Time {
	strategy.calls++
	if strategy.calls == 1 {
		return at
	}
	return at.AddDate(0, 0, -1)
}
func (*stalledPeriodStrategy) ParseSuffix(suffix string, location *time.Location) (time.Time, bool) {
	return DayStrategy.ParseSuffix(suffix, location)
}

func TestRangeRejectsNonProgressingStrategy(t *testing.T) {
	cfg := ShardingConfig{TablePrefix: "users", ShardingKey: "created_at", Location: time.UTC, Strategy: &stalledPeriodStrategy{}}
	_, _, err := tablesFromExprs([]clause.Expression{clause.Expr{
		SQL:  "created_at BETWEEN ? AND ?",
		Vars: []interface{}{time.Date(2026, 8, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 8, 3, 0, 0, 0, 0, time.UTC)},
	}}, cfg, "created_at")
	if err == nil {
		t.Fatal("策略未退回更早时间时必须返回错误，不能继续潜在的无限循环")
	}
}
