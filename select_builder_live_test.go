package gorm_sharding_test

import (
	"testing"
	"time"

	"gorm.io/gorm/clause"
)

func TestSelectBuilderLiveAggregateKeepsAllInputAndEmptyRow(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	firstTable := seedBugLiveUser(t, raw, logical, first, 1)
	second := first.AddDate(0, 0, 1)
	seedBugLiveUser(t, raw, logical, second, 1)
	if err := raw.Table(firstTable).Create(&[]bugLiveUser{{Score: 2, CreatedAt: first}, {Score: 3, CreatedAt: first}}).Error; err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name       string
		start, end time.Time
		total      int64
	}{
		{"完整聚合输入", first, second, 4},
		{"空聚合输入", second, first, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			var stats []struct{ Total int64 }
			selected := clause.Select{Expression: clause.CommaExpression{Exprs: []clause.Expression{clause.Expr{SQL: "COUNT(*) AS total"}}}}
			result := db.Model(&bugLiveUser{}).Clauses(selected).Where("created_at BETWEEN ? AND ?", test.start, test.end).Limit(1).Find(&stats)
			if result.Error != nil || len(stats) != 1 || stats[0].Total != test.total {
				t.Fatalf("自定义 SELECT 构建器必须保留 SQL 聚合语义: stats=%+v want=%d err=%v", stats, test.total, result.Error)
			}
		})
	}
}
