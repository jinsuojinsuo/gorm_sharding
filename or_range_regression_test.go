package gorm_sharding_test

import (
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func TestSQLOrCombinesFiniteHistoricalRoutes(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	var users []bugReproUser
	for _, condition := range []clause.Expression{
		clause.Expr{SQL: "created_at BETWEEN ? AND ? OR created_at = ?", Vars: []interface{}{first, first.AddDate(0, 0, 1), first.AddDate(0, 0, 4)}},
		clause.Or(clause.And(clause.Gte{Column: "created_at", Value: first}, clause.Lte{Column: "created_at", Value: first.AddDate(0, 0, 1)}), clause.Eq{Column: "created_at", Value: first.AddDate(0, 0, 4)}),
	} {
		result := db.Where(condition).Find(&users)
		if result.Error != nil {
			t.Fatal(result.Error)
		}
		for _, table := range []string{"gs_bug_repro_users_20260801", "gs_bug_repro_users_20260802", "gs_bug_repro_users_20260805"} {
			if !strings.Contains(result.Statement.SQL.String(), table) {
				t.Errorf("OR 的每个有限分支都必须参与历史路由，缺少 %s: %s", table, result.Statement.SQL.String())
			}
		}
	}
}
