package gorm_sharding_test

import (
	"testing"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type customTimeConflict struct{ at time.Time }

func (customTimeConflict) Name() string { return "ON CONFLICT" }
func (conflict customTimeConflict) Build(builder clause.Builder) {
	builder.WriteString("ON DUPLICATE KEY UPDATE `created_at` = ")
	builder.AddVar(builder, conflict.at)
}
func (conflict customTimeConflict) MergeClause(target *clause.Clause) {
	// MySQL 的自定义冲突子句直接输出完整 SQL，不输出通用的 ON CONFLICT 名称。
	target.Name = ""
	target.Expression = conflict
}

func TestCustomConflictCannotBypassShardingTimeProtection(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	result := db.Clauses(customTimeConflict{at: at.AddDate(0, 0, 1)}).Create(&bugReproUser{ID: 1, Score: 7, CreatedAt: at})
	if result.Error == nil {
		t.Fatalf("自定义冲突 SQL 不能绕过分表时间保护: SQL=%s", result.Statement.SQL.String())
	}
}

func TestDoNothingCannotHideShardingTimeAssignments(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	conflict := clause.OnConflict{DoNothing: true, DoUpdates: clause.Set{{Column: clause.Column{Name: "created_at"}, Value: at.AddDate(0, 0, 1)}}}
	result := db.Clauses(conflict).Create(&bugReproUser{ID: 1, Score: 7, CreatedAt: at})
	if result.Error == nil {
		t.Fatalf("MySQL 仍会执行显式冲突赋值，DoNothing 不能绕过保护: SQL=%s", result.Statement.SQL.String())
	}
}
