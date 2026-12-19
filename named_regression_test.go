package gorm_sharding_test

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestNamedShardingConditionRoutesHistoricalTable(t *testing.T) {
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	var users []bugReproUser
	result := db.Where("created_at = @at", sql.Named("at", at)).Find(&users)
	if result.Error != nil || !strings.Contains(result.Statement.SQL.String(), "gs_bug_repro_users_20260801") {
		t.Fatalf("命名时间参数必须命中历史分表: SQL=%s err=%v", result.Statement.SQL.String(), result.Error)
	}
}

func TestNamedPrimaryKeyConditionRequiresShardingTime(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	result := db.Model(&bugReproUser{}).Where("id = @id", sql.Named("id", 1)).Update("score", 7)
	if result.Error == nil {
		t.Fatal("命名主键参数不能绕过缺少分表时间的写保护")
	}
}

func TestModelRouteStillValidatesWhereShardingTime(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	model := bugReproUser{ID: 1, CreatedAt: time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)}
	result := db.Model(&model).Where("created_at = ?", "bad-time").Update("score", 7)
	if result.Error == nil {
		t.Fatal("模型路由不能跳过 WHERE 分表时间校验")
	}
}
