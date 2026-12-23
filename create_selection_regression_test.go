package gorm_sharding_test

import (
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

type readOnlyCreateTime struct {
	ID        uint64
	Score     int
	CreatedAt time.Time `gorm:"->"`
}

func (readOnlyCreateTime) TableName() string { return "gs_bug_repro_users" }

func TestCreateRejectsNonCreatableShardingField(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	result := db.Create(&readOnlyCreateTime{Score: 7, CreatedAt: time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)})
	if result.Error == nil {
		t.Fatalf("只读分表字段不会插入数据库，必须拒绝创建: SQL=%s", result.Statement.SQL.String())
	}
}

func TestCreateAcceptsQualifiedWildcardSelection(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	result := db.Select("gs_bug_repro_users.*").Create(&bugReproUser{Score: 7, CreatedAt: time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)})
	if result.Error != nil || !strings.Contains(result.Statement.SQL.String(), "`created_at`") || !strings.Contains(result.Statement.SQL.String(), "`score`") {
		t.Fatalf("GORM 有效的本表通配选择应包含分表字段: SQL=%s err=%v", result.Statement.SQL.String(), result.Error)
	}
}
