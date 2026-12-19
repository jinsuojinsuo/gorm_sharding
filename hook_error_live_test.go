package gorm_sharding_test

import (
	"errors"
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

var rejectedCreateError = &mysqlDriver.MySQLError{Number: 1146, Message: "business hook lookup failed"}

type hookErrorLiveUser struct {
	ID        uint64
	Score     int
	CreatedAt time.Time
}

func (*hookErrorLiveUser) BeforeCreate(*gorm.DB) error { return rejectedCreateError }

func TestHookErrorLiveCannotBeRecoveredAsMissingShard(t *testing.T) {
	db, raw, logical := openBugLiveModelDB(t, 2, 0, &hookErrorLiveUser{})
	user := hookErrorLiveUser{Score: 7, CreatedAt: time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)}
	result := db.Create(&user)
	if !errors.Is(result.Error, rejectedCreateError) {
		t.Errorf("业务 Hook 已拒绝创建，插件必须保留原错误: rows=%d err=%v", result.RowsAffected, result.Error)
	}
	var tables int64
	if err := raw.Raw("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = ?", logical+"_20260801").Scan(&tables).Error; err != nil || tables != 0 {
		t.Fatalf("Hook 拒绝后不能自动建表或插入数据: tables=%d err=%v", tables, err)
	}
}
