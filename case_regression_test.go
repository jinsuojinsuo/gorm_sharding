package gorm_sharding_test

import (
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// MySQL 的列名不区分大小写，路由与写保护必须遵循同一规则。
func TestCaseInsensitiveShardingColumnRouting(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	var users []bugReproUser
	query := db.Where("CREATED_AT = ?", at).Find(&users)
	if query.Error != nil || !strings.Contains(query.Statement.SQL.String(), "gs_bug_repro_users_20260801") {
		t.Fatalf("大写列名也必须命中历史分表: SQL=%s err=%v", query.Statement.SQL.String(), query.Error)
	}
}

func TestCaseInsensitiveShardingWriteProtection(t *testing.T) {
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	for _, operation := range []struct {
		name string
		run  func(*gorm.DB) *gorm.DB
	}{
		{"ORM 更新", func(db *gorm.DB) *gorm.DB {
			return db.Model(&bugReproUser{}).Where("created_at = ?", at).Update("CREATED_AT", at.AddDate(0, 0, 1))
		}},
		{"Raw 更新", func(db *gorm.DB) *gorm.DB {
			return db.Exec("UPDATE gs_bug_repro_users SET CREATED_AT = ? WHERE created_at = ?", at.AddDate(0, 0, 1), at)
		}},
		{"冲突更新", func(db *gorm.DB) *gorm.DB {
			return db.Clauses(clause.OnConflict{DoUpdates: clause.Set{{Column: clause.Column{Name: "CREATED_AT"}, Value: at.AddDate(0, 0, 1)}}}).
				Create(&bugReproUser{ID: 1, CreatedAt: at})
		}},
	} {
		t.Run(operation.name, func(t *testing.T) {
			db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
			if result := operation.run(db); result.Error == nil {
				t.Fatalf("大写列名不能绕过分表字段保护: %s", result.Statement.SQL.String())
			}
		})
	}
}

func TestCaseInsensitivePrimaryKeyProtection(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
	if result := db.Model(&bugReproUser{}).Where("ID = ?", 1).Update("score", 7); result.Error == nil {
		t.Fatal("大写主键列名不能绕过缺少分表时间的保护")
	}
}
