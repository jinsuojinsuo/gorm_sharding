package gorm_sharding_test

import (
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
	"gorm.io/gorm"
)

func TestPriorErrorStopsAllShardingCallbacks(t *testing.T) {
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	for _, operation := range []struct {
		name string
		run  func(*gorm.DB) error
	}{
		{"Create", func(db *gorm.DB) error { return db.Create(&bugReproUser{CreatedAt: at}).Error }},
		{"Find", func(db *gorm.DB) error {
			var users []bugReproUser
			return db.Where("created_at = ?", at).Find(&users).Error
		}},
		{"Update", func(db *gorm.DB) error {
			return db.Model(&bugReproUser{}).Where("created_at = ?", at).Update("score", 7).Error
		}},
		{"Delete", func(db *gorm.DB) error { return db.Where("created_at = ?", at).Delete(&bugReproUser{}).Error }},
		{"Exec", func(db *gorm.DB) error {
			return db.Exec("UPDATE gs_bug_repro_users SET score = ? WHERE created_at = ?", 7, at).Error
		}},
		{"Rows", func(db *gorm.DB) error {
			_, err := db.Model(&bugReproUser{}).Where("created_at = ?", at).Rows()
			return err
		}},
	} {
		t.Run(operation.name, func(t *testing.T) {
			db := openBugReproDB(t, bugReproConfig(2, 0), nil).Session(&gorm.Session{DryRun: true})
			prior := &mysqlDriver.MySQLError{Number: 1146, Message: "earlier business callback failed"}
			db.AddError(prior)
			if err := operation.run(db); err != prior {
				t.Fatalf("已有错误时必须停止路由并保留同一错误: err=%v", err)
			}
		})
	}
}
