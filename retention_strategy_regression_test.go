package gorm_sharding_test

import (
	"database/sql/driver"
	"strings"
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
	sharding "github.com/jinsuojinsuo/gorm_sharding"
)

type forwardRetentionStrategy struct{}

func (forwardRetentionStrategy) Suffix(at time.Time) string  { return at.Format("20060102") }
func (forwardRetentionStrategy) Prev(at time.Time) time.Time { return at.AddDate(0, 0, 1) }
func (forwardRetentionStrategy) ParseSuffix(suffix string, location *time.Location) (time.Time, bool) {
	return sharding.DayStrategy.ParseSuffix(suffix, location)
}

func TestRetentionRejectsForwardStrategyBeforeDroppingTables(t *testing.T) {
	created, drops := false, 0
	at := time.Now().UTC()
	current := "gs_bug_repro_users_" + at.Format("20060102")
	backend := &bugReproBackend{}
	backend.query = func(query string, _ []driver.NamedValue) (driver.Rows, error) {
		lower := strings.ToLower(query)
		if strings.Contains(lower, "information_schema.tables") {
			if strings.Contains(lower, "count(*)") {
				count := int64(0)
				if created {
					count = 1
				}
				return bugReproRowsOf([]string{"count"}, []driver.Value{count}), nil
			}
			return bugReproRowsOf([]string{"TABLE_NAME"}, []driver.Value{current}), nil
		}
		t.Fatalf("未预期的查询: %s", query)
		return nil, driver.ErrSkip
	}
	backend.exec = func(query string, _ []driver.NamedValue) (driver.Result, error) {
		switch {
		case strings.HasPrefix(strings.ToLower(query), "insert into"):
			if !created {
				return nil, &mysqlDriver.MySQLError{Number: 1146, Message: "target missing"}
			}
		case strings.HasPrefix(strings.ToLower(query), "create table"):
			created = true
		case strings.HasPrefix(strings.ToLower(query), "drop table"):
			drops++
		default:
			t.Fatalf("未预期的写入: %s", query)
		}
		return bugReproResult(1), nil
	}
	cfg := bugReproConfig(1, 2)
	cfg.Strategy = forwardRetentionStrategy{}
	db := openBugReproDB(t, cfg, backend)
	result := db.Create(&bugReproUser{Score: 7, CreatedAt: at})
	if result.Error == nil || drops != 0 {
		t.Fatalf("非法策略不能把保留窗口移到未来并删除刚写入的分表: drops=%d err=%v", drops, result.Error)
	}
}
