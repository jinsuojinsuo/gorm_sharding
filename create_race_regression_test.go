package gorm_sharding_test

import (
	"database/sql/driver"
	"strings"
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
)

func TestCreateRecoversWhenAnotherProcessCreatesShard(t *testing.T) {
	created := false
	backend := &bugReproBackend{}
	backend.query = func(query string, _ []driver.NamedValue) (driver.Rows, error) {
		if !strings.Contains(strings.ToLower(query), "information_schema.tables") {
			t.Fatalf("未预期的元数据查询: %s", query)
		}
		count := int64(0)
		if created {
			count = 1
		}
		return bugReproRowsOf([]string{"count"}, []driver.Value{count}), nil
	}
	backend.exec = func(query string, _ []driver.NamedValue) (driver.Result, error) {
		switch {
		case strings.HasPrefix(strings.ToLower(query), "create table"):
			// 模拟另一个进程在存在性检查后抢先完成建表。
			created = true
			return nil, &mysqlDriver.MySQLError{Number: 1050, Message: "target already exists"}
		case strings.HasPrefix(strings.ToLower(query), "insert into"):
			if !created {
				return nil, &mysqlDriver.MySQLError{Number: 1146, Message: "target missing"}
			}
			return bugReproResult(1), nil
		default:
			t.Fatalf("未预期的写入: %s", query)
			return nil, driver.ErrSkip
		}
	}
	db := openBugReproDB(t, bugReproConfig(2, 0), backend)
	result := db.Create(&bugReproUser{Score: 7, CreatedAt: time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)})
	if result.Error != nil || result.RowsAffected != 1 {
		t.Fatalf("抢先建表后应重试 INSERT 并保存一条记录: rows=%d err=%v", result.RowsAffected, result.Error)
	}
}
