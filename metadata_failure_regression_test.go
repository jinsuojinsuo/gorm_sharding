package gorm_sharding_test

import (
	"database/sql/driver"
	"errors"
	"strings"
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
)

func TestMissingShardRetryPreservesMetadataFailure(t *testing.T) {
	metadataError := errors.New("metadata lookup interrupted")
	backend := &bugReproBackend{}
	backend.query = func(query string, _ []driver.NamedValue) (driver.Rows, error) {
		lower := strings.ToLower(query)
		if strings.Contains(lower, "information_schema.tables") {
			return nil, metadataError
		}
		if strings.Contains(lower, "from dual") {
			return bugReproRowsOf([]string{"gorm_sharding_empty"}), nil
		}
		return nil, &mysqlDriver.MySQLError{Number: 1146, Message: "requested shard doesn't exist"}
	}
	db := openBugReproDB(t, bugReproConfig(2, 0), backend)
	start := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	var users []bugReproUser
	result := db.Where("created_at BETWEEN ? AND ?", start, start.AddDate(0, 0, 1)).Find(&users)
	if !errors.Is(result.Error, metadataError) {
		t.Fatalf("元数据刷新失败不能伪装成成功空结果: users=%+v err=%v", users, result.Error)
	}
}
