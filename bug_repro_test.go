package gorm_sharding_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
	sharding "github.com/jinsuojinsuo/gorm_sharding"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"vitess.io/vitess/go/vt/sqlparser"
)

// 本文件只调用插件公开接口；驱动桩负责模拟数据库响应，不替代 GORM 回调或插件逻辑。
// 断言表达正确业务预期；修复前这五项均曾失败，保留为无需 MySQL 的回归验证。
type bugReproUser struct {
	ID        uint64 `gorm:"primaryKey;autoIncrement"`
	Score     int
	CreatedAt time.Time
}

func (bugReproUser) TableName() string { return "gs_bug_repro_users" }

func bugReproConfig(scan, retain int) sharding.ShardingConfig {
	return sharding.ShardingConfig{
		TablePrefix:     bugReproUser{}.TableName(),
		ShardingKey:     "created_at",
		Strategy:        sharding.DayStrategy,
		Location:        time.UTC,
		MaxScanTables:   scan,
		MaxRetainTables: retain,
		AutoCreateTable: true,
	}
}

func openBugReproDB(t *testing.T, cfg sharding.ShardingConfig, backend *bugReproBackend) *gorm.DB {
	t.Helper()
	if backend == nil {
		backend = &bugReproBackend{}
	}
	backend.t = t
	pool := sql.OpenDB(backend)
	t.Cleanup(func() {
		if err := pool.Close(); err != nil {
			t.Errorf("关闭复现连接失败: %v", err)
		}
	})
	db, err := gorm.Open(mysql.New(mysql.Config{
		Conn:                      pool,
		SkipInitializeWithVersion: true,
	}), &gorm.Config{
		DisableAutomaticPing: true,
		Logger:               logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatalf("初始化 GORM 失败: %v", err)
	}
	plugin := sharding.New()
	if err := plugin.Register(cfg); err != nil {
		t.Fatalf("注册分表配置失败: %v", err)
	}
	if err := db.Use(plugin); err != nil {
		t.Fatalf("安装插件失败: %v", err)
	}
	return db
}

// TestBugRepro01 验证显式五天范围必须包含五张日分表，不能被无条件扫描上限截断。
func TestBugRepro01RangeMustIncludeAllRequestedDays(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(3, 0), nil)
	start := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	end := start.AddDate(0, 0, 4)
	var users []bugReproUser
	result := db.Session(&gorm.Session{DryRun: true}).
		Where("created_at BETWEEN ? AND ?", start, end).Find(&users)
	if result.Error != nil {
		t.Fatalf("范围查询构建失败: %v", result.Error)
	}
	sqlText := result.Statement.SQL.String()
	t.Logf("实际生成 SQL: %s", sqlText)
	// 预期直接来自业务请求的五个日期，不调用生产代码的路由辅助函数计算答案。
	for _, table := range []string{
		"gs_bug_repro_users_20260801", "gs_bug_repro_users_20260802",
		"gs_bug_repro_users_20260803", "gs_bug_repro_users_20260804",
		"gs_bug_repro_users_20260805",
	} {
		if !strings.Contains(sqlText, table) {
			t.Errorf("明确请求 8 月 1～5 日，但查询漏掉分表 %s", table)
		}
	}
}

// TestBugRepro02 验证一个分表缺失后，Scan 必须继续读取剩余分表，不能 panic。
func TestBugRepro02ScanMustSurviveMissingShardRetry(t *testing.T) {
	start := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	businessQueries := 0
	backend := &bugReproBackend{}
	backend.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
		if strings.Contains(strings.ToLower(query), "information_schema.tables") {
			count := int64(1)
			if args[0].Value == "gs_bug_repro_users_20260802" {
				count = 0
			}
			return bugReproRowsOf([]string{"count"}, []driver.Value{count}), nil
		}
		businessQueries++
		if businessQueries == 1 {
			return nil, &mysqlDriver.MySQLError{Number: 1146, Message: "Table 'repro.gs_bug_repro_users_20260802' doesn't exist"}
		}
		return bugReproRowsOf([]string{"id", "score", "created_at"}, []driver.Value{int64(1), int64(7), start}), nil
	}
	db := openBugReproDB(t, bugReproConfig(3, 0), backend)
	defer func() {
		if recovered := recover(); recovered != nil {
			t.Errorf("缺表后已执行 %d 次业务查询，Scan 应读取剩余记录，却发生 panic: %v", businessQueries, recovered)
		}
	}()
	var users []bugReproUser
	result := db.Model(&bugReproUser{}).
		Where("created_at BETWEEN ? AND ?", start, start.AddDate(0, 0, 2)).Scan(&users)
	if result.Error != nil {
		t.Fatalf("缺表重试应成功: %v", result.Error)
	}
	if businessQueries != 2 || len(users) != 1 || users[0].Score != 7 {
		t.Fatalf("预期重试后读取一条 score=7 的记录，查询次数=%d，结果=%+v", businessQueries, users)
	}
}

// TestBugRepro03 验证单表路由后，WHERE 中的表限定名必须仍能解析到 FROM 中的表。
func TestBugRepro03QualifiedConditionMustResolveToSourceTable(t *testing.T) {
	db := openBugReproDB(t, bugReproConfig(3, 0), nil)
	at := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	var users []bugReproUser
	result := db.Session(&gorm.Session{DryRun: true}).
		Where("gs_bug_repro_users.created_at = ?", at).Find(&users)
	if result.Error != nil {
		t.Fatalf("单表查询构建失败: %v", result.Error)
	}
	sqlText := result.Statement.SQL.String()
	t.Logf("实际生成 SQL: %s", sqlText)
	statement, err := sqlparser.NewTestParser().Parse(sqlText)
	if err != nil {
		t.Fatalf("解析生成 SQL 失败: %v", err)
	}
	selectStmt := statement.(*sqlparser.Select)
	source := selectStmt.From[0].(*sqlparser.AliasedTableExpr)
	sourceName := source.As.String()
	if sourceName == "" {
		sourceName = source.Expr.(sqlparser.TableName).Name.String()
	}
	condition := selectStmt.Where.Expr.(*sqlparser.ComparisonExpr)
	qualifier := condition.Left.(*sqlparser.ColName).Qualifier.Name.String()
	if qualifier != sourceName {
		t.Fatalf("WHERE 引用 %s.created_at，但 FROM 中只有 %s，MySQL 无法解析该列", qualifier, sourceName)
	}
}

// TestBugRepro04 验证普通 Create 首次建当前分表时，保留窗口外的旧表必须被清理。
func TestBugRepro04DefaultCreateMustApplyRetention(t *testing.T) {
	t.Run("默认事务", func(t *testing.T) { bugReproRetentionAfterCreate(t, false) })
	t.Run("关闭默认事务", func(t *testing.T) { bugReproRetentionAfterCreate(t, true) })
}

func bugReproRetentionAfterCreate(t *testing.T, skip bool) {
	t.Helper()
	now := time.Now().UTC()
	currentTable := "gs_bug_repro_users_" + now.Format("20060102")
	expiredTable := "gs_bug_repro_users_" + now.AddDate(0, 0, -2).Format("20060102")
	tables := map[string]bool{expiredTable: true}
	insertAttempts := 0
	backend := &bugReproBackend{}
	backend.query = func(query string, args []driver.NamedValue) (driver.Rows, error) {
		lower := strings.ToLower(query)
		switch {
		case strings.Contains(lower, "information_schema.tables"):
			if strings.Contains(lower, "count(*)") {
				count := int64(0)
				for _, arg := range args {
					if table, ok := arg.Value.(string); ok && tables[table] {
						count = 1
					}
				}
				return bugReproRowsOf([]string{"count"}, []driver.Value{count}), nil
			}
			var data [][]driver.Value
			for table, exists := range tables {
				if exists {
					data = append(data, []driver.Value{table})
				}
			}
			return bugReproRowsOf([]string{"TABLE_NAME"}, data...), nil
		case strings.Contains(lower, "database()"), strings.Contains(lower, "information_schema.schemata"):
			return bugReproRowsOf([]string{"database"}, []driver.Value{"repro"}), nil
		default:
			t.Fatalf("未预期的元数据 SQL: %s", query)
			return nil, driver.ErrSkip
		}
	}
	backend.exec = func(query string, _ []driver.NamedValue) (driver.Result, error) {
		lower := strings.ToLower(query)
		switch {
		case strings.HasPrefix(lower, "insert into"):
			insertAttempts++
			if !tables[currentTable] {
				return nil, &mysqlDriver.MySQLError{Number: 1146, Message: "current shard doesn't exist"}
			}
		case strings.HasPrefix(lower, "create table"):
			tables[currentTable] = true
		case strings.HasPrefix(lower, "drop table") && strings.Contains(query, expiredTable):
			tables[expiredTable] = false
		default:
			t.Fatalf("未预期的写入 SQL: %s", query)
		}
		return bugReproResult(1), nil
	}
	db := openBugReproDB(t, bugReproConfig(1, 1), backend)
	db = db.Session(&gorm.Session{SkipDefaultTransaction: skip})
	result := db.Create(&bugReproUser{Score: 7, CreatedAt: now})
	if result.Error != nil {
		t.Fatalf("自动建表并插入应成功: %v", result.Error)
	}
	wantBegins := 1
	if skip {
		wantBegins = 0
	}
	if backend.begins != wantBegins || !tables[currentTable] || insertAttempts != 2 || result.RowsAffected != 1 {
		t.Fatalf("复现前置条件不成立: 事务=%d，当前表=%t，插入次数=%d，影响行数=%d", backend.begins, tables[currentTable], insertAttempts, result.RowsAffected)
	}
	if tables[expiredTable] {
		t.Fatalf("普通 Create 已建当前分表并提交，但 MaxRetainTables=1 仍保留过期表 %s", expiredTable)
	}
}

// TestBugRepro05 验证普通子查询表缺失时，跨分表写入必须向调用方返回错误。
func TestBugRepro05RawWriteMustReportMissingLookupTable(t *testing.T) {
	writeAttempts := 0
	backend := &bugReproBackend{}
	backend.query = func(query string, _ []driver.NamedValue) (driver.Rows, error) {
		if !strings.Contains(strings.ToLower(query), "information_schema.tables") {
			t.Fatalf("未预期的元数据查询: %s", query)
		}
		// 两张目标分表均存在，缺失的是 UPDATE 子查询访问的普通表。
		return bugReproRowsOf([]string{"count"}, []driver.Value{int64(1)}), nil
	}
	backend.exec = func(query string, _ []driver.NamedValue) (driver.Result, error) {
		if !strings.Contains(query, "missing_lookup") {
			t.Fatalf("预期子查询保留普通表名，实际 SQL: %s", query)
		}
		writeAttempts++
		return nil, &mysqlDriver.MySQLError{Number: 1146, Message: "Table 'repro.missing_lookup' doesn't exist"}
	}
	db := openBugReproDB(t, bugReproConfig(2, 0), backend)
	start := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	result := db.Exec(
		"UPDATE gs_bug_repro_users SET score = (SELECT score FROM missing_lookup LIMIT 1) WHERE created_at BETWEEN ? AND ?",
		start, start.AddDate(0, 0, 1),
	)
	if writeAttempts == 0 {
		t.Fatal("复现前置条件不成立：没有执行 Raw 写入")
	}
	var mysqlErr *mysqlDriver.MySQLError
	if !errors.As(result.Error, &mysqlErr) || mysqlErr.Number != 1146 {
		t.Fatalf("普通子查询表缺失应返回 1146，实际 err=%v，RowsAffected=%d，写入次数=%d", result.Error, result.RowsAffected, writeAttempts)
	}
}

// 精确路由的唯一分表缺失，也必须遵守 Find 清空切片和 First 返回未找到的业务语义。
func TestBugRepro06SingleMissingShardUsesEmptyReadSemantics(t *testing.T) {
	backend := &bugReproBackend{}
	backend.query = func(query string, _ []driver.NamedValue) (driver.Rows, error) {
		lower := strings.ToLower(query)
		if strings.Contains(lower, "information_schema.tables") {
			return bugReproRowsOf([]string{"count"}, []driver.Value{int64(0)}), nil
		}
		if strings.Contains(lower, "from dual") {
			return bugReproRowsOf([]string{"gorm_sharding_empty"}), nil
		}
		return nil, &mysqlDriver.MySQLError{Number: 1146, Message: "requested shard doesn't exist"}
	}
	db := openBugReproDB(t, bugReproConfig(1, 0), backend)
	at := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	users := []bugReproUser{{Score: 99}}
	if err := db.Where("created_at = ?", at).Find(&users).Error; err != nil || len(users) != 0 {
		t.Errorf("缺表 Find 应清空原有结果: users=%+v err=%v", users, err)
	}
	var user bugReproUser
	if err := db.Where("created_at = ?", at).First(&user).Error; !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Errorf("缺表 First 应返回 ErrRecordNotFound，实际 %v", err)
	}
}

// 以下驱动桩只转交 SQL 和返回预设数据，让 database/sql 提供真实 Rows、Row 和事务对象。
type bugReproBackend struct {
	t      *testing.T
	query  func(string, []driver.NamedValue) (driver.Rows, error)
	exec   func(string, []driver.NamedValue) (driver.Result, error)
	begins int
}

func (b *bugReproBackend) Connect(context.Context) (driver.Conn, error) {
	return &bugReproConn{backend: b}, nil
}

func (b *bugReproBackend) Driver() driver.Driver { return b }

func (b *bugReproBackend) Open(string) (driver.Conn, error) {
	return b.Connect(context.Background())
}

type bugReproConn struct{ backend *bugReproBackend }

func (c *bugReproConn) Prepare(string) (driver.Stmt, error) { return nil, driver.ErrSkip }
func (c *bugReproConn) Close() error                        { return nil }

func (c *bugReproConn) Begin() (driver.Tx, error) {
	c.backend.begins++
	return bugReproTx{}, nil
}

func (c *bugReproConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if c.backend.query == nil {
		c.backend.t.Fatalf("未预期的数据库查询: %s", query)
		return nil, driver.ErrSkip
	}
	return c.backend.query(query, args)
}

func (c *bugReproConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if c.backend.exec == nil {
		c.backend.t.Fatalf("未预期的数据库写入: %s", query)
		return nil, driver.ErrSkip
	}
	return c.backend.exec(query, args)
}

type bugReproTx struct{}

func (bugReproTx) Commit() error   { return nil }
func (bugReproTx) Rollback() error { return nil }

type bugReproResult int64

func (bugReproResult) LastInsertId() (int64, error)   { return 1, nil }
func (r bugReproResult) RowsAffected() (int64, error) { return int64(r), nil }

type bugReproRows struct {
	columns []string
	data    [][]driver.Value
	index   int
}

func bugReproRowsOf(columns []string, data ...[]driver.Value) driver.Rows {
	return &bugReproRows{columns: columns, data: data}
}

func (r *bugReproRows) Columns() []string { return r.columns }
func (r *bugReproRows) Close() error      { return nil }

func (r *bugReproRows) Next(dest []driver.Value) error {
	if r.index == len(r.data) {
		return io.EOF
	}
	copy(dest, r.data[r.index])
	r.index++
	return nil
}
