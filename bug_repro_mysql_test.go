package gorm_sharding_test

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	mysqlDriver "github.com/go-sql-driver/mysql"
	sharding "github.com/jinsuojinsuo/gorm_sharding"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	"gorm.io/gorm/schema"
)

type bugLiveUser struct {
	ID        uint64 `gorm:"primaryKey;autoIncrement"`
	Score     int
	CreatedAt time.Time
}

// openBugLiveDB 为每个用例使用独立表前缀，只清理该前缀下由用例创建的真实表。
func openBugLiveDB(t *testing.T, scan, retain int) (*gorm.DB, *gorm.DB, string) {
	t.Helper()
	return openBugLiveModelDB(t, scan, retain, &bugLiveUser{})
}

func openBugLiveModelDB(t *testing.T, scan, retain int, model interface{}) (*gorm.DB, *gorm.DB, string) {
	t.Helper()
	return openBugLiveConfiguredDB(t, model, sharding.ShardingConfig{
		ShardingKey: "created_at", Strategy: sharding.DayStrategy, Location: time.UTC,
		MaxScanTables: scan, MaxRetainTables: retain, AutoCreateTable: true,
	})
}

func openBugLiveConfiguredDB(t *testing.T, model interface{}, cfg sharding.ShardingConfig) (*gorm.DB, *gorm.DB, string) {
	t.Helper()
	dsn := os.Getenv("GORM_SHARDING_TEST_DSN")
	if dsn == "" {
		t.Skip("真实 MySQL 回归需要设置 GORM_SHARDING_TEST_DSN")
	}
	raw, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatalf("连接测试库失败: %v", err)
	}
	pool, err := raw.DB()
	if err != nil {
		t.Fatalf("获取数据库连接池失败: %v", err)
	}
	prefix := fmt.Sprintf("gs_live_%d_", time.Now().UnixNano())
	t.Cleanup(func() {
		defer pool.Close()
		var tables []string
		if err := raw.Raw("SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND LEFT(TABLE_NAME, ?) = ?", len(prefix), prefix).Scan(&tables).Error; err != nil {
			t.Errorf("查询测试表失败: %v", err)
			return
		}
		for _, table := range tables {
			if !strings.HasPrefix(table, prefix) {
				t.Errorf("拒绝清理非当前用例表 %s", table)
				continue
			}
			if err := raw.Exec("DROP TABLE IF EXISTS `" + strings.ReplaceAll(table, "`", "``") + "`").Error; err != nil {
				t.Errorf("清理测试表 %s 失败: %v", table, err)
			}
		}
	})
	naming := schema.NamingStrategy{TablePrefix: prefix}
	db, err := gorm.Open(mysql.New(mysql.Config{
		Conn:          pool,
		DSNConfig:     raw.Dialector.(*mysql.Dialector).DSNConfig,
		ServerVersion: raw.Dialector.(*mysql.Dialector).ServerVersion,
	}), &gorm.Config{NamingStrategy: naming, Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatalf("初始化分表连接失败: %v", err)
	}
	statement := &gorm.Statement{DB: db}
	if err := statement.Parse(model); err != nil {
		t.Fatalf("解析测试模型失败: %v", err)
	}
	logical := statement.Schema.Table
	plugin := sharding.New()
	cfg.TablePrefix = logical
	if err := plugin.Register(cfg); err != nil {
		t.Fatalf("注册插件失败: %v", err)
	}
	if err := db.Use(plugin); err != nil {
		t.Fatalf("安装插件失败: %v", err)
	}
	return db, raw, logical
}

func seedBugLiveUser(t *testing.T, raw *gorm.DB, logical string, at time.Time, score int) string {
	t.Helper()
	table := logical + "_" + at.UTC().Format("20060102")
	if err := raw.Table(table).AutoMigrate(&bugLiveUser{}); err != nil {
		t.Fatalf("预建分表失败: %v", err)
	}
	if err := raw.Table(table).Create(&bugLiveUser{Score: score, CreatedAt: at}).Error; err != nil {
		t.Fatalf("插入基准数据失败: %v", err)
	}
	return table
}

func TestBugLive01RangeReturnsAllRequestedRows(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 3, 0)
	start := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	for day := 0; day < 5; day++ {
		seedBugLiveUser(t, raw, logical, start.AddDate(0, 0, day), day+1)
	}
	var users []bugLiveUser
	if err := db.Where("created_at BETWEEN ? AND ?", start, start.AddDate(0, 0, 4)).Order("score").Find(&users).Error; err != nil {
		t.Fatalf("范围查询失败: %v", err)
	}
	if len(users) != 5 || users[0].Score != 1 || users[4].Score != 5 {
		t.Fatalf("五天范围应完整返回 score=1～5，实际 %+v", users)
	}
}

func TestBugLive02ScanAndRowsRetryMissingShard(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 3, 0)
	start := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	seedBugLiveUser(t, raw, logical, start, 1)
	seedBugLiveUser(t, raw, logical, start.AddDate(0, 0, 2), 3)
	// 中间日期缺表时，既验证跨表重试，也验证只剩一张表时的退化路径。
	for _, scenario := range []struct {
		name string
		days int
		want int
	}{{"仍有两张表", 2, 2}, {"退化成单表", 1, 1}} {
		t.Run(scenario.name, func(t *testing.T) {
			var users []bugLiveUser
			if err := db.Model(&bugLiveUser{}).Where("created_at BETWEEN ? AND ?", start, start.AddDate(0, 0, scenario.days)).Scan(&users).Error; err != nil {
				t.Fatalf("Scan 缺表重试失败: %v", err)
			}
			if len(users) != scenario.want {
				t.Fatalf("Scan 预期 %d 条，实际 %+v", scenario.want, users)
			}
		})
	}
	rows, err := db.Model(&bugLiveUser{}).Where("created_at BETWEEN ? AND ?", start, start.AddDate(0, 0, 2)).Rows()
	if err != nil || rows == nil {
		t.Fatalf("Rows 缺表重试必须返回可读结果集: rows=%v err=%v", rows, err)
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		count++
	}
	if rows.Err() != nil || count != 2 {
		t.Fatalf("Rows 应返回两条数据: count=%d err=%v", count, rows.Err())
	}
	users := []bugLiveUser{{Score: 99}}
	missingAt := start.AddDate(0, 0, 1)
	if err := db.Where("created_at = ?", missingAt).Find(&users).Error; err != nil || len(users) != 0 {
		t.Errorf("唯一目标分表缺失时 Find 应清空原有结果: users=%+v err=%v", users, err)
	}
	var user bugLiveUser
	if err := db.Where("created_at = ?", missingAt).First(&user).Error; !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Errorf("唯一目标分表缺失时 First 应返回 ErrRecordNotFound: %v", err)
	}
}

func TestBugLive03QualifiedCRUDAndExplicitAlias(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 3, 0)
	at := time.Date(2026, 8, 4, 12, 0, 0, 0, time.UTC)
	seedBugLiveUser(t, raw, logical, at, 7)
	var users []bugLiveUser
	if err := db.Where(logical+".created_at = ?", at).Find(&users).Error; err != nil || len(users) != 1 {
		t.Fatalf("逻辑表限定查询失败: users=%+v err=%v", users, err)
	}
	if err := db.Table(logical+" AS u").Where("u.created_at = ?", at).Find(&users).Error; err != nil || len(users) != 1 {
		t.Fatalf("显式别名查询失败: users=%+v err=%v", users, err)
	}
	updated := db.Model(&bugLiveUser{}).Where(logical+".created_at = ?", at).Update("score", 11)
	if updated.Error != nil || updated.RowsAffected != 1 {
		t.Fatalf("逻辑表限定更新失败: rows=%d err=%v", updated.RowsAffected, updated.Error)
	}
	deleted := db.Where(logical+".created_at = ?", at).Delete(&bugLiveUser{})
	if deleted.Error != nil || deleted.RowsAffected != 1 {
		t.Fatalf("逻辑表限定删除失败: rows=%d err=%v", deleted.RowsAffected, deleted.Error)
	}
}

func TestBugLive04RetentionAfterOwnedTransaction(t *testing.T) {
	for _, scenario := range []struct {
		name     string
		skip     bool
		batch    bool
		external bool
	}{{name: "默认事务"}, {name: "无默认事务", skip: true}, {name: "插件内部事务", skip: true, batch: true}, {name: "业务外层事务", external: true}} {
		t.Run(scenario.name, func(t *testing.T) {
			db, raw, logical := openBugLiveDB(t, 1, 1)
			now := time.Now().UTC().Truncate(time.Second)
			oldTable := seedBugLiveUser(t, raw, logical, now.AddDate(0, 0, -2), 1)
			writeDB := db.Session(&gorm.Session{SkipDefaultTransaction: scenario.skip})
			if scenario.external {
				writeDB = writeDB.Begin()
				if writeDB.Error != nil {
					t.Fatalf("开启外层事务失败: %v", writeDB.Error)
				}
				defer writeDB.Rollback()
			}
			var result *gorm.DB
			if scenario.batch {
				result = writeDB.Create(&[]bugLiveUser{{Score: 2, CreatedAt: now.AddDate(0, 0, -1)}, {Score: 3, CreatedAt: now}})
			} else {
				result = writeDB.Create(&bugLiveUser{Score: 3, CreatedAt: now})
			}
			if result.Error != nil {
				t.Fatalf("首次建表并插入失败: %v", result.Error)
			}
			if exists := raw.Migrator().HasTable(oldTable); exists != scenario.external {
				t.Fatalf("过期表存在=%t；自有事务应清理，业务外层事务应保留", exists)
			}
		})
	}
}

func TestBugLive05MissingLookupErrorIsReturned(t *testing.T) {
	db, raw, logical := openBugLiveDB(t, 2, 0)
	start := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	seedBugLiveUser(t, raw, logical, start, 1)
	seedBugLiveUser(t, raw, logical, start.AddDate(0, 0, 1), 2)
	result := db.Exec("UPDATE `"+logical+"` SET score = (SELECT score FROM gs_missing_lookup LIMIT 1) WHERE created_at BETWEEN ? AND ?", start, start.AddDate(0, 0, 1))
	var mysqlErr *mysqlDriver.MySQLError
	if !errors.As(result.Error, &mysqlErr) || mysqlErr.Number != 1146 {
		t.Fatalf("普通表缺失必须返回 MySQL 1146，实际 rows=%d err=%v", result.RowsAffected, result.Error)
	}
}
