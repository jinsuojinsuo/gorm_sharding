package gorm_sharding

import (
	"math"
	"os"
	"testing"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

// optimizationLiveDB 将实测限制在专用数据库的固定测试表，并在用例结束时删除测试表。
func optimizationLiveDB(t *testing.T) (*gorm.DB, *gorm.DB) {
	t.Helper()
	dsn := os.Getenv("GORM_SHARDING_OPT_DSN")
	if dsn == "" {
		t.Skip("设置 GORM_SHARDING_OPT_DSN 后执行独立 MySQL 实测")
	}
	raw, err := gorm.Open(mysql.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	pool, err := raw.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pool.Close() })
	const physical = "optimization_guard_20260801"
	if err := raw.Table(physical).Migrator().CreateTable(&optimizationGuardRecord{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := raw.Migrator().DropTable(physical); err != nil {
			t.Error(err)
		}
	})
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: pool}), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	plugin := New()
	if err := plugin.Register(ShardingConfig{
		TablePrefix: "optimization_guard", ShardingKey: "created_at", Strategy: DayStrategy,
		Location: time.UTC, MaxScanTables: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Use(plugin); err != nil {
		t.Fatal(err)
	}
	return db, raw
}

func TestOptimizationLiveUpdateSelectionKeepsPhysicalShardConsistent(t *testing.T) {
	db, raw := optimizationLiveDB(t)
	const physical = "optimization_guard_20260801"
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	if err := raw.Table(physical).Create(&optimizationGuardRecord{ID: 1, Score: 1, CreatedAt: at}).Error; err != nil {
		t.Fatal(err)
	}
	blocked := db.Model(&optimizationGuardRecord{}).Where("id = ? AND created_at = ?", 1, at).
		Select("optimization_guard.*").Updates(optimizationGuardRecord{Score: 9, CreatedAt: at.AddDate(0, 0, 1)})
	if blocked.Error == nil {
		t.Fatal("修改分表时间的限定通配符更新必须被拒绝")
	}
	foreignOmit := db.Model(&optimizationGuardRecord{}).Where("id = ? AND created_at = ?", 1, at).
		Omit("other_table.created_at").Updates(optimizationGuardRecord{Score: 9, CreatedAt: at.AddDate(0, 0, 1)})
	if foreignOmit.Error == nil {
		t.Fatal("其他表的 Omit 不能放行本表分表时间修改")
	}
	var stored optimizationGuardRecord
	if err := raw.Table(physical).First(&stored, 1).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Score != 1 || !stored.CreatedAt.Equal(at) {
		t.Fatalf("被拒绝的更新不能改变原始记录：%+v", stored)
	}
	updated := db.Model(&optimizationGuardRecord{}).Where("id = ? AND created_at = ?", 1, at).
		Select("*").Updates(map[string]interface{}{"score": 9})
	if updated.Error != nil || updated.RowsAffected != 1 {
		t.Fatalf("仅更新业务字段应成功：err=%v rows=%d", updated.Error, updated.RowsAffected)
	}
	if err := raw.Table(physical).First(&stored, 1).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Score != 9 || !stored.CreatedAt.Equal(at) {
		t.Fatalf("安全更新必须修改 score 并保留分表时间：%+v", stored)
	}
}

func TestOptimizationLiveRawPaginationKeepsParameterOrder(t *testing.T) {
	db, raw := optimizationLiveDB(t)
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	fixtures := []optimizationGuardRecord{{ID: 1, CreatedAt: at}, {ID: 2, CreatedAt: at}, {ID: 3, CreatedAt: at}, {ID: 4, CreatedAt: at}}
	if err := raw.Table("optimization_guard_20260801").Create(&fixtures).Error; err != nil {
		t.Fatal(err)
	}
	var records []optimizationGuardRecord
	result := db.Raw("SELECT id FROM optimization_guard WHERE created_at = ? ORDER BY id LIMIT ? OFFSET ?", at, 2, 1).Scan(&records)
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	// 跳过首行并取两行，不能因 AST 将分页改写成 OFFSET,LIMIT 而交换参数含义。
	if len(records) != 2 || records[0].ID != 2 || records[1].ID != 3 {
		t.Fatalf("分页应返回 ID 2、3，实际为 %+v", records)
	}
}

func TestOptimizationLiveRawWriteSubqueryKeepsParameterOrder(t *testing.T) {
	db, raw := optimizationLiveDB(t)
	if err := raw.Table("optimization_lookup").Migrator().CreateTable(&optimizationGuardRecord{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := raw.Migrator().DropTable("optimization_lookup"); err != nil {
			t.Error(err)
		}
	})
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	if err := raw.Table("optimization_lookup").Create(&[]optimizationGuardRecord{
		{ID: 1, Score: 10, CreatedAt: at}, {ID: 2, Score: 20, CreatedAt: at}, {ID: 3, Score: 30, CreatedAt: at},
	}).Error; err != nil {
		t.Fatal(err)
	}
	if err := raw.Table("optimization_guard_20260801").Create(&optimizationGuardRecord{ID: 1, CreatedAt: at}).Error; err != nil {
		t.Fatal(err)
	}
	result := db.Exec("UPDATE optimization_guard SET score = (SELECT score FROM optimization_lookup ORDER BY id LIMIT ? OFFSET ?) WHERE created_at = ?", 1, 2, at)
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	var stored optimizationGuardRecord
	if err := raw.Table("optimization_guard_20260801").First(&stored, 1).Error; err != nil {
		t.Fatal(err)
	}
	if stored.Score != 30 || result.RowsAffected != 1 {
		t.Fatalf("更新必须读取第三条参考记录：stored=%+v rows=%d", stored, result.RowsAffected)
	}
}

func TestOptimizationLivePaginationBoundaries(t *testing.T) {
	db, raw := optimizationLiveDB(t)
	const second = "optimization_guard_20260802"
	if err := raw.Table(second).Migrator().CreateTable(&optimizationGuardRecord{}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := raw.Migrator().DropTable(second); err != nil {
			t.Error(err)
		}
	})
	at := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	if err := raw.Table("optimization_guard_20260801").Create(&optimizationGuardRecord{ID: 1, CreatedAt: at}).Error; err != nil {
		t.Fatal(err)
	}
	if err := raw.Table(second).Create(&optimizationGuardRecord{ID: 2, CreatedAt: at.AddDate(0, 0, 1)}).Error; err != nil {
		t.Fatal(err)
	}
	t.Run("large_limit", func(t *testing.T) {
		var records []optimizationGuardRecord
		result := db.Where("created_at IN ?", []time.Time{at, at.AddDate(0, 0, 1)}).
			Order("id").Limit(math.MaxInt).Offset(1).Find(&records)
		if result.Error != nil {
			t.Fatal(result.Error)
		}
		if len(records) != 1 || records[0].ID != 2 {
			t.Fatalf("合法的大 LIMIT 应保留第二条记录：%+v", records)
		}
	})
	t.Run("negative_offset", func(t *testing.T) {
		limit := 1
		var records []optimizationGuardRecord
		result := db.Clauses(clause.Limit{Limit: &limit, Offset: -1}).
			Where("created_at IN ?", []time.Time{at, at.AddDate(0, 0, 1)}).Order("id").Find(&records)
		if result.Error != nil {
			t.Fatal(result.Error)
		}
		if len(records) != 1 || records[0].ID != 1 {
			t.Fatalf("负 OFFSET 应按 GORM 行为忽略并返回首条记录：%+v", records)
		}
	})
	t.Run("found_rows", func(t *testing.T) {
		if err := raw.Table("optimization_guard_20260801").Create(&optimizationGuardRecord{ID: 3, CreatedAt: at}).Error; err != nil {
			t.Fatal(err)
		}
		if err := raw.Table(second).Create(&optimizationGuardRecord{ID: 4, CreatedAt: at.AddDate(0, 0, 1)}).Error; err != nil {
			t.Fatal(err)
		}
		var records []optimizationGuardRecord
		var total int64
		// FOUND_ROWS 是连接级结果，必须与分页查询在同一条连接上读取。
		err := db.Connection(func(tx *gorm.DB) error {
			result := tx.Select("SQL_CALC_FOUND_ROWS id").Where("created_at IN ?", []time.Time{at, at.AddDate(0, 0, 1)}).
				Order("id").Limit(1).Find(&records)
			if result.Error != nil {
				return result.Error
			}
			return tx.Raw("SELECT FOUND_ROWS()").Scan(&total).Error
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(records) != 1 || records[0].ID != 1 || total != 4 {
			t.Fatalf("分页只返回首行，FOUND_ROWS 必须保留完整的四行：rows=%+v total=%d", records, total)
		}
	})
}
