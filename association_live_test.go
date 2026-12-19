package gorm_sharding_test

import (
	"testing"
	"time"

	sharding "github.com/jinsuojinsuo/gorm_sharding"
)

type associationLiveUser struct {
	ID        uint64 `gorm:"primaryKey;autoIncrement"`
	ParentID  uint64
	Score     int
	CreatedAt time.Time
	Children  []associationLiveUser `gorm:"foreignKey:ParentID"`
}

func TestAssociationLiveCreateAcrossShards(t *testing.T) {
	db, raw, logical := openBugLiveConfiguredDB(t, &associationLiveUser{}, sharding.ShardingConfig{
		ShardingKey: "created_at", Strategy: sharding.DayStrategy, Location: time.UTC, MaxScanTables: 2,
	})
	first := time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC)
	parents := []associationLiveUser{
		{Score: 1, CreatedAt: first, Children: []associationLiveUser{{Score: 11, CreatedAt: first}}},
		{Score: 2, CreatedAt: first.AddDate(0, 0, 1), Children: []associationLiveUser{{Score: 22, CreatedAt: first.AddDate(0, 0, 1)}}},
	}
	for _, suffix := range []string{"20260801", "20260802"} {
		if err := raw.Exec("CREATE TABLE `" + logical + "_" + suffix + "` (id BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT, parent_id BIGINT UNSIGNED, score INT, created_at DATETIME)").Error; err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Create(&parents).Error; err != nil {
		t.Fatalf("跨分表创建父子实体失败: %v", err)
	}
	for index, suffix := range []string{"20260801", "20260802"} {
		var stored []associationLiveUser
		if err := raw.Table(logical + "_" + suffix).Order("id").Find(&stored).Error; err != nil {
			t.Fatal(err)
		}
		if len(stored) != 2 || stored[0].Score != parents[index].Score || stored[1].Score != parents[index].Children[0].Score || stored[1].ParentID != stored[0].ID {
			t.Fatalf("每个周期只应包含一对父子记录，且外键正确: rows=%+v", stored)
		}
		if parents[index].Children[0].ID != stored[1].ID {
			t.Fatalf("子记录 ID 必须回填到原对象: parent=%+v rows=%+v", parents[index], stored)
		}
	}
	t.Run("更新时新增关联", func(t *testing.T) {
		for index := range parents {
			parents[index].Children = []associationLiveUser{{Score: 31 + index, CreatedAt: parents[index].CreatedAt}}
		}
		result := db.Model(&parents).Update("score", 7)
		if result.Error != nil || result.RowsAffected != 2 {
			t.Fatalf("跨表更新应让关联由外层正常保存: rows=%d err=%v", result.RowsAffected, result.Error)
		}
		for index, suffix := range []string{"20260801", "20260802"} {
			var count int64
			if err := raw.Table(logical+"_"+suffix).Where("score = ? AND parent_id = ?", 31+index, parents[index].ID).Count(&count).Error; err != nil || count != 1 {
				t.Fatalf("每张表只应新增一个正确关联的子记录: count=%d err=%v", count, err)
			}
		}
	})
}
