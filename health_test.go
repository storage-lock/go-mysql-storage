package mysql_storage

import (
	"context"
	"os"
	"testing"

	"github.com/storage-lock/go-storage"
	"github.com/stretchr/testify/assert"
)

// TestMysqlStorageHealth 连真实 MySQL 验证 HealthCheckable：
// 连得上时返回 nil；连接池 Shutdown 之后必须报错；零值不得 panic。
//
// MySQL 的健康检查来自嵌入的 SqlBasedStorage，这条用例同时确认方言层
// 没有把它遮蔽掉，以及 nil 嵌入指针对它不构成 SIGSEGV。
func TestMysqlStorageHealth(t *testing.T) {
	dsn := os.Getenv("STORAGE_LOCK_MYSQL_DSN")
	if dsn == "" {
		dsn = "root:rootpass@tcp(127.0.0.1:13309)/storage_lock_test?parseTime=true"
	}
	ctx := context.Background()
	cm := NewMysqlConnectionManagerFromDsn(dsn)
	s, err := NewMysqlStorage(ctx, NewMysqlStorageOptions().
		SetConnectionManager(cm).
		SetTableName("health_probe"))
	if err != nil {
		t.Skipf("MySQL 不可用，跳过：%v", err)
	}
	var health storage.HealthCheckable = s
	assert.Nil(t, health.Health(ctx))

	assert.Nil(t, cm.Shutdown(ctx))
	assert.NotNil(t, health.Health(ctx))

	// 零值方言的嵌入指针为 nil：探针必须回错误，不能 SIGSEGV 打挂进程。
	var zero MysqlStorage
	assert.NotNil(t, zero.Health(ctx))
}
