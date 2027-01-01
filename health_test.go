package leveldb_storage

import (
	"context"
	"os"
	"testing"

	"github.com/storage-lock/go-storage"
	"github.com/stretchr/testify/assert"
)

// TestLevelDBStorageHealth 验证 HealthCheckable：已初始化的库可读即健康，
// 关闭后必须报错（否则 /health 会把已经关掉的库报成 ok）。
func TestLevelDBStorageHealth(t *testing.T) {
	ctx := context.Background()
	tmpDir, err := os.MkdirTemp("", "storage-lock-leveldb-health-*")
	assert.Nil(t, err)
	defer os.RemoveAll(tmpDir)

	s, err := NewLevelDBStorage(ctx, &LevelDBStorageOptions{
		ConnectionManager: NewLevelDBConnectionManagerFromPath(tmpDir),
		KeyPrefix:         "health_probe",
	})
	assert.Nil(t, err)

	// 接口断言：/health 通过类型断言发现能力，必须是真实现。
	var health storage.HealthCheckable = s
	assert.Nil(t, health.Health(ctx))

	// 取消的 ctx 立刻返回，不做任何 IO。
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	assert.NotNil(t, health.Health(canceled))

	// 零值（未 Init）也必须回错误而不是 panic。
	var zero LevelDBStorage
	assert.NotNil(t, zero.Health(ctx))

	// 关闭底层库后探活失败。
	assert.Nil(t, s.Close(ctx))
	assert.NotNil(t, health.Health(ctx))
}
