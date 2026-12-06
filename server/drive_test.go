package server

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewConfigReadsRootFSRateLimiter(t *testing.T) {
	config, err := NewConfig("testdata/config1.yaml")
	require.NoError(t, err)

	assert.Nil(t, config.Pools[0].Firecracker.RootFSRateLimiter)
	assert.Equal(t, &FirecrackerRateLimiterConfig{
		Bandwidth: &FirecrackerTokenBucketConfig{Size: 524288000, RefillTimeMs: 1000, OneTimeBurst: 1073741824},
		Ops:       &FirecrackerTokenBucketConfig{Size: 20000, RefillTimeMs: 1000},
	}, config.Pools[1].Firecracker.RootFSRateLimiter)
}

func TestRootFSDriveWithoutRateLimiter(t *testing.T) {
	drive := rootFSDrive("/dev/mapper/snap-1", &FirecrackerConfig{})

	body, err := json.Marshal(drive)
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"drive_id": "rootfs",
		"path_on_host": "/dev/mapper/snap-1",
		"is_root_device": true,
		"is_read_only": false
	}`, string(body))
}

func TestRootFSDriveSendsRateLimiterToFirecracker(t *testing.T) {
	drive := rootFSDrive("/dev/mapper/snap-1", &FirecrackerConfig{
		RootFSRateLimiter: &FirecrackerRateLimiterConfig{
			Bandwidth: &FirecrackerTokenBucketConfig{Size: 524288000, RefillTimeMs: 1000, OneTimeBurst: 1073741824},
			Ops:       &FirecrackerTokenBucketConfig{Size: 20000, RefillTimeMs: 1000},
		},
	})

	require.NoError(t, drive.Validate(nil))
	body, err := json.Marshal(drive)
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"drive_id": "rootfs",
		"path_on_host": "/dev/mapper/snap-1",
		"is_root_device": true,
		"is_read_only": false,
		"rate_limiter": {
			"bandwidth": {"size": 524288000, "refill_time": 1000, "one_time_burst": 1073741824},
			"ops": {"size": 20000, "refill_time": 1000}
		}
	}`, string(body))
}

func TestConfigValidateRootFSRateLimiter(t *testing.T) {
	valid := &FirecrackerTokenBucketConfig{Size: 1000, RefillTimeMs: 1000}

	tests := []struct {
		name    string
		limiter *FirecrackerRateLimiterConfig
		wantErr string
	}{
		{name: "ops only", limiter: &FirecrackerRateLimiterConfig{Ops: valid}},
		{name: "bandwidth only", limiter: &FirecrackerRateLimiterConfig{Bandwidth: valid}},
		{name: "no bucket", limiter: &FirecrackerRateLimiterConfig{}, wantErr: "must set bandwidth, ops, or both"},
		{
			name:    "zero size",
			limiter: &FirecrackerRateLimiterConfig{Ops: &FirecrackerTokenBucketConfig{RefillTimeMs: 1000}},
			wantErr: "ops: size must be at least 1",
		},
		{
			name:    "zero refill time",
			limiter: &FirecrackerRateLimiterConfig{Bandwidth: &FirecrackerTokenBucketConfig{Size: 1000}},
			wantErr: "bandwidth: refill_time_ms must be at least 1",
		},
		{
			name: "negative burst",
			limiter: &FirecrackerRateLimiterConfig{
				Ops: &FirecrackerTokenBucketConfig{Size: 1000, RefillTimeMs: 1000, OneTimeBurst: -1},
			},
			wantErr: "ops: one_time_burst must not be negative",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := minimalValidConfig()
			config.Pools[0].Firecracker.RootFSRateLimiter = tt.limiter

			err := config.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, `pool "default" rootfs_rate_limiter: `+tt.wantErr)
		})
	}
}
