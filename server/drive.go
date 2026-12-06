package server

import (
	"fmt"

	"github.com/firecracker-microvm/firecracker-go-sdk"
	"github.com/firecracker-microvm/firecracker-go-sdk/client/models"
)

// FirecrackerRateLimiterConfig limits the I/O that one VM can send to its
// root drive. All VMs on a host write to one shared thin pool, so a VM without
// a limit can delay the disk I/O of every other VM on that host.
type FirecrackerRateLimiterConfig struct {
	Bandwidth *FirecrackerTokenBucketConfig `yaml:"bandwidth"`
	Ops       *FirecrackerTokenBucketConfig `yaml:"ops"`
}

// FirecrackerTokenBucketConfig is one Firecracker token bucket. The bucket
// holds Size tokens (bytes or operations) and fills completely every
// RefillTimeMs milliseconds. OneTimeBurst adds tokens that the VM can use once,
// for example at boot.
type FirecrackerTokenBucketConfig struct {
	Size         int64 `yaml:"size"`
	RefillTimeMs int64 `yaml:"refill_time_ms"`
	OneTimeBurst int64 `yaml:"one_time_burst"`
}

func (c *FirecrackerRateLimiterConfig) validate() error {
	if c.Bandwidth == nil && c.Ops == nil {
		return fmt.Errorf("must set bandwidth, ops, or both")
	}
	if err := c.Bandwidth.validate(); err != nil {
		return fmt.Errorf("bandwidth: %w", err)
	}
	if err := c.Ops.validate(); err != nil {
		return fmt.Errorf("ops: %w", err)
	}

	return nil
}

func (c *FirecrackerTokenBucketConfig) validate() error {
	if c == nil {
		return nil
	}
	// Firecracker treats a zero size or refill time as "no limit", so reject
	// it here instead of starting VMs without the limit the config asks for.
	if c.Size < 1 {
		return fmt.Errorf("size must be at least 1")
	}
	if c.RefillTimeMs < 1 {
		return fmt.Errorf("refill_time_ms must be at least 1")
	}
	if c.OneTimeBurst < 0 {
		return fmt.Errorf("one_time_burst must not be negative")
	}

	return nil
}

func (c *FirecrackerRateLimiterConfig) model() *models.RateLimiter {
	if c == nil {
		return nil
	}

	return &models.RateLimiter{Bandwidth: c.Bandwidth.model(), Ops: c.Ops.model()}
}

func (c *FirecrackerTokenBucketConfig) model() *models.TokenBucket {
	if c == nil {
		return nil
	}

	bucket := &models.TokenBucket{
		Size:       firecracker.Int64(c.Size),
		RefillTime: firecracker.Int64(c.RefillTimeMs),
	}
	if c.OneTimeBurst > 0 {
		bucket.OneTimeBurst = firecracker.Int64(c.OneTimeBurst)
	}

	return bucket
}

// rootFSDrive returns the writable root drive of a VM.
func rootFSDrive(pathOnHost string, config *FirecrackerConfig) models.Drive {
	return models.Drive{
		DriveID:      firecracker.String("rootfs"),
		PathOnHost:   firecracker.String(pathOnHost),
		IsRootDevice: firecracker.Bool(true),
		IsReadOnly:   firecracker.Bool(false),
		RateLimiter:  config.RootFSRateLimiter.model(),
	}
}
