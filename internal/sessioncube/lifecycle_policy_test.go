package sessioncube

import (
	"errors"
	"testing"
)

func lifecycleLimits() LifecycleLimits {
	// Test/operator ceilings, not asserted Alibaba product limits.
	return LifecycleLimits{MaxLeaseSeconds: 3600, MaxSleepSeconds: 86400, MaxRunSeconds: 7200, MaxArchiveAttempts: 5}
}

func TestLifecyclePolicyDefaults(t *testing.T) {
	p := DefaultLifecyclePolicy()
	if p.IdleTimeoutSeconds != 60 || p.SleepRetentionSeconds != 3600 || !p.IdlePauseEnabled {
		t.Fatalf("unexpected idle/sleep defaults: %+v", p)
	}
	if err := p.Validate(lifecycleLimits()); err != nil {
		t.Fatal(err)
	}
}

func TestLifecyclePolicyRejectsUnsafeTiming(t *testing.T) {
	tests := []struct {
		name   string
		change func(*LifecyclePolicy)
	}{
		{"zero idle", func(p *LifecyclePolicy) { p.IdleTimeoutSeconds = 0 }},
		{"negative sleep", func(p *LifecyclePolicy) { p.SleepRetentionSeconds = -1 }},
		{"lease cap", func(p *LifecyclePolicy) { p.ProviderLeaseSeconds = 3601 }},
		{"run cap", func(p *LifecyclePolicy) { p.MaxContinuousRunSeconds = 7201 }},
		{"renew at expiry", func(p *LifecyclePolicy) { p.RenewBeforeExpirySeconds = p.ProviderLeaseSeconds }},
		{"poll misses renewal", func(p *LifecyclePolicy) { p.ReconcileIntervalSeconds = p.RenewBeforeExpirySeconds }},
		{"archive exceeds lease", func(p *LifecyclePolicy) { p.ArchiveTimeoutSeconds = p.ProviderLeaseSeconds }},
		{"no archive attempts", func(p *LifecyclePolicy) { p.ArchiveMaxAttempts = 0 }},
		{"attempt cap", func(p *LifecyclePolicy) { p.ArchiveMaxAttempts = 6 }},
		{"retry exceeds recovery", func(p *LifecyclePolicy) { p.ArchiveRecoveryWindowSeconds = 120 }},
		{"insufficient expiry margin", func(p *LifecyclePolicy) { p.ProviderExpiryMarginSeconds = 120 }},
		{"sleep too close to expiry", func(p *LifecyclePolicy) { p.SleepRetentionSeconds = 86000 }},
		{"no retry backoff", func(p *LifecyclePolicy) { p.ArchiveRetryBackoffSeconds = 0 }},
		{"run leaves no archive budget", func(p *LifecyclePolicy) { p.MaxContinuousRunSeconds = 300 }},
		{"overflow input", func(p *LifecyclePolicy) { p.ArchiveTimeoutSeconds = 1 << 62 }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := DefaultLifecyclePolicy()
			tt.change(&p)
			if err := p.Validate(lifecycleLimits()); !errors.Is(err, ErrInvalid) {
				t.Fatalf("expected invalid policy, got %v", err)
			}
		})
	}
}

func TestLifecyclePolicyRequiresVerifiedCeilings(t *testing.T) {
	if err := DefaultLifecyclePolicy().Validate(LifecycleLimits{}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("missing ceilings must fail closed: %v", err)
	}
}
