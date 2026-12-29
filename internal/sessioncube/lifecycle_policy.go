package sessioncube

import "fmt"

const MaxConfigurableAllocations = 1<<31 - 1

// LifecyclePolicy is the timing subset of the administrator policy catalog.
// Values are seconds on the wire, not Go duration nanoseconds. An instance must
// pin a durable policy revision; changing defaults must not change live instances.
// This target-policy model does not enable lifecycle scheduling in the pilot.
type LifecyclePolicy struct {
	MaxAllocatedInstances        int64 `json:"max_allocated_instances"`
	IdlePauseEnabled             bool  `json:"idle_pause_enabled"`
	IdleTimeoutSeconds           int64 `json:"idle_timeout_seconds"`
	SleepRetentionSeconds        int64 `json:"sleep_retention_seconds"`
	ProviderLeaseSeconds         int64 `json:"provider_lease_seconds"`
	RenewBeforeExpirySeconds     int64 `json:"renew_before_expiry_seconds"`
	MaxContinuousRunSeconds      int64 `json:"max_continuous_run_seconds"`
	ArchiveTimeoutSeconds        int64 `json:"archive_timeout_seconds"`
	ArchiveMaxAttempts           int64 `json:"archive_max_attempts"`
	ArchiveRetryBackoffSeconds   int64 `json:"archive_retry_backoff_seconds"`
	ArchiveRecoveryWindowSeconds int64 `json:"archive_recovery_window_seconds"`
	ProviderExpiryMarginSeconds  int64 `json:"provider_expiry_margin_seconds"`
	ReconcileIntervalSeconds     int64 `json:"reconcile_interval_seconds"`
}

// LifecycleLimits must be supplied by deployment after checking provider
// capabilities. They are not administrator-editable policy values.
type LifecycleLimits struct {
	MaxLeaseSeconds    int64
	MaxSleepSeconds    int64
	MaxRunSeconds      int64
	MaxArchiveAttempts int64
}

func DefaultLifecyclePolicy() LifecyclePolicy {
	return LifecyclePolicy{
		IdlePauseEnabled: true, IdleTimeoutSeconds: 60, SleepRetentionSeconds: 3600,
		ProviderLeaseSeconds: 300, RenewBeforeExpirySeconds: 60, MaxContinuousRunSeconds: 3600,
		ArchiveTimeoutSeconds: 120, ArchiveMaxAttempts: 3, ArchiveRetryBackoffSeconds: 5,
		ArchiveRecoveryWindowSeconds: 1800, ProviderExpiryMarginSeconds: 600, ReconcileIntervalSeconds: 30,
	}
}

func (p LifecyclePolicy) Validate(limits LifecycleLimits) error {
	if p.MaxAllocatedInstances < 0 || p.MaxAllocatedInstances > MaxConfigurableAllocations {
		return fmt.Errorf("%w: sandbox instance limit is out of range", ErrInvalid)
	}
	// A representation ceiling prevents overflow in duration conversion and
	// budget arithmetic. It is not a claim about supported cloud retention.
	const maxSeconds = int64(365 * 24 * 60 * 60)
	for _, field := range []struct {
		name  string
		value int64
	}{
		{"idle_timeout_seconds", p.IdleTimeoutSeconds},
		{"sleep_retention_seconds", p.SleepRetentionSeconds},
		{"provider_lease_seconds", p.ProviderLeaseSeconds},
		{"renew_before_expiry_seconds", p.RenewBeforeExpirySeconds},
		{"max_continuous_run_seconds", p.MaxContinuousRunSeconds},
		{"archive_timeout_seconds", p.ArchiveTimeoutSeconds},
		{"archive_retry_backoff_seconds", p.ArchiveRetryBackoffSeconds},
		{"archive_recovery_window_seconds", p.ArchiveRecoveryWindowSeconds},
		{"provider_expiry_margin_seconds", p.ProviderExpiryMarginSeconds},
		{"reconcile_interval_seconds", p.ReconcileIntervalSeconds},
		{"max_lease_seconds", limits.MaxLeaseSeconds},
		{"max_sleep_seconds", limits.MaxSleepSeconds},
		{"max_run_seconds", limits.MaxRunSeconds},
	} {
		if field.value <= 0 || field.value > maxSeconds {
			return fmt.Errorf("%w: %s must be between 1 and %d", ErrInvalid, field.name, maxSeconds)
		}
	}
	if limits.MaxArchiveAttempts < 1 || limits.MaxArchiveAttempts > 100 || p.ArchiveMaxAttempts < 1 || p.ArchiveMaxAttempts > limits.MaxArchiveAttempts {
		return fmt.Errorf("%w: archive attempt ceiling exceeded or missing", ErrInvalid)
	}
	if p.ProviderLeaseSeconds > limits.MaxLeaseSeconds || p.MaxContinuousRunSeconds > limits.MaxRunSeconds {
		return fmt.Errorf("%w: provider lease or run ceiling exceeded", ErrInvalid)
	}
	if p.ReconcileIntervalSeconds >= p.RenewBeforeExpirySeconds || p.RenewBeforeExpirySeconds >= p.ProviderLeaseSeconds {
		return fmt.Errorf("%w: require reconcile interval < renewal headroom < provider lease", ErrInvalid)
	}
	if p.ArchiveTimeoutSeconds+p.RenewBeforeExpirySeconds+p.ReconcileIntervalSeconds >= p.ProviderLeaseSeconds {
		return fmt.Errorf("%w: archive attempt must fit lease with renewal and scheduling headroom", ErrInvalid)
	}
	budget := p.archiveBudgetSeconds()
	if budget >= p.MaxContinuousRunSeconds || budget > p.ArchiveRecoveryWindowSeconds || budget > p.ProviderExpiryMarginSeconds {
		return fmt.Errorf("%w: run, recovery and expiry margins must cover archive attempts and scheduling", ErrInvalid)
	}
	if p.SleepRetentionSeconds+p.ArchiveRecoveryWindowSeconds+p.ProviderExpiryMarginSeconds > limits.MaxSleepSeconds {
		return fmt.Errorf("%w: sleep and recovery must fit provider retention with safety margin", ErrInvalid)
	}
	return nil
}

func (p LifecyclePolicy) archiveBudgetSeconds() int64 {
	return p.ArchiveMaxAttempts*p.ArchiveTimeoutSeconds + (p.ArchiveMaxAttempts-1)*p.ArchiveRetryBackoffSeconds + 2*p.ReconcileIntervalSeconds
}
