package zones

import (
	"testing"

	"github.com/stretchr/testify/require"
	server_config "github.com/ydb-platform/nbs/cloud/disk_manager/internal/pkg/configs/server/config"
)

////////////////////////////////////////////////////////////////////////////////

func newPolicy(disabled ...string) *Policy {
	return NewPolicy(&server_config.DisabledZonesConfig{Zones: disabled})
}

func newPolicyWithUnavailable(unavailable []string, disabled ...string) *Policy {
	return NewPolicy(&server_config.DisabledZonesConfig{
		Zones:            disabled,
		UnavailableZones: unavailable,
	})
}

func TestPolicyState(t *testing.T) {
	testCases := []struct {
		name     string
		policy   *Policy
		zoneID   string
		expected State
	}{
		{
			name:     "empty policy",
			policy:   NewPolicy(nil),
			zoneID:   "zone-a",
			expected: Available,
		},
		{
			name:     "nil config",
			policy:   NewPolicy(nil),
			zoneID:   "zone-a",
			expected: Available,
		},
		{
			name:     "disabled zone",
			policy:   newPolicy("zone-a"),
			zoneID:   "zone-a",
			expected: Disabled,
		},
		{
			name:     "other zone",
			policy:   newPolicy("zone-a"),
			zoneID:   "zone-b",
			expected: Available,
		},
		{
			name:     "disabled cell",
			policy:   newPolicy("zone-a-shard0"),
			zoneID:   "zone-a-shard0",
			expected: Disabled,
		},
		{
			name:     "zone does not disable its cell",
			policy:   newPolicy("zone-a"),
			zoneID:   "zone-a-shard0",
			expected: Available,
		},
		{
			name:     "cell does not disable its zone",
			policy:   newPolicy("zone-a-shard0"),
			zoneID:   "zone-a",
			expected: Available,
		},
		{
			name:     "unavailable zone",
			policy:   newPolicyWithUnavailable([]string{"zone-a"}),
			zoneID:   "zone-a",
			expected: Unavailable,
		},
		{
			name:     "zone in both lists is disabled",
			policy:   newPolicyWithUnavailable([]string{"zone-a"}, "zone-a"),
			zoneID:   "zone-a",
			expected: Disabled,
		},
		{
			name:     "unavailable and disabled zones",
			policy:   newPolicyWithUnavailable([]string{"zone-u"}, "zone-d"),
			zoneID:   "zone-d",
			expected: Disabled,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			require.Equal(t, testCase.expected, testCase.policy.State(testCase.zoneID))
			require.Equal(
				t,
				testCase.expected == Available,
				testCase.policy.IsAvailable(testCase.zoneID),
			)
		})
	}
}

func TestZoneError(t *testing.T) {
	err := NewZoneError("zone-a", Disabled)

	require.True(t, IsZoneError(err))
	require.True(t, IsDisabledError(err))
	require.Contains(t, err.Error(), `zone "zone-a" is disabled`)

	require.False(t, IsZoneError(assertError{}))
	require.False(t, IsDisabledError(assertError{}))
	require.False(t, IsUnavailableError(assertError{}))

	err = NewZoneError("zone-a", Unavailable)
	require.True(t, IsZoneError(err))
	require.True(t, IsUnavailableError(err))
	require.False(t, IsDisabledError(err))
	require.Contains(t, err.Error(), `zone "zone-a" is unavailable`)
}

func TestPolicyUnavailableZones(t *testing.T) {
	policy := newPolicyWithUnavailable([]string{"zone-u", "zone-d"}, "zone-d")
	require.Equal(t, []string{"zone-u"}, policy.UnavailableZones())
	require.Empty(t, NewPolicy(nil).UnavailableZones())
}

type assertError struct{}

func (assertError) Error() string { return "other" }
