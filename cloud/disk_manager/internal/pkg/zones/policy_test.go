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

func TestPolicyState(t *testing.T) {
	testCases := []struct {
		name     string
		policy   *Policy
		zoneID   string
		expected State
	}{
		{name: "nil policy", policy: nil, zoneID: "zone-a", expected: Available},
		{name: "nil config", policy: NewPolicy(nil), zoneID: "zone-a", expected: Available},
		{name: "disabled zone", policy: newPolicy("zone-a"), zoneID: "zone-a", expected: Disabled},
		{name: "other zone", policy: newPolicy("zone-a"), zoneID: "zone-b", expected: Available},
		{name: "disabled cell", policy: newPolicy("zone-a-shard0"), zoneID: "zone-a-shard0", expected: Disabled},
		{name: "zone does not disable its cell", policy: newPolicy("zone-a"), zoneID: "zone-a-shard0", expected: Available},
		{name: "cell does not disable its zone", policy: newPolicy("zone-a-shard0"), zoneID: "zone-a", expected: Available},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			require.Equal(t, testCase.expected, testCase.policy.State(testCase.zoneID))
			require.Equal(
				t,
				testCase.expected == Available,
				testCase.policy.IsAvailable(testCase.zoneID),
			)
			if testCase.expected != Available {
				require.False(t, testCase.policy.AllAvailable())
			}
		})
	}
}

func TestPolicyAllAvailable(t *testing.T) {
	require.True(t, (*Policy)(nil).AllAvailable())
	require.True(t, NewPolicy(nil).AllAvailable())
	require.True(t, newPolicy().AllAvailable())
	require.False(t, newPolicy("zone-a").AllAvailable())
}

func TestZoneError(t *testing.T) {
	err := NewZoneError("zone-a", Disabled)

	require.True(t, IsZoneError(err))
	require.Contains(t, err.Error(), `zone "zone-a" is disabled`)
	require.False(t, IsZoneError(assertError{}))
}

type assertError struct{}

func (assertError) Error() string { return "other" }
