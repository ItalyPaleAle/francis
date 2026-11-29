package workflow

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestInstanceListAfterID(t *testing.T) {
	t.Run("resumes after the last record the page read, even when it wasn't listed", func(t *testing.T) {
		l := InstanceList{
			Instances:     []InstanceStatus{{InstanceID: "a"}},
			HasMore:       true,
			lastScannedID: "c",
		}
		assert.Equal(t, "c", l.AfterID())
	})

	t.Run("keeps paging past a page whose records were all skipped", func(t *testing.T) {
		l := InstanceList{HasMore: true, lastScannedID: "c"}
		assert.Equal(t, "c", l.AfterID())
	})

	t.Run("is empty on the last page", func(t *testing.T) {
		l := InstanceList{
			Instances:     []InstanceStatus{{InstanceID: "a"}},
			lastScannedID: "a",
		}
		assert.Empty(t, l.AfterID())
	})

	t.Run("falls back to the last instance for a list built by hand", func(t *testing.T) {
		l := InstanceList{
			Instances: []InstanceStatus{{InstanceID: "a"}, {InstanceID: "b"}},
			HasMore:   true,
		}
		assert.Equal(t, "b", l.AfterID())
		assert.Empty(t, InstanceList{HasMore: true}.AfterID())
	})
}
