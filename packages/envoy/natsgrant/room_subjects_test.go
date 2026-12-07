package natsgrant_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	natsserver "github.com/nats-io/nats-server/v2/server"
	"github.com/stretchr/testify/require"

	"github.com/sjawhar/envoy/internal/bus"
	"github.com/sjawhar/envoy/natsgrant"
)

func TestOnlyDispatchsGrantReachesTheRoomSubjects(t *testing.T) {
	require.Equal(t, "dispatch.rooms.", bus.RoomSubjectPrefix)
	for name, grant := range grantTable(t) {
		t.Run(name, func(t *testing.T) {
			require.NoError(t, roomGrantProblem(name, grant, strings.HasPrefix(name, "Dispatch(")))
		})
	}

	for _, row := range []struct {
		entry   string
		reaches bool
	}{
		{">", true},
		{"dispatch.>", true},
		{"*.rooms.>", true},
		{"dispatch.rooms.*.k", true},
		{"dispatch.roomsx.>", false},
		{"notifications.>", false},
		{"_INBOX.>", false},
	} {
		t.Run("control/"+row.entry, func(t *testing.T) {
			grant := natsgrant.Permissions{Publish: []string{"notifications.>"}, Subscribe: []string{row.entry}}
			err := roomGrantProblem(row.entry, grant, false)
			if row.reaches {
				require.ErrorContains(t, err, fmt.Sprintf("subscribe allow entry %q overlaps dispatch.rooms.>", row.entry))
			} else {
				require.NoError(t, err)
			}
		})
	}

	for _, row := range []struct {
		name      string
		grant     natsgrant.Permissions
		direction string
	}{
		{"empty publish", natsgrant.Permissions{Subscribe: []string{"_INBOX.>"}}, "publish"},
		{"empty subscribe", natsgrant.Permissions{Publish: []string{"notifications.>"}}, "subscribe"},
		{"blank entry", natsgrant.Permissions{Publish: []string{"notifications.>"}, Subscribe: []string{"_INBOX.>", " \t"}}, "subscribe"},
	} {
		t.Run("control/"+row.name, func(t *testing.T) {
			require.EqualError(t, roomGrantProblem(row.name, row.grant, false), row.name+": open "+row.direction+" direction")
		})
	}
}

func roomGrantProblem(name string, grant natsgrant.Permissions, dispatch bool) error {
	if direction, open := natsgrant.OpenDirection(grant); open {
		return fmt.Errorf("%s: open %s direction", name, direction)
	}
	for _, direction := range []struct {
		name        string
		allow, deny []string
	}{
		{"publish", grant.Publish, grant.PublishDeny},
		{"subscribe", grant.Subscribe, grant.SubscribeDeny},
	} {
		if !dispatch {
			for _, entry := range direction.allow {
				if natsserver.SubjectsCollide(strings.Fields(entry)[0], "dispatch.rooms.>") {
					return fmt.Errorf("%s: %s allow entry %q overlaps dispatch.rooms.>", name, direction.name, entry)
				}
			}
			continue
		}
		for _, subject := range []string{"dispatch.rooms.d.k", "dispatch.rooms.d.k.r"} {
			matches := func(entry string) bool {
				fields := strings.Fields(entry)
				return len(fields) > 0 && natsserver.SubjectMatchesFilter(subject, fields[0])
			}
			if !slices.ContainsFunc(direction.allow, matches) || slices.ContainsFunc(direction.deny, matches) {
				return fmt.Errorf("%s: %s does not admit %q", name, direction.name, subject)
			}
		}
	}
	return nil
}
