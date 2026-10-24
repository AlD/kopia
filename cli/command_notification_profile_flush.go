package cli

import (
	"context"

	"github.com/kopia/kopia/notification"
	"github.com/kopia/kopia/repo"
)

type commandNotificationProfileFlush struct {
	profileName string
	svc         appServices
}

func (c *commandNotificationProfileFlush) setup(svc appServices, parent commandParent) {
	cmd := parent.Command("flush", "Flush pending digest notifications immediately")

	cmd.Flag("profile-name", "Profile name (if omitted, flushes all digest profiles)").StringVar(&c.profileName)

	c.svc = svc
	cmd.Action(svc.repositoryReaderAction(c.run))
}

func (c *commandNotificationProfileFlush) run(ctx context.Context, rep repo.Repository) error {
	return notification.FlushDigests(ctx, rep, c.profileName, true, c.svc.notificationTemplateOptions()) //nolint:wrapcheck
}
