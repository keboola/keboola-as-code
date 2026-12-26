package service

import (
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// checkCascadeRights refuses a cascade deletion whose destination tables and buckets the token cannot delete.
// Connection deletes a bucket only for a token which manages buckets. Its rules for a protected default branch and
// for a bucket shared to other projects are not part of the token detail, they still apply when the bucket is deleted.
func checkCascadeRights(token keboola.Token, sinks []definition.Sink) error {
	tableKeys, _ := collectKeboolaTableResources(sinks)
	if len(tableKeys) == 0 || token.CanManageBuckets {
		return nil
	}

	return svcerrors.NewForbiddenError(errors.New("the token cannot delete the destination tables and buckets of the source, nothing has been deleted"))
}
