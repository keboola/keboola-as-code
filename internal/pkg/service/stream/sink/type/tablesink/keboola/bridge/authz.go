package bridge

import (
	"context"
	"net/http"
	"slices"
	"strings"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	serviceError "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// maxTablesPerCheck is the most tables Connection takes in one check.
const maxTablesPerCheck = 100

// RecordsOn reports that records are configured and switched on, which is when a person with custom roles only may
// work with sinks.
func (b *Bridge) RecordsOn() bool {
	return b != nil && b.records != nil && b.config.Records.MoveEnabled
}

// CheckSinks asks Connection whether the person of the request may do the operation on a sink of every one of the
// tables. It asks nothing for anybody else than a person with custom roles only, whose rights Stream cannot tell.
func (b *Bridge) CheckSinks(
	ctx context.Context, branch key.BranchKey, tables []keboola.TableID, operation records.Operation,
) error {
	person := RecordPersonFrom(ctx)
	if !person.CustomOnly || len(tables) == 0 {
		return nil
	}
	if !b.RecordsOn() {
		return serviceError.NewForbiddenError(errors.New("custom roles allow to manage sources only, sinks need a role in the project"))
	}

	ids := make([]string, 0, len(tables))
	for _, table := range tables {
		ids = append(ids, table.String())
	}
	slices.SortFunc(ids, strings.Compare)
	for chunk := range slices.Chunk(slices.Compact(ids), maxTablesPerCheck) {
		err := b.records.client.Check(ctx, int(branch.ProjectID), int(branch.BranchID), chunk, operation, person.Proof)
		if err != nil {
			b.logger.Infof(ctx, "sink check refused or failed: %s", err)
			return userError(err)
		}
	}
	return nil
}

// userError turns an answer of Connection about sinks and their records into what the person is told.
func userError(err error) error {
	var apiErr *records.Error
	switch {
	case records.IsLimitReached(err):
		return serviceError.NewBadRequestError(errors.New("the project has as many sinks on authority records as it may have"))
	case errors.As(err, &apiErr) && (apiErr.StatusCode == http.StatusForbidden || apiErr.StatusCode == http.StatusUnauthorized):
		return serviceError.NewForbiddenError(errors.New(
			"you are not allowed to manage this sink: it takes the right to manage streams and to write into the " +
				"bucket of each table, a programmatic token and the default branch",
		))
	case errors.As(err, &apiErr) && apiErr.StatusCode == http.StatusNotFound:
		return serviceError.WrapWithStatusCode(
			errors.New("sinks of people with custom roles are not available on this stack"), http.StatusServiceUnavailable,
		)
	default:
		return serviceError.WrapWithStatusCode(errors.New("authorization cannot be checked"), http.StatusServiceUnavailable)
	}
}
