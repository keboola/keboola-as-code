package service

import (
	"context"
	"slices"
	"strings"

	"github.com/keboola/go-utils/pkg/deepcopy"
	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	svcerrors "github.com/keboola/keboola-as-code/internal/pkg/service/common/errors"
	api "github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/sink/type/tablesink/keboola/records"
	"github.com/keboola/keboola-as-code/internal/pkg/utils/errors"
)

// What a person with custom roles only may do with sinks. Connection decides every write; a read is of the sinks whose
// bucket the person's own Storage API lists. All of it is open only while records are switched on, see sinksOpen.

// sinksOpen reports that a person with custom roles only may work with sinks.
func (s *service) sinksOpen() bool {
	return s.sinks.RecordsOn()
}

// isSinkMethod lists the endpoints of sinks.
func isSinkMethod(method string) bool {
	switch method {
	case "ListSinks", "ListDeletedSinks", "GetSink", "GetSinkSettings", "SinkStatisticsTotal", "SinkStatisticsFiles",
		"ListSinkVersions", "SinkVersionDetail", "CreateSink", "UpdateSink", "DeleteSink", "UpdateSinkSettings",
		"SinkStatisticsClear", "DisableSink", "EnableSink", "UndeleteSink", "RollbackSinkVersion":
		return true
	default:
		return false
	}
}

func sinkTables(sinks ...definition.Sink) (tables []keboola.TableID) {
	for _, sink := range sinks {
		if sink.Table != nil && sink.Table.Keboola != nil {
			tables = append(tables, sink.Table.Keboola.TableID)
		}
	}
	return tables
}

// checkSinks asks whether the person of the request may do the operation on the sinks. Call it under their lock.
func (s *service) checkSinks(ctx context.Context, branch key.BranchKey, operation records.Operation, sinks ...definition.Sink) error {
	return s.sinks.CheckSinks(ctx, branch, sinkTables(sinks...), operation)
}

// checkSink is checkSinks of one sink which exists.
func (s *service) checkSink(ctx context.Context, k key.SinkKey, operation records.Operation) error {
	sink, err := s.definition.Sink().Get(k).Do(ctx).ResultOrErr()
	if err != nil {
		return err
	}
	return s.checkSinks(ctx, k.BranchKey, operation, sink)
}

// checkRetarget asks about the sink as it is and about the table it is going to write into. A new bucket is not asked
// about here: it need not exist yet, and the record made for it is where Connection decides.
func (s *service) checkRetarget(ctx context.Context, current, target definition.Sink) error {
	sinks := []definition.Sink{current}
	if slices.Equal(sinkBuckets(current), sinkBuckets(target)) {
		sinks = append(sinks, target)
	}
	return s.checkSinks(ctx, current.BranchKey, records.OperationUse, sinks...)
}

func sinkBuckets(sinks ...definition.Sink) (buckets []keboola.BucketID) {
	for _, table := range sinkTables(sinks...) {
		buckets = append(buckets, table.BucketID)
	}
	return buckets
}

// checkUpdate is checkRetarget of the sink as the update leaves it.
func (s *service) checkUpdate(ctx context.Context, k key.SinkKey, update func(definition.Sink) (definition.Sink, error)) error {
	current, err := s.definition.Sink().Get(k).Do(ctx).ResultOrErr()
	if err != nil {
		return err
	}
	// the update may change what the entity points to
	target, err := update(deepcopy.Copy(current).(definition.Sink))
	if err != nil {
		return err
	}
	return s.checkRetarget(ctx, current, target)
}

// checkRollback is checkRetarget of the sink with the target of the version.
func (s *service) checkRollback(ctx context.Context, k key.SinkKey, number definition.VersionNumber) error {
	current, err := s.definition.Sink().Get(k).Do(ctx).ResultOrErr()
	if err != nil {
		return err
	}
	version, err := s.definition.Sink().Version(k, number).Do(ctx).ResultOrErr()
	if err != nil {
		return err
	}
	return s.checkRetarget(ctx, current, version)
}

// sinkFilter says which sinks the request may read: all of them, or for a person with custom roles only those whose
// bucket their own Storage API lists.
func (s *service) sinkFilter(
	ctx context.Context, token keboola.Token, api *keboola.AuthorizedAPI, branch key.BranchKey,
) (func(definition.Sink) bool, error) {
	if !isCustomRolesOnly(token) {
		return func(definition.Sink) bool { return true }, nil
	}
	buckets, err := api.ListBucketsRequest(branch.BranchID).Send(ctx)
	if err != nil {
		return nil, errors.Errorf("cannot list the buckets of the person: %w", err)
	}
	readable := map[keboola.BucketID]bool{}
	for _, bucket := range *buckets {
		readable[bucket.BucketID] = true
	}
	return func(sink definition.Sink) bool {
		tables := sinkTables(sink)
		return len(tables) == 1 && readable[tables[0].BucketID]
	}, nil
}

type sinkReader interface {
	StorageAPIToken() keboola.Token
	KeboolaProjectAPI() *keboola.AuthorizedAPI
}

// mustRead refuses a single sink which the request may not read.
func (s *service) mustRead(ctx context.Context, d sinkReader, sink definition.Sink) error {
	if !isCustomRolesOnly(d.StorageAPIToken()) {
		return nil
	}
	may, err := s.sinkFilter(ctx, d.StorageAPIToken(), d.KeboolaProjectAPI(), sink.BranchKey)
	if err != nil {
		return err
	}
	if !may(sink) {
		return svcerrors.NewForbiddenError(errors.New("you are not allowed to read this sink: it takes the right to read the bucket of its table"))
	}
	return nil
}

// mustReadSink is mustRead of the current version of a sink which exists.
func (s *service) mustReadSink(ctx context.Context, d sinkReader, k key.SinkKey) error {
	if !isCustomRolesOnly(d.StorageAPIToken()) {
		return nil
	}
	sink, err := s.definition.Sink().Get(k).Do(ctx).ResultOrErr()
	if err != nil {
		return err
	}
	return s.mustRead(ctx, d, sink)
}

// readableSinksPage pages over the sinks the person may read. A source has few sinks, so they are all loaded and the
// others are left out before the page and the total are counted.
func (s *service) readableSinksPage(
	ctx context.Context, d sinkReader, source key.SourceKey, sinks []definition.Sink, afterID string, limit int,
) (*api.SinksList, error) {
	may, err := s.sinkFilter(ctx, d.StorageAPIToken(), d.KeboolaProjectAPI(), source.BranchKey)
	if err != nil {
		return nil, err
	}
	sinks = slices.DeleteFunc(sinks, func(sink definition.Sink) bool { return !may(sink) })
	slices.SortFunc(sinks, func(a, b definition.Sink) int { return strings.Compare(a.SinkID.String(), b.SinkID.String()) })

	response := &api.SinksList{
		ProjectID: source.ProjectID, BranchID: source.BranchID, SourceID: source.SourceID,
		Page:  &api.PaginatedResponse{AfterID: afterID, Limit: limit, TotalCount: len(sinks)},
		Sinks: api.Sinks{},
	}
	for _, sink := range sinks {
		if sink.SinkID.String() <= afterID {
			continue
		}
		if len(response.Sinks) == limit {
			break
		}
		mapped, err := s.mapper.NewSinkResponse(sink)
		if err != nil {
			return nil, err
		}
		response.Sinks = append(response.Sinks, mapped)
		response.Page.LastID = sink.SinkID.String()
	}
	return response, nil
}
