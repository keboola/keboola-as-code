package service

import (
	"context"

	"github.com/keboola/keboola-sdk-go/v2/pkg/keboola"

	"github.com/keboola/keboola-as-code/internal/pkg/service/common/etcdop/iterator"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/api/gen/stream"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/definition/key"
	"github.com/keboola/keboola-as-code/internal/pkg/service/stream/dependencies"
)

func (s *service) AggregationSources(ctx context.Context, d dependencies.BranchRequestScope, payload *stream.AggregationSourcesPayload) (res *stream.AggregatedSourcesResult, err error) {
	list := func(opts ...iterator.Option) iterator.DefinitionT[definition.Source] {
		return s.definition.Source().List(d.BranchKey(), opts...)
	}

	response, err := s.mapper.NewAggregationSourcesResponse(ctx, d.BranchKey(), payload.AfterID, payload.Limit, list)
	if err != nil {
		return nil, err
	}

	// A person with custom roles only reads no sink while sinks are closed to them, and those of their buckets while
	// they are open; the address of a source they read only by the rule of hidesAddress.
	custom := isCustomRolesOnly(d.StorageAPIToken())
	if custom {
		if err := s.hideAggregatedSinkAddresses(ctx, d.StorageAPIToken(), d.BranchKey(), response.Sources); err != nil {
			return nil, err
		}
	}
	if !custom || s.sinksOpen() {
		if err := s.addSinksToAggregationResponse(ctx, d, response); err != nil {
			return nil, err
		}
	}

	return response, err
}

// hideAggregatedSinkAddresses removes from the aggregation every address which hidesAddress keeps from the token.
func (s *service) hideAggregatedSinkAddresses(
	ctx context.Context, token keboola.Token, branch key.BranchKey, sources []*stream.AggregatedSource,
) error {
	for _, source := range sources {
		hidden, err := s.hidesAddress(ctx, token, key.SourceKey{BranchKey: branch, SourceID: source.SourceID})
		if err != nil {
			return err
		}
		if hidden {
			source.HTTP, source.Otlp = nil, nil
		}
	}
	return nil
}

func (s *service) addSinksToAggregationResponse(ctx context.Context, d dependencies.BranchRequestScope, response *stream.AggregatedSourcesResult) error {
	// Collect source IDs
	sourceKeys := make([]key.SourceKey, 0, len(response.Sources))
	for _, source := range response.Sources {
		sourceKey := key.SourceKey{
			BranchKey: d.BranchKey(),
			SourceID:  source.SourceID,
		}
		sourceKeys = append(sourceKeys, sourceKey)
	}

	// Get sinks for all the sources
	sourcesWithSinks, err := d.AggregationRepository().SourcesWithSinksAndStatistics(ctx, sourceKeys)
	if err != nil {
		return err
	}

	may, err := s.sinkFilter(ctx, d.StorageAPIToken(), d.KeboolaProjectAPI(), d.BranchKey())
	if err != nil {
		return err
	}

	// Add sinks to response
	for _, source := range response.Sources {
		sourceKey := key.SourceKey{
			BranchKey: d.BranchKey(),
			SourceID:  source.SourceID,
		}

		sourceWithSinks, ok := sourcesWithSinks[sourceKey]
		if !ok {
			continue
		}

		for _, sink := range sourceWithSinks.Sinks {
			if sink == nil || sink.Sink == nil || !may(*sink.Sink) {
				continue
			}

			sinkResponse, err := s.mapper.NewAggregationSinkResponse(*sink)
			if err != nil {
				return err
			}

			source.Sinks = append(source.Sinks, sinkResponse)
		}
	}

	return nil
}
