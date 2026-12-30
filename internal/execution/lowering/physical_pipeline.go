package lowering

import (
	"context"
	"errors"
	"fmt"

	"github.com/steamwo/fssql/internal/execution/blocking"
	"github.com/steamwo/fssql/internal/execution/expression"
	"github.com/steamwo/fssql/internal/execution/pipeline"
	"github.com/steamwo/fssql/internal/execution/sqltransform"
	"github.com/steamwo/fssql/internal/function"
	"github.com/steamwo/fssql/internal/planner"
	"github.com/steamwo/fssql/internal/sql/binder"
)

// ScanSourceFactory 把 generic ScanSpec 打开为 Push Pipeline Source。
// 具体 Parquet/CSV/JSON/VFS 构造必须留在 composition 层，lowering 不依赖格式或协议实现。
type ScanSourceFactory interface {
	Open(context.Context, planner.ScanSpec) (pipeline.Source, error)
}

// AggregateScanSourceFactory optionally executes an exact global aggregate
// inside the source. Unsupported shapes retain the ordinary blocking path.
type AggregateScanSourceFactory interface {
	OpenAggregateScan(context.Context, planner.ScanSpec, []planner.AggregateSpec) (pipeline.Source, bool, error)
}

// CountRowsSourceFactory returns batches with cardinality only. The normal
// COUNT(*) operator still combines workers and handles empty input.
type CountRowsSourceFactory interface {
	OpenCountRows(context.Context, planner.ScanSpec, *binder.BoundExpression) (pipeline.Source, bool, error)
}

// DistinctFactory 把 generic PhysicalDistinct 映射为真实 blocking DISTINCT operator。
type DistinctFactory interface {
	OpenDistinct(context.Context, []planner.Column, planner.CardinalityEstimate) (blocking.Operator, error)
}

// SortFactory 把 generic PhysicalSort 映射为真实 blocking sort operator。
type SortFactory interface {
	OpenSort(context.Context, []planner.Column, []planner.SortKey, planner.CardinalityEstimate) (blocking.Operator, error)
}

// TopNSortFactory optionally retains only a sorted prefix for the bound sort.
type TopNSortFactory interface {
	OpenTopNSort(context.Context, []planner.Column, []planner.SortKey, planner.CardinalityEstimate, uint64) (blocking.Operator, error)
}

// AggregateFactory 把 generic PhysicalHashAggregate 映射为真实 blocking aggregate operator。
type AggregateFactory interface {
	OpenAggregate(context.Context, []planner.Column, []*binder.BoundExpression, []planner.AggregateSpec, planner.CardinalityEstimate) (blocking.Operator, error)
}

// DistinctCountAggregateFactory optionally fuses a global COUNT(DISTINCT x)
// plan (outer COUNT over an inner key GROUP BY) into one blocking operator.
type DistinctCountAggregateFactory interface {
	OpenDistinctCount(context.Context, []planner.Column, int, planner.Column, planner.CardinalityEstimate) (blocking.Operator, error)
}

// JoinFactory 把 generic PhysicalHashJoin/PhysicalCrossJoin 映射为 build/probe 双输入 Pipeline operator。
// predicate 仍是 Binder IR；factory 必须显式验证可执行条件，禁止 silently drop residual。
type JoinFactory interface {
	OpenJoin(context.Context, planner.JoinType, []planner.Column, []planner.Column, *binder.BoundExpression, planner.CardinalityEstimate, planner.CardinalityEstimate) (pipeline.BinaryOperator, error)
}

// Builder 把已优化 PhysicalPlan 降低为 Push Pipeline DAG。
type Builder struct {
	Sources       ScanSourceFactory    // Sources 是唯一 runtime scan factory。
	Executor      *expression.Executor // Executor 执行 Binder BoundExpression。
	Distincts     DistinctFactory      // Distincts 创建 query-scoped blocking DISTINCT。
	Sorts         SortFactory          // Sorts 创建 query-scoped blocking SORT。
	Aggregates    AggregateFactory     // Aggregates 创建 query-scoped blocking AGGREGATE。
	Joins         JoinFactory          // Joins 创建 query-scoped build/probe JOIN runtime。
	BlockingQueue int                  // BlockingQueue 限制 blocking stage handoff；0 使用默认容量 1。
}

// NewBuilder 创建 PhysicalPlan lowering builder。
func NewBuilder(sources ScanSourceFactory, executor *expression.Executor) (*Builder, error) {
	if sources == nil {
		return nil, fmt.Errorf("physical pipeline lowering requires scan source factory")
	}
	if executor == nil || executor.Scope == nil || executor.Buffers == nil {
		return nil, fmt.Errorf("physical pipeline lowering requires managed expression executor")
	}
	return &Builder{Sources: sources, Executor: executor, BlockingQueue: 1}, nil
}

// loweredStage 保存一个单输入 pipeline stage 的 Source/Transforms 以及 dependency pipelines。
type loweredStage struct {
	source       pipeline.Source
	transforms   []pipeline.TransformOperator
	relationID   string
	dependencies []*pipeline.Pipeline
	ordered      bool
}

// Build 构造 PhysicalPlan -> Push Pipeline DAG。
// 无 JOIN 的树沿用紧凑 source+transform lowering；含 JOIN 的树使用 sink-driven lowering，保证 join 输出上的 transform 位于正确一侧。
func (b *Builder) Build(ctx context.Context, plan *planner.PhysicalPlan, sink pipeline.Sink) (*pipeline.Pipeline, error) {
	if b == nil || b.Sources == nil || b.Executor == nil {
		return nil, fmt.Errorf("physical pipeline lowering builder is not initialized")
	}
	if sink == nil {
		return nil, fmt.Errorf("physical pipeline lowering requires sink")
	}
	if plan == nil {
		return nil, fmt.Errorf("physical pipeline lowering requires plan")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := plan.Validate(); err != nil {
		return nil, err
	}
	if containsPhysicalJoin(plan) {
		return b.buildJoinAware(ctx, plan, sink)
	}
	stage, err := b.lowerNode(ctx, plan)
	if err != nil {
		return nil, err
	}
	return b.pipelineForStage(stage, sink), nil
}

func containsPhysicalJoin(plan *planner.PhysicalPlan) bool {
	if plan == nil {
		return false
	}
	if plan.Kind == planner.PhysicalHashJoin || plan.Kind == planner.PhysicalCrossJoin || plan.Kind == planner.PhysicalUnionAll || plan.Kind == planner.PhysicalApply {
		return true
	}
	for _, child := range plan.Children {
		if containsPhysicalJoin(child) {
			return true
		}
	}
	return false
}

// pipelineForStage 把已经完整 lowered 的单输入 stage 组装为 Pipeline。
func (b *Builder) pipelineForStage(stage loweredStage, sink pipeline.Sink) *pipeline.Pipeline {
	return &pipeline.Pipeline{
		ID:            "sql:" + stage.relationID,
		Source:        stage.source,
		Transforms:    stage.transforms,
		Sink:          sink,
		Dependencies:  stage.dependencies,
		PreserveOrder: stage.ordered,
	}
}

// lowerNode 处理不含 JOIN 的单输入树；Filter/Project/Limit 保持同 stage，Aggregate/Distinct/Sort 切出 blocking dependency stage。
func (b *Builder) lowerNode(ctx context.Context, plan *planner.PhysicalPlan) (loweredStage, error) {
	if err := ctx.Err(); err != nil {
		return loweredStage{}, err
	}
	switch plan.Kind {
	case planner.PhysicalOneRow:
		return loweredStage{source: &oneRowSource{}, relationID: "one-row"}, nil
	case planner.PhysicalScan:
		if plan.Scan == nil {
			return loweredStage{}, fmt.Errorf("physical scan has no ScanSpec")
		}
		if plan.Scan.Fingerprint == "" {
			return loweredStage{}, fmt.Errorf("physical scan %q has empty dataset fingerprint", plan.Scan.RelationID)
		}
		source, err := b.Sources.Open(ctx, *plan.Scan)
		if err != nil {
			return loweredStage{}, fmt.Errorf("open scan %q: %w", plan.Scan.RelationID, err)
		}
		if source == nil {
			return loweredStage{}, fmt.Errorf("open scan %q returned nil source", plan.Scan.RelationID)
		}
		return loweredStage{source: source, relationID: plan.Scan.RelationID}, nil
	case planner.PhysicalFilter:
		filter, err := sqltransform.NewFilter(b.Executor, plan.Predicate)
		if err != nil {
			return loweredStage{}, err
		}
		stage, err := b.lowerNode(ctx, plan.Children[0])
		if err != nil {
			return loweredStage{}, err
		}
		stage.transforms = append(stage.transforms, filter)
		return stage, nil
	case planner.PhysicalProject:
		project, err := sqltransform.NewProject(b.Executor, plan.Projection)
		if err != nil {
			return loweredStage{}, err
		}
		stage, err := b.lowerNode(ctx, plan.Children[0])
		if err != nil {
			return loweredStage{}, err
		}
		stage.transforms = append(stage.transforms, project)
		return stage, nil
	case planner.PhysicalHashAggregate:
		return b.lowerAggregate(ctx, plan)
	case planner.PhysicalDistinct:
		return b.lowerDistinct(ctx, plan)
	case planner.PhysicalSort:
		stage, err := b.lowerSort(ctx, plan)
		stage.ordered = sortStageOrdered(plan.Sort)
		return stage, err
	case planner.PhysicalLimit:
		limit, err := sqltransform.NewLimit(b.Executor, plan.Offset, plan.Limit, plan.Limit == planner.UnlimitedRows)
		if err != nil {
			return loweredStage{}, err
		}
		stage, err := b.lowerNode(ctx, plan.Children[0])
		if err != nil {
			return loweredStage{}, err
		}
		stage.transforms = append(stage.transforms, limit)
		return stage, nil
	case planner.PhysicalHashJoin, planner.PhysicalCrossJoin:
		return loweredStage{}, fmt.Errorf("physical JOIN requires join-aware lowering")
	default:
		return loweredStage{}, fmt.Errorf("physical operator %d is not wired to Push Pipeline yet", plan.Kind)
	}
}

// buildJoinAware 以最终 downstream Sink 为锚点递归构造含 JOIN 的 Push DAG。
// JOIN 上方 streaming operator 通过 TransformSink 作用于 join 输出；blocking operator 仍建立 bridge stage。
func (b *Builder) buildJoinAware(ctx context.Context, plan *planner.PhysicalPlan, sink pipeline.Sink) (*pipeline.Pipeline, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !containsPhysicalJoin(plan) {
		stage, err := b.lowerNode(ctx, plan)
		if err != nil {
			return nil, err
		}
		return b.pipelineForStage(stage, sink), nil
	}
	switch plan.Kind {
	case planner.PhysicalUnionAll:
		return b.lowerUnion(ctx, plan, sink)
	case planner.PhysicalApply:
		return b.buildJoinAware(ctx, plan.Children[0], &tableApplySink{executor: b.Executor, plan: plan, downstream: sink})
	case planner.PhysicalFilter:
		filter, err := sqltransform.NewFilter(b.Executor, plan.Predicate)
		if err != nil {
			return nil, err
		}
		wrapped, err := pipeline.NewTransformSink([]pipeline.TransformOperator{filter}, sink)
		if err != nil {
			return nil, err
		}
		return b.buildJoinAware(ctx, plan.Children[0], wrapped)
	case planner.PhysicalProject:
		project, err := sqltransform.NewProject(b.Executor, plan.Projection)
		if err != nil {
			return nil, err
		}
		wrapped, err := pipeline.NewTransformSink([]pipeline.TransformOperator{project}, sink)
		if err != nil {
			return nil, err
		}
		return b.buildJoinAware(ctx, plan.Children[0], wrapped)
	case planner.PhysicalLimit:
		limit, err := sqltransform.NewLimit(b.Executor, plan.Offset, plan.Limit, plan.Limit == planner.UnlimitedRows)
		if err != nil {
			return nil, err
		}
		wrapped, err := pipeline.NewTransformSink([]pipeline.TransformOperator{limit}, sink)
		if err != nil {
			return nil, err
		}
		return b.buildJoinAware(ctx, plan.Children[0], wrapped)
	case planner.PhysicalHashAggregate, planner.PhysicalDistinct, planner.PhysicalSort:
		plan = directJoinAggregatePlan(plan)
		operator, suffix, err := b.openBlockingOperator(ctx, plan)
		if err != nil {
			return nil, err
		}
		bridge, err := b.newBlockingBridge(operator)
		if err != nil {
			return nil, err
		}
		childRoot, err := b.buildJoinAware(ctx, plan.Children[0], materializerSink(operator, bridge))
		if err != nil {
			return nil, errors.Join(err, bridge.Close())
		}
		childRoot = materializerDependency(operator, bridge, childRoot)
		return &pipeline.Pipeline{
			ID:            childRoot.ID + ":" + suffix,
			Source:        bridge,
			Sink:          sink,
			Dependencies:  []*pipeline.Pipeline{childRoot},
			PreserveOrder: plan.Kind == planner.PhysicalSort && sortStageOrdered(plan.Sort),
		}, nil
	case planner.PhysicalHashJoin, planner.PhysicalCrossJoin:
		return b.lowerJoinPipeline(ctx, plan, sink)
	default:
		return nil, fmt.Errorf("physical operator %d is not wired to join-aware Push Pipeline yet", plan.Kind)
	}
}

func (b *Builder) openBlockingOperator(ctx context.Context, plan *planner.PhysicalPlan) (blocking.Operator, string, error) {
	switch plan.Kind {
	case planner.PhysicalHashAggregate:
		if b.Aggregates == nil || len(plan.Children) != 1 {
			return nil, "", fmt.Errorf("physical HASH AGGREGATE requires AggregateFactory and one child")
		}
		op, err := b.Aggregates.OpenAggregate(ctx, append([]planner.Column(nil), plan.Children[0].Output...), append([]*binder.BoundExpression(nil), plan.GroupBy...), append([]planner.AggregateSpec(nil), plan.Aggregates...), plan.Estimate)
		return op, "aggregate", err
	case planner.PhysicalDistinct:
		if b.Distincts == nil || len(plan.Children) != 1 {
			return nil, "", fmt.Errorf("physical DISTINCT requires DistinctFactory and one child")
		}
		op, err := b.Distincts.OpenDistinct(ctx, append([]planner.Column(nil), plan.Children[0].Output...), plan.Estimate)
		return op, "distinct", err
	case planner.PhysicalSort:
		if b.Sorts == nil || len(plan.Children) != 1 || len(plan.Sort) == 0 {
			return nil, "", fmt.Errorf("physical SORT requires SortFactory, one child and at least one key")
		}
		columns := append([]planner.Column(nil), plan.Children[0].Output...)
		keys := append([]planner.SortKey(nil), plan.Sort...)
		if factory, ok := b.Sorts.(TopNSortFactory); ok && plan.TopNRows > 0 {
			op, err := factory.OpenTopNSort(ctx, columns, keys, plan.Estimate, plan.TopNRows)
			return op, "sort", err
		}
		op, err := b.Sorts.OpenSort(ctx, columns, keys, plan.Estimate)
		return op, "sort", err
	default:
		return nil, "", fmt.Errorf("physical operator %d is not blocking-lowerable", plan.Kind)
	}
}

func (b *Builder) newBlockingBridge(operator blocking.Operator) (*blocking.Bridge, error) {
	if operator == nil {
		return nil, fmt.Errorf("blocking factory returned nil operator")
	}
	queue := b.BlockingQueue
	if queue == 0 {
		queue = 1
	}
	bridge, err := blocking.New(operator, queue)
	if err != nil {
		operator.Release()
		return nil, err
	}
	return bridge, nil
}

// lowerJoinPipeline 构造 build dependency + probe root；factory 在任何 child source 打开前完成语义/资源验证。
func (b *Builder) lowerJoinPipeline(ctx context.Context, plan *planner.PhysicalPlan, downstream pipeline.Sink) (*pipeline.Pipeline, error) {
	if b.Joins == nil {
		return nil, fmt.Errorf("physical JOIN requires JoinFactory")
	}
	if len(plan.Children) != 2 {
		return nil, fmt.Errorf("physical JOIN requires two children")
	}
	left, right := plan.Children[0], plan.Children[1]
	var runtime pipeline.BinaryOperator
	var err error
	if factory, ok := b.Joins.(interface {
		OpenJoinWithRequiredOutput(context.Context, planner.JoinType, []planner.Column, []planner.Column, *binder.BoundExpression, planner.CardinalityEstimate, planner.CardinalityEstimate, []bool) (pipeline.BinaryOperator, error)
	}); ok {
		runtime, err = factory.OpenJoinWithRequiredOutput(ctx, plan.Join, append([]planner.Column(nil), left.Output...), append([]planner.Column(nil), right.Output...), plan.Predicate, left.Estimate, right.Estimate, append([]bool(nil), plan.RequiredOutput...))
	} else {
		runtime, err = b.Joins.OpenJoin(ctx, plan.Join, append([]planner.Column(nil), left.Output...), append([]planner.Column(nil), right.Output...), plan.Predicate, left.Estimate, right.Estimate)
	}
	if err != nil {
		return nil, err
	}
	if runtime == nil {
		return nil, fmt.Errorf("JoinFactory returned nil runtime")
	}
	// Optional configuration preserves compatibility with existing factories.
	if configurable, ok := runtime.(interface{ SetRequiredOutputColumns([]bool) error }); ok && plan.RequiredOutput != nil {
		if err := configurable.SetRequiredOutputColumns(plan.RequiredOutput); err != nil {
			runtime.Close()
			return nil, err
		}
	}

	buildPlan, probePlan := right, left
	if runtime.BuildSide() == pipeline.BinaryBuildLeft {
		buildPlan, probePlan = left, right
	} else if runtime.BuildSide() != pipeline.BinaryBuildRight {
		runtime.Close()
		return nil, fmt.Errorf("JoinFactory returned invalid build side %d", runtime.BuildSide())
	}
	buildSink := &binaryLifecycleSink{Sink: runtime.BuildSink(), runtime: runtime}
	if buildSink.Sink == nil {
		runtime.Close()
		return nil, fmt.Errorf("JOIN runtime returned nil build sink")
	}
	buildRoot, err := b.buildJoinAware(ctx, buildPlan, buildSink)
	if err != nil {
		runtime.Close()
		return nil, err
	}

	probeRaw := runtime.ProbeSink(downstream)
	if probeRaw == nil {
		return nil, errors.Join(fmt.Errorf("JOIN runtime returned nil probe sink"), pipeline.AbortUnstarted(buildRoot), closeBinaryRuntime(runtime))
	}
	probeSink := &binaryLifecycleSink{Sink: probeRaw, runtime: runtime}
	probeRoot, err := b.buildJoinAware(ctx, probePlan, probeSink)
	if err != nil {
		return nil, errors.Join(err, pipeline.AbortUnstarted(buildRoot), closeBinaryRuntime(runtime))
	}
	// A UNION probe can emit rows in its dependency stages. Finish the build
	// before any probe dependency, rather than only before its root source.
	probeRoot.Dependencies = append([]*pipeline.Pipeline{buildRoot}, probeRoot.Dependencies...)
	probeRoot.Abort = combineAbort(probeRoot.Abort, func() error { return closeBinaryRuntime(runtime) })
	return probeRoot, nil
}

// binaryLifecycleSink 让 Pipeline 自身失败时也能关闭双输入 runtime；成功 Finalize 不额外关闭。
type binaryLifecycleSink struct {
	pipeline.Sink
	runtime pipeline.BinaryOperator
}

func (s *binaryLifecycleSink) Finished() bool { return pipeline.SinkFinished(s.Sink) }

func (s *binaryLifecycleSink) Close() error {
	var sinkErr error
	if closeable, ok := s.Sink.(pipeline.CloseableSink); ok {
		sinkErr = closeable.Close()
	}
	return errors.Join(sinkErr, closeBinaryRuntime(s.runtime))
}

func closeBinaryRuntime(runtime pipeline.BinaryOperator) error {
	if runtime != nil {
		runtime.Close()
	}
	return nil
}

func combineAbort(first, second func() error) func() error {
	return func() error {
		var firstErr, secondErr error
		if first != nil {
			firstErr = first()
		}
		if second != nil {
			secondErr = second()
		}
		return errors.Join(firstErr, secondErr)
	}
}

// lowerAggregate 创建 aggregate operator 后复用统一 blocking-stage 生命周期。
func (b *Builder) lowerAggregate(ctx context.Context, plan *planner.PhysicalPlan) (loweredStage, error) {
	plan = directJoinAggregatePlan(plan)
	child := plan.Children[0]
	if inner, keyIndex, ok := distinctCountChild(plan); ok {
		if factory, implemented := b.Aggregates.(DistinctCountAggregateFactory); implemented {
			operator, err := factory.OpenDistinctCount(ctx, inner.Children[0].Output, keyIndex, plan.Aggregates[0].Output, plan.Estimate)
			if err != nil {
				return loweredStage{}, err
			}
			return b.lowerBlockingStage(ctx, inner.Children[0], operator, "distinct-count")
		}
	}
	if len(plan.GroupBy) == 0 {
		if scan, predicate := filteredCountChild(plan); scan != nil {
			if stage, accepted, err := b.lowerCountRows(ctx, plan, *scan, predicate); accepted || err != nil {
				return stage, err
			}
		}
		if scan, mapping, ok := aggregateScanChild(child); ok {
			if sources, ok := b.Sources.(AggregateScanSourceFactory); ok {
				aggregates := remapAggregateArguments(plan.Aggregates, mapping)
				if aggregates != nil {
					source, accepted, err := sources.OpenAggregateScan(ctx, *scan.Scan, aggregates)
					if err != nil {
						return loweredStage{}, err
					}
					if accepted {
						if source == nil {
							return loweredStage{}, fmt.Errorf("source aggregate returned nil source")
						}
						return loweredStage{source: source, relationID: scan.Scan.RelationID + ":source-aggregate"}, nil
					}
				}
			}
		}
	}
	operator, _, err := b.openBlockingOperator(ctx, plan)
	if err != nil {
		return loweredStage{}, err
	}
	return b.lowerBlockingStage(ctx, plan.Children[0], operator, "aggregate")
}

// lowerCountRows 仅在扫描器能精确执行整个谓词时省略过滤算子，保留已注册的标量覆盖。
func (b *Builder) lowerCountRows(ctx context.Context, plan *planner.PhysicalPlan, scan planner.ScanSpec, predicate *binder.BoundExpression) (loweredStage, bool, error) {
	if predicate.Kind == binder.BoundFunction && b.Executor != nil {
		if _, overridden := b.Executor.Scalars[predicate.FunctionID]; overridden {
			return loweredStage{}, false, nil
		}
	}
	sources, ok := b.Sources.(CountRowsSourceFactory)
	if !ok || b.Aggregates == nil {
		return loweredStage{}, false, nil
	}
	source, accepted, err := sources.OpenCountRows(ctx, scan, predicate)
	if err != nil || !accepted {
		return loweredStage{}, false, err
	}
	if source == nil {
		return loweredStage{}, false, fmt.Errorf("filtered count returned nil source")
	}
	fail := func(err error) (loweredStage, bool, error) {
		if closer, ok := source.(pipeline.CloseableSource); ok {
			err = errors.Join(err, closer.Close())
		}
		return loweredStage{}, false, err
	}
	operator, err := b.Aggregates.OpenAggregate(ctx, nil, nil, plan.Aggregates, plan.Estimate)
	if err != nil {
		return fail(err)
	}
	bridge, err := b.newBlockingBridge(operator)
	if err != nil {
		return fail(err)
	}
	stage := loweredStage{source: source, relationID: scan.RelationID}
	return b.blockingStage(stage, operator, bridge, "filtered-count"), true, nil
}

func filteredCountChild(plan *planner.PhysicalPlan) (*planner.ScanSpec, *binder.BoundExpression) {
	if len(plan.Aggregates) != 1 {
		return nil, nil
	}
	a := plan.Aggregates[0]
	if function.ID(a.FunctionID) != function.CountID || a.Distinct || len(a.Arguments) != 0 {
		return nil, nil
	}
	child := plan.Children[0]
	if child.Kind == planner.PhysicalProject && len(child.Children) == 1 {
		for _, expr := range child.Projection {
			if expr == nil || expr.Kind != binder.BoundColumn || expr.ColumnIndex < 0 || expr.ColumnIndex >= len(child.Children[0].Output) {
				return nil, nil
			}
		}
		child = child.Children[0]
	}
	if child.Kind != planner.PhysicalFilter || child.Predicate == nil || len(child.Children) != 1 || child.Children[0].Kind != planner.PhysicalScan {
		return nil, nil
	}
	return child.Children[0].Scan, child.Predicate
}

// distinctCountChild recognizes the two-level global COUNT(DISTINCT x) plan:
// the outer aggregate has one COUNT over the inner aggregate's only group key.
func distinctCountChild(plan *planner.PhysicalPlan) (*planner.PhysicalPlan, int, bool) {
	if plan == nil || len(plan.GroupBy) != 0 || len(plan.Aggregates) != 1 || len(plan.Children) != 1 {
		return nil, 0, false
	}
	spec := plan.Aggregates[0]
	if function.ID(spec.FunctionID) != function.CountID || len(spec.Arguments) != 1 {
		return nil, 0, false
	}
	argument := spec.Arguments[0]
	if argument == nil || argument.Kind != binder.BoundColumn || argument.ColumnIndex != 0 {
		return nil, 0, false
	}
	inner := plan.Children[0]
	if inner == nil || inner.Kind != planner.PhysicalHashAggregate || len(inner.Aggregates) != 0 || len(inner.GroupBy) != 1 || len(inner.Children) != 1 || len(inner.Output) != 1 {
		return nil, 0, false
	}
	if !argument.Type.Same(inner.Output[0].Type) {
		return nil, 0, false
	}
	group := inner.GroupBy[0]
	if group == nil || group.Kind != binder.BoundColumn || group.ColumnIndex < 0 || group.ColumnIndex >= len(inner.Children[0].Output) {
		return nil, 0, false
	}
	if !group.Type.Same(inner.Children[0].Output[group.ColumnIndex].Type) {
		return nil, 0, false
	}
	return inner, group.ColumnIndex, true
}

// aggregateScanChild accepts Scan or a pure column Project over Scan, because a
// global aggregate's pre-projection only renames/reorders arguments.
func aggregateScanChild(node *planner.PhysicalPlan) (*planner.PhysicalPlan, []int, bool) {
	if node == nil {
		return nil, nil, false
	}
	if node.Kind == planner.PhysicalScan && node.Scan != nil {
		return node, nil, true
	}
	if node.Kind != planner.PhysicalProject || len(node.Children) != 1 {
		return nil, nil, false
	}
	scan := node.Children[0]
	if scan == nil || scan.Kind != planner.PhysicalScan || scan.Scan == nil {
		return nil, nil, false
	}
	mapping := make([]int, len(node.Projection))
	for i, expr := range node.Projection {
		if expr == nil || expr.Kind != binder.BoundColumn || expr.ColumnIndex < 0 || expr.ColumnIndex >= len(scan.Output) {
			return nil, nil, false
		}
		if !expr.Type.Same(scan.Output[expr.ColumnIndex].Type) {
			return nil, nil, false
		}
		mapping[i] = expr.ColumnIndex
	}
	return scan, mapping, true
}

// remapAggregateArguments rewrites projected column indexes back to scan
// indexes. nil means the aggregate has a non-column argument and must stay on
// the ordinary execution path.
func remapAggregateArguments(aggregates []planner.AggregateSpec, mapping []int) []planner.AggregateSpec {
	if mapping == nil {
		return aggregates
	}
	out := make([]planner.AggregateSpec, len(aggregates))
	for i, aggregate := range aggregates {
		arguments := make([]*binder.BoundExpression, len(aggregate.Arguments))
		for j, argument := range aggregate.Arguments {
			if argument == nil || argument.Kind != binder.BoundColumn || argument.ColumnIndex < 0 || argument.ColumnIndex >= len(mapping) {
				return nil
			}
			clone := *argument
			clone.ColumnIndex = mapping[argument.ColumnIndex]
			arguments[j] = &clone
		}
		aggregate.Arguments = arguments
		out[i] = aggregate
	}
	return out
}

// lowerDistinct 创建 DISTINCT operator 后复用统一 blocking-stage 生命周期。
func (b *Builder) lowerDistinct(ctx context.Context, plan *planner.PhysicalPlan) (loweredStage, error) {
	operator, _, err := b.openBlockingOperator(ctx, plan)
	if err != nil {
		return loweredStage{}, err
	}
	return b.lowerBlockingStage(ctx, plan.Children[0], operator, "distinct")
}

// lowerSort 创建 sort operator 后复用统一 blocking-stage 生命周期。
func (b *Builder) lowerSort(ctx context.Context, plan *planner.PhysicalPlan) (loweredStage, error) {
	operator, _, err := b.openBlockingOperator(ctx, plan)
	if err != nil {
		return loweredStage{}, err
	}
	return b.lowerBlockingStage(ctx, plan.Children[0], operator, "sort")
}

// lowerBlockingStage 用 bounded bridge 把 child Pipeline 的 Sink ownership 转成下一 stage Source。
func (b *Builder) lowerBlockingStage(ctx context.Context, child *planner.PhysicalPlan, operator blocking.Operator, suffix string) (loweredStage, error) {
	bridge, err := b.newBlockingBridge(operator)
	if err != nil {
		return loweredStage{}, err
	}
	childStage, err := b.lowerNode(ctx, child)
	if err != nil {
		return loweredStage{}, errors.Join(err, bridge.Close())
	}
	return b.blockingStage(childStage, operator, bridge, suffix), nil
}

func (b *Builder) blockingStage(childStage loweredStage, operator blocking.Operator, bridge *blocking.Bridge, suffix string) loweredStage {
	childPipeline := b.pipelineForStage(childStage, materializerSink(operator, bridge))
	childPipeline = materializerDependency(operator, bridge, childPipeline)
	return loweredStage{
		source:       bridge,
		relationID:   childStage.relationID + ":" + suffix,
		dependencies: []*pipeline.Pipeline{childPipeline},
	}
}

func directJoinAggregatePlan(plan *planner.PhysicalPlan) *planner.PhysicalPlan {
	child := plan.Children[0]
	// Pure aggregate arguments can address the JOIN schema directly. Removing
	// this pre-projection exposes the optional match-batch consumer on the bridge.
	if plan.Kind == planner.PhysicalHashAggregate && len(plan.GroupBy) == 0 && child.Kind == planner.PhysicalProject && len(child.Children) == 1 && child.Children[0].Kind == planner.PhysicalHashJoin {
		mapping := make([]int, len(child.Projection))
		pure := true
		for i, expr := range child.Projection {
			if expr == nil || expr.Kind != binder.BoundColumn || expr.ColumnIndex < 0 || expr.ColumnIndex >= len(child.Children[0].Output) || !expr.Type.Same(child.Children[0].Output[expr.ColumnIndex].Type) {
				pure = false
				break
			}
			mapping[i] = expr.ColumnIndex
		}
		if pure {
			if specs := remapAggregateArguments(plan.Aggregates, mapping); specs != nil {
				copyPlan := *plan
				copyPlan.Children, copyPlan.Aggregates = child.Children, specs
				plan, child = &copyPlan, child.Children[0]
			}
		}
	}
	return plan
}
