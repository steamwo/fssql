package csv

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/steamwo/fssql/internal/core/memory"
	"github.com/steamwo/fssql/internal/core/types"
	"github.com/steamwo/fssql/internal/storage/fileset"
	"github.com/steamwo/fssql/internal/storage/vfs"
	"github.com/steamwo/fssql/internal/tablefunc"
)

const (
	defaultInferenceSampleBytes int64 = 1 << 20
	defaultInferenceMaxBytes    int64 = 8 << 20
)

type SourceBindOptions struct {
	FileSet              fileset.PlanOptions
	Inference            InferenceOptions
	SampleBytes          int64
	MaxSampleBytes       int64
	ExplicitSchema       []types.StructField
	AutoDetect           *bool
	StrictSchema         bool
	AllowQuotedNulls     bool
	QuotedNullsSpecified bool
}

type SourceBinding struct {
	scanSet          *fileset.ScanSet
	schema           InferredSchema
	inference        InferenceOptions
	schemaFile       int
	allowQuotedNulls bool
	strictSchema     bool
}
func (b SourceBinding) ScanSet() *fileset.ScanSet{return b.scanSet}
func (b SourceBinding) Schema() InferredSchema{out:=b.schema;out.Fields=append([]types.StructField(nil),b.schema.Fields...);out.Formats=append([]string(nil),b.schema.Formats...);return out}
func (b SourceBinding) InferenceOptions() InferenceOptions{return b.inference}
func (b SourceBinding) AllowQuotedNulls()bool{return b.allowQuotedNulls}
func (b SourceBinding) MatchedFiles()int{if b.scanSet==nil{return 0};return b.scanSet.MatchedFiles()}
func (b SourceBinding) SchemaFiles()int{return b.schemaFile}
func (b SourceBinding) Fingerprint()string{if b.scanSet==nil{return ""};return b.scanSet.Fingerprint()}
func (b SourceBinding) Types()[]types.LogicalType{out:=make([]types.LogicalType,len(b.schema.Fields));for i:=range b.schema.Fields{out[i]=b.schema.Fields[i].Type};return out}

type SourceBinder struct {
	registry *vfs.Registry
	planner *fileset.Planner
	scope *memory.Scope
	bm *memory.BufferManager
	statementSamples fileset.StatementSampleMemo[InferredSchema]
}
func NewSourceBinder(registry *vfs.Registry,scope *memory.Scope,bm *memory.BufferManager)(*SourceBinder,error){if registry==nil||scope==nil||bm==nil{return nil,errors.New("csv: source binder requires registry, memory scope, and buffer manager")};return &SourceBinder{registry:registry,planner:fileset.NewPlanner(registry),scope:scope,bm:bm},nil}
// BindStatement shares CSV inference only within the statement that owns
// this binder, after re-planning and obtaining the current file fingerprint.
func (b *SourceBinder) BindStatement(ctx context.Context, pattern string) (SourceBinding, error) {
	return b.bind(ctx, pattern, SourceBindOptions{}, true)
}

func (b *SourceBinder) Bind(ctx context.Context, pattern string, opts SourceBindOptions) (SourceBinding, error) {
	return b.bind(ctx, pattern, opts, false)
}

func (b *SourceBinder) bind(ctx context.Context, pattern string, opts SourceBindOptions, statement bool) (SourceBinding, error) {
	source := pattern
	if b==nil||b.registry==nil||b.planner==nil||b.scope==nil||b.bm==nil{return SourceBinding{},errors.New("csv: uninitialized source binder")}
	if strings.HasPrefix(pattern,tablefunc.Prefix){decoded,parsed,err:=ParseTableFunctionSource(pattern);if err!=nil{return SourceBinding{},err};pattern,opts=decoded,parsed}
	if opts.AutoDetect!=nil&&!*opts.AutoDetect&&len(opts.ExplicitSchema)==0{return SourceBinding{},fmt.Errorf("csv: auto_detect=false requires explicit schema")}
	if opts.StrictSchema && (!opts.Inference.Header || len(opts.ExplicitSchema) == 0) {
		return SourceBinding{}, fmt.Errorf("csv: strict_schema requires header=true and explicit columns")
	}
	if opts.FileSet.View.FileCompression==""&&b.registry.HasObjectViews(){opts.FileSet.View.FileCompression="auto"}
	scanSet,err:=b.planner.Plan(ctx,pattern,opts.FileSet);if err!=nil{return SourceBinding{},err};files:=scanSet.Files();if len(files)==0{return SourceBinding{},fileset.ErrNoMatches}
	if len(opts.ExplicitSchema)>0{fields:=make([]types.StructField,len(opts.ExplicitSchema));copy(fields,opts.ExplicitSchema);return SourceBinding{scanSet:scanSet,schema:InferredSchema{Fields:fields},inference:opts.Inference,schemaFile:0,allowQuotedNulls:opts.AllowQuotedNulls,strictSchema:opts.StrictSchema},nil}
	if statement {
		if sample, ok := b.statementSamples.Lookup(source, scanSet.Fingerprint()); ok {
			return SourceBinding{scanSet:scanSet,schema:sample,inference:opts.Inference,schemaFile:1,allowQuotedNulls:opts.AllowQuotedNulls}, nil
		}
	}
	// Empty shards contribute no records. Keep deterministic filename order
	// but use the first nonempty file for inferred names and column types.
	file:=files[0]
	for _, candidate:=range files{if candidate.Size>0{file=candidate;break}}
	if file.Size<=0{return SourceBinding{},fmt.Errorf("csv: cannot infer schema from empty file set starting at %s",file.URI.String())}
	driver,err:=b.registry.DriverFor(file.URI);if err!=nil{return SourceBinding{},err};caps,err:=b.registry.EffectiveCapabilities(ctx,file.URI);if err!=nil{return SourceBinding{},err};if !caps.Has(vfs.RandomRead){return SourceBinding{},fmt.Errorf("csv: schema inference requires RandomRead for %s",file.URI.String())}
	sample:=opts.SampleBytes;if sample<=0{sample=defaultInferenceSampleBytes};maxSample:=opts.MaxSampleBytes;if maxSample<=0{maxSample=defaultInferenceMaxBytes};if maxSample<sample{maxSample=sample};if sample>file.Size{sample=file.Size};if maxSample>file.Size{maxSample=file.Size};inferOpts:=opts.Inference;var lastErr error
	for{result,readErr:=vfs.ReadInputRange(ctx,driver.ReadRange,vfs.RangeRequest{URI:file.URI,Offset:0,Length:sample,Expected:&file.Identity,Tag:memory.TagReadAhead},b.scope,b.bm);if readErr!=nil{return SourceBinding{},readErr};data,_:=trimCSVUTF8BOM(result.Buffer.Bytes());inferOpts.Final=sample==file.Size;inferred,inferErr:=InferSchema(data,inferOpts,b.scope,b.bm);result.Buffer.Release();if inferErr==nil{if statement{b.statementSamples.Remember(source,scanSet.Fingerprint(),inferred)};return SourceBinding{scanSet:scanSet,schema:inferred,inference:opts.Inference,schemaFile:1,allowQuotedNulls:opts.AllowQuotedNulls},nil};lastErr=inferErr;if sample>=maxSample||sample>=file.Size{break};next:=sample*2;if next>maxSample{next=maxSample};if next>file.Size{next=file.Size};if next==sample{break};sample=next}
	return SourceBinding{},fmt.Errorf("csv: schema inference %s: %w",file.URI.String(),lastErr)
}
