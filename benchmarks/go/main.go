package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

type predicate struct {
	Type, Column  string
	Lo, Hi, Value int32
	Values        []int32
	Negated       bool
}

func (p *predicate) expression() iceberg.BooleanExpression {
	if p == nil {
		return iceberg.AlwaysTrue{}
	}
	column := iceberg.Reference(p.Column)
	switch p.Type {
	case "eq":
		return iceberg.EqualTo(column, p.Value)
	case "range":
		return iceberg.NewAnd(iceberg.GreaterThanEqual(column, p.Lo),
			iceberg.LessThan(column, p.Hi))
	case "in":
		if p.Negated {
			return iceberg.NotIn(column, p.Values...)
		}
		return iceberg.IsIn(column, p.Values...)
	default:
		panic("unknown filter " + p.Type)
	}
}

type job struct {
	ID, Group, Type, Metadata, Snapshot, FromSnapshot string
	Projection                                        []string
	Filter                                            *predicate
	Expected                                          []int64
	WarmHandle, MetadataCount, PartitionedWrite       bool
	Repetitions, WriteRows, ExpectedFiles             int
	Limit                                             *int64
	ExpireCutoff                                      int64
}

type measurement struct {
	ID     string     `json:"id"`
	Times  []float64  `json:"times,omitempty"`
	Result []int64    `json:"result,omitempty"`
	Plan   [][]string `json:"plan,omitempty"`
	Error  string     `json:"error,omitempty"`
}

func must[T any](value T, err error) T {
	check(err)
	return value
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func require(ok bool, message string, args ...any) {
	if !ok {
		panic(fmt.Sprintf(message, args...))
	}
}

const batchSize = 8192
const concurrency = 1

var standardColumns = []string{"id", "amount"}
var coldScan = os.Getenv("ICEBERG_BENCH_COLD_SCAN") == "1"

func scanOptions(j job) []table.ScanOption {
	fields := j.Projection
	if j.Type == "count" {
		fields = []string{"id"}
	}
	options := []table.ScanOption{table.WithSelectedFields(fields...),
		table.WithRowFilter(j.Filter.expression()),
		table.WithArrowBatchSize(batchSize), table.WithMaxConcurrency(concurrency)}
	if j.Snapshot != "" {
		options = append(options, table.WithSnapshotID(must(strconv.ParseInt(
			j.Snapshot, 10, 64))))
	}
	if j.Limit != nil {
		options = append(options, table.WithLimit(*j.Limit))
	}
	return options
}

func openTable(ctx context.Context, location string) *table.Table {
	return must(table.NewFromLocation(ctx, table.Identifier{"benchmark"}, location,
		func(context.Context) (iceio.IO, error) {
			return iceio.LocalFS{}, nil
		}, nil))
}

func openResult(t *table.Table) []int64 {
	meta := t.Metadata()
	return []int64{int64(t.Schema().NumFields()), int64(len(meta.Snapshots())),
		int64(meta.FormatVersion())}
}

func valueHash(col arrow.Array, i int) uint32 {
	if col.IsNull(i) {
		return 0x76ef1a23
	}
	switch col := col.(type) {
	case *array.Int32:
		return uint32(col.Value(i)) * 0xa193d31f
	case *array.Int64:
		return uint32(col.Value(i)) * 0xa193d31f
	case *array.String:
		return textHash(col.Value(i))
	case *array.LargeString:
		return textHash(col.Value(i))
	case *array.Struct:
		return valueHash(col.Field(0), i)*31 + valueHash(col.Field(1), i)
	default:
		panic(fmt.Sprintf("unsupported verification array %T", col))
	}
}

func textHash(value string) uint32 {
	hash := uint32(0x811c9dc5)
	for _, char := range value {
		hash = (hash ^ uint32(char)) * 0x01000193
	}
	return hash
}

func scanRows(ctx context.Context, scan *table.Scan, fields []string,
	verify bool, onFirstBatch func()) []int64 {
	result := make([]int64, 3)
	schema, records, err := scan.ToArrowRecords(ctx)
	check(err)
	var projection []int
	if verify {
		for _, name := range fields {
			index := schema.FieldIndices(name)
			require(len(index) == 1, "expected one Arrow column %q", name)
			projection = append(projection, index[0])
		}
	}
	for record, err := range records {
		check(err)
		if onFirstBatch != nil && record.NumRows() > 0 {
			onFirstBatch()
			onFirstBatch = nil
		}
		result[0] += record.NumRows()
		if verify && record.NumRows() != 0 {
			func() {
				defer record.Release()
				ids := record.Column(projection[0]).(*array.Int32).Int32Values()
				for i, value := range ids {
					id := uint32(value)
					result[1] += int64(id * 0x9e3779b1)
					hash := id
					for _, index := range projection {
						hash = (hash ^ valueHash(record.Column(index), i)) * 0x01000193
					}
					result[2] += int64(hash)
				}
			}()
		} else {
			record.Release()
		}
	}
	return result
}

func attachedDeletes(task table.FileScanTask) int {
	return len(task.DeleteFiles) + len(task.EqualityDeleteFiles) + len(
		task.DeletionVectorFiles)
}

func planResult(tasks []table.FileScanTask) []int64 {
	result := []int64{int64(len(tasks)), 0, 0}
	for _, task := range tasks {
		result[1] += task.File.Count()
		result[2] += int64(attachedDeletes(task))
	}
	return result
}

func countFromManifests(
	ctx context.Context,
	reader *table.Table,
	scan *table.Scan,
) int64 {
	head := reader.CurrentSnapshot()
	if head == nil {
		return 0
	}
	manifests := must(head.Manifests(ctx, must(reader.FS(ctx))))
	seen := make(map[string]struct{}, len(manifests))
	var total int64
	for _, manifest := range manifests {
		_, duplicate := seen[manifest.FilePath()]
		added, existing := manifest.AddedRows(), manifest.ExistingRows()
		if duplicate || manifest.ManifestContent() != iceberg.ManifestContentData ||
			added < 0 || existing < 0 {
			total = 0
			for _, task := range must(scan.PlanFiles(ctx)) {
				require(task.Start == 0 && task.Length == task.File.FileSizeBytes() &&
					attachedDeletes(task) == 0,
					"metadata count requires whole files without deletes")
				total += task.File.Count()
			}
			return total
		}
		seen[manifest.FilePath()] = struct{}{}
		total += added + existing
	}
	return total
}

func executeRead(
	ctx context.Context,
	j job,
	reader *table.Table,
	options []table.ScanOption,
	verify bool,
	onFirstBatch func(),
) any {
	if reader == nil {
		reader = openTable(ctx, j.Metadata)
	}
	if j.Type == "open" {
		if verify {
			return openResult(reader)
		}
		return reader
	}
	if j.FromSnapshot != "" {
		from := must(strconv.ParseInt(j.FromSnapshot, 10, 64))
		return must(reader.NewIncrementalAppendScan(options...).FromSnapshotExclusive(
			from).PlanFiles(ctx))
	}
	scan := reader.Scan(options...)
	defer scan.Close()
	if j.Type == "plan" {
		return must(scan.PlanFiles(ctx))
	}
	if j.Type == "count" {
		if j.MetadataCount {
			return []int64{countFromManifests(ctx, reader, scan)}
		}
		return scanRows(ctx, scan, nil, false, nil)[:1]
	}
	return scanRows(ctx, scan, j.Projection, verify, onFirstBatch)
}

func benchmarkRead(ctx context.Context, j job, samples, warmups int) ([]float64,
	[]int64, [][]string) {
	options := scanOptions(j)
	var reader *table.Table
	if j.WarmHandle {
		reader = openTable(ctx, j.Metadata)
	}
	times := make([]float64, 0, samples)
	var firstBatchMs float64
	repetitions := max(j.Repetitions, 1)
	for trial := -warmups; trial < samples; trial++ {
		var result any
		start := time.Now()
		var onFirstBatch func()
		if coldScan && firstBatchMs == 0 {
			onFirstBatch = func() {
				firstBatchMs = float64(time.Since(start).Nanoseconds()) / 1e6
			}
		}
		for range repetitions {
			result = executeRead(ctx, j, reader, options, false, onFirstBatch)
		}
		elapsed := float64(time.Since(start).Nanoseconds()) / 1e6 / float64(
			repetitions)
		switch j.Type {
		case "plan":
			require(slices.Equal(planResult(result.([]table.FileScanTask)), j.Expected),
				"incorrect file plan")
		case "scan", "count":
			require(result.([]int64)[0] == j.Expected[0], "row count %d, want %d",
				result.([]int64)[0], j.Expected[0])
		}
		runtime.KeepAlive(result)
		if trial >= 0 {
			times = append(times, elapsed)
		}
	}
	if coldScan {
		check(json.NewEncoder(os.Stdout).Encode(struct {
			ID           string  `json:"id"`
			ScanFinished bool    `json:"scanFinished"`
			FirstBatchMs float64 `json:"firstBatchMs,omitempty"`
		}{j.ID, true, firstBatchMs}))
	}
	result := executeRead(ctx, j, reader, options, true, nil)
	if j.Type == "plan" {
		tasks := result.([]table.FileScanTask)
		plan := make([][]string, 0, len(tasks))
		for _, task := range tasks {
			paths := []string{task.File.FilePath()}
			for _, deletes := range [][]iceberg.DataFile{task.DeleteFiles,
				task.EqualityDeleteFiles, task.DeletionVectorFiles} {
				for _, file := range deletes {
					paths = append(paths, file.FilePath())
				}
			}
			slices.Sort(paths[1:])
			plan = append(plan, paths)
		}
		slices.SortFunc(plan, func(a, b []string) int {
			return strings.Compare(a[0],
				b[0])
		})
		return times, planResult(tasks), plan
	}
	return times, result.([]int64), nil
}

func measure(ctx context.Context, j job, samples, warmups int,
	tempRoot string) (r measurement) {
	r.ID = j.ID
	defer func() {
		if err := recover(); err != nil {
			r.Error = fmt.Sprint(err)
		}
	}()
	if j.Group == "write" || j.Group == "maintenance" {
		r.Times, r.Result = benchmarkWrite(ctx, j, samples, warmups, tempRoot)
	} else {
		r.Times, r.Result, r.Plan = benchmarkRead(ctx, j, samples, warmups)
	}
	require(slices.Equal(r.Result, j.Expected), "result %v, want %v", r.Result,
		j.Expected)
	return r
}

func main() {
	require(len(os.Args) == 5,
		"expected cases file, samples, warmups and temporary directory")
	raw := must(os.ReadFile(os.Args[1]))
	samples := must(strconv.Atoi(os.Args[2]))
	warmups := must(strconv.Atoi(os.Args[3]))
	var jobs []job
	check(json.Unmarshal(raw, &jobs))
	out := json.NewEncoder(os.Stdout)
	for _, j := range jobs {
		result := measure(context.Background(), j, samples, warmups, os.Args[4])
		check(out.Encode(result))
	}
}
