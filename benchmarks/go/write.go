package main

import (
	"context"
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
)

func createSchema(partitioned bool) (*iceberg.Schema, *iceberg.PartitionSpec) {
	fields := []iceberg.NestedField{
		{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32, Required: true},
		{ID: 2, Name: "amount", Type: iceberg.PrimitiveTypes.Int32, Required: true},
	}
	if !partitioned {
		return iceberg.NewSchema(0, fields...), nil
	}
	fields = append(fields, iceberg.NestedField{ID: 3, Name: "shard",
		Type: iceberg.PrimitiveTypes.Int32, Required: true})
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{
		SourceIDs: []int{3}, FieldID: 1000, Name: "shard",
		Transform: iceberg.IdentityTransform{},
	})
	return iceberg.NewSchema(0, fields...), &spec
}

func buildRecords(n int, partitioned bool) arrow.RecordBatch {
	fields := []arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}, {
		Name: "amount", Type: arrow.PrimitiveTypes.Int32}}
	if partitioned {
		fields = append(fields, arrow.Field{Name: "shard",
			Type: arrow.PrimitiveTypes.Int32})
	}
	builder := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(
		fields, nil))
	defer builder.Release()
	builder.Reserve(n)
	ids := builder.Field(0).(*array.Int32Builder)
	amounts := builder.Field(1).(*array.Int32Builder)
	for id := range n {
		ids.Append(int32(id))
		amounts.Append(int32((id * 19) % 1009))
		if partitioned {
			builder.Field(2).(*array.Int32Builder).Append(int32(id / 4096))
		}
	}
	return builder.NewRecordBatch()
}

func cloneTable(ctx context.Context, j job, destination string) {
	var metadata map[string]json.RawMessage
	check(json.Unmarshal(must((iceio.LocalFS{}).ReadFile(ctx, j.Metadata)),
		&metadata))
	location := (&url.URL{Scheme: "file", Path: destination}).String()
	metadata["location"] = must(json.Marshal(location))
	metadata["metadata-log"] = json.RawMessage("[]")
	dir := filepath.Join(destination, "metadata")
	check(os.MkdirAll(dir, 0o755))
	check(os.WriteFile(filepath.Join(dir, "v1.metadata.json"), must(json.Marshal(
		metadata)), 0o644))
}

func createTable(ctx context.Context, cat *hadoop.Catalog,
	ident table.Identifier, j job) *table.Table {
	schema, spec := createSchema(j.PartitionedWrite)
	options := []catalog.CreateTableOpt{catalog.WithProperties(iceberg.Properties{
		"format-version": "2", "write.parquet.compression-codec": "snappy",
		"commit.manifest-merge.enabled": "false",
	})}
	if spec != nil {
		options = append(options, catalog.WithPartitionSpec(spec))
	}
	return must(cat.CreateTable(ctx, ident, schema, options...))
}

func mutate(ctx context.Context, j job, cat *hadoop.Catalog,
	ident table.Identifier,
	before *table.Table,
	input array.RecordReader,
) *table.Table {
	switch j.Type {
	case "create":
		return createTable(ctx, cat, ident, j)
	case "append":
		return must(before.Append(ctx, input, nil))
	case "delete":
		return must(before.Delete(ctx, j.Filter.expression(), nil,
			table.WithDeleteConcurrency(concurrency)))
	case "compact":
		scan := before.Scan(table.WithMaxConcurrency(concurrency))
		defer scan.Close()
		tasks := must(scan.PlanFiles(ctx))
		var size int64
		for _, task := range tasks {
			size += task.File.FileSizeBytes()
		}
		groups := []table.CompactionTaskGroup{{Tasks: tasks, TotalSizeBytes: size}}
		return must(before.RewriteDataFiles(ctx, groups,
			table.RewriteDataFilesOptions{GroupOptions: []table.CompactionGroupOption{
				table.WithCompactionScanConcurrency(concurrency),
				table.WithCompactionArrowBatchSize(batchSize),
				table.WithCompactionTargetFileSize(512 * 1024 * 1024),
			}})).Table
	}
	txn := before.NewTransaction()
	switch j.Type {
	case "rewrite":
		require(!must(txn.RewriteManifests(ctx)).IsNoOp(),
			"rewrite unexpectedly made no changes")
	case "expire":
		cutoff := time.UnixMilli(j.ExpireCutoff)
		check(txn.ExpireSnapshots(table.WithOlderThan(time.Since(cutoff)),
			table.WithRetainLast(2), table.WithPostCommit(false)))
	case "schema":
		check(txn.UpdateSchema(true, false).AddColumn([]string{"new_field"},
			iceberg.PrimitiveTypes.Int32, "", false, nil).Commit())
	case "properties":
		check(txn.SetProperties(iceberg.Properties{"benchmark-property": "set"}))
	case "statistics":
		must(txn.ComputePartitionStatistics(ctx))
	default:
		panic("unknown write operation " + j.Type)
	}
	return must(txn.Commit(ctx))
}

func statisticsResult(ctx context.Context, after *table.Table) []int64 {
	var stats []table.PartitionStatisticsFile
	for stat := range after.Metadata().PartitionStatistics() {
		stats = append(stats, stat)
	}
	require(
		len(stats) == 1 && stats[0].SnapshotID == after.CurrentSnapshot().SnapshotID,
		"wrong stats registration",
	)
	path := must(url.Parse(stats[0].StatisticsPath)).Path
	input := must(os.Open(path))
	defer input.Close()
	parquetFile := must(file.NewParquetReader(input, file.WithReadProps(
		parquet.NewReaderProperties(memory.DefaultAllocator))))
	reader := must(pqarrow.NewFileReader(
		parquetFile, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator,
	))
	records := must(reader.ReadTable(ctx))
	defer records.Release()
	result := []int64{records.NumRows(), 0, 0}
	for position, name := range []string{"data_record_count", "data_file_count"} {
		index := records.Schema().FieldIndices(name)
		require(len(index) == 1, "missing stats field %s", name)
		for _, chunk := range records.Column(index[0]).Data().Chunks() {
			for i := range chunk.Len() {
				switch col := chunk.(type) {
				case *array.Int64:
					result[position+1] += col.Value(i)
				case *array.Int32:
					result[position+1] += int64(col.Value(i))
				default:
					panic("unexpected statistics column type")
				}
			}
		}
	}
	return result
}

func verifyWrite(
	ctx context.Context,
	j job,
	before, after *table.Table,
) []int64 {
	if j.Type == "create" {
		return openResult(after)
	}
	meta := after.Metadata()
	head := after.CurrentSnapshot()
	switch j.Type {
	case "expire", "schema", "properties", "statistics":
		require(head != nil && head.SnapshotID == before.CurrentSnapshot().SnapshotID,
			"metadata-only commit changed the current snapshot")
	default:
		base := before.CurrentSnapshot()
		require(head != nil && (base == nil || base.SnapshotID != head.SnapshotID),
			"row operation did not publish a snapshot")
	}
	switch j.Type {
	case "expire":
		return []int64{int64(len(meta.Snapshots()))}
	case "schema":
		field, ok := after.Schema().FindFieldByName("new_field")
		require(ok && field.ID == 3 && !field.Required && field.Type.Equals(
			iceberg.PrimitiveTypes.Int32), "wrong added column")
		return openResult(after)
	case "properties":
		value := int64(0)
		if meta.Properties()["benchmark-property"] == "set" {
			value = 1
		}
		return []int64{int64(len(meta.Snapshots())), value}
	case "statistics":
		return statisticsResult(ctx, after)
	}
	if j.Type == "rewrite" {
		manifests := must(head.Manifests(ctx, must(after.FS(ctx))))
		require(len(manifests) == 1, "expected one rewritten manifest, got %d", len(
			manifests))
	}
	j.Filter = nil
	j.Projection = standardColumns
	scan := after.Scan(scanOptions(j)...)
	defer scan.Close()
	require(len(must(scan.PlanFiles(ctx))) == j.ExpectedFiles,
		"wrong number of output data files")
	return scanRows(ctx, scan, j.Projection, true, nil)
}

func benchmarkWrite(ctx context.Context, j job, samples, warmups int,
	tempRoot string) ([]float64, []int64) {
	var batch arrow.RecordBatch
	if j.WriteRows != 0 {
		batch = buildRecords(j.WriteRows, j.PartitionedWrite)
		defer batch.Release()
	}
	times := make([]float64, 0, samples)
	var result []int64
	for trial := -warmups; trial < samples; trial++ {
		elapsed := func() float64 {
			dir := must(os.MkdirTemp(tempRoot, "go-"))
			defer os.RemoveAll(dir)
			cat := must(hadoop.NewCatalog(ctx, "benchmark", dir, nil))
			ident := table.Identifier{"bench", "trial"}
			check(cat.CreateNamespace(ctx, ident[:1], nil))
			var prev *table.Table
			if j.Metadata != "" {
				cloneTable(ctx, j, filepath.Join(dir, "bench", "trial"))
				prev = must(cat.LoadTable(ctx, ident))
			} else if j.Type != "create" {
				prev = createTable(ctx, cat, ident, j)
			}
			var input array.RecordReader
			if batch != nil {
				input = must(array.NewRecordReader(batch.Schema(), []arrow.RecordBatch{
					batch}))
				defer input.Release()
			}
			start := time.Now()
			mutate(ctx, j, cat, ident, prev, input)
			elapsed := float64(time.Since(start).Nanoseconds()) / 1e6
			if trial == samples-1 {
				result = verifyWrite(ctx, j, prev, must(cat.LoadTable(ctx, ident)))
			}
			return elapsed
		}()
		if trial >= 0 {
			times = append(times, elapsed)
		}
	}
	return times, result
}
