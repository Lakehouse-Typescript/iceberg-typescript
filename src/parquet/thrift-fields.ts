// Field IDs from the Parquet Thrift schema. The compact reader and writer
// use these keys for every struct, including unknown fields.

export const enum BloomFilterAlgorithmField {
  block = 'field_1',
}

export const enum BloomFilterCompressionField {
  uncompressed = 'field_1',
}

export const enum BloomFilterHashField {
  xxhash = 'field_1',
}

export const enum BloomFilterHeaderField {
  numBytes = 'field_1',
  algorithm = 'field_2',
  hash = 'field_3',
  compression = 'field_4',
}

export const enum BoundingBoxField {
  xmin = 'field_1',
  xmax = 'field_2',
  ymin = 'field_3',
  ymax = 'field_4',
  zmin = 'field_5',
  zmax = 'field_6',
  mmin = 'field_7',
  mmax = 'field_8',
}

export const enum ColumnChunkField {
  filePath = 'field_1',
  fileOffset = 'field_2',
  metaData = 'field_3',
  offsetIndexOffset = 'field_4',
  offsetIndexLength = 'field_5',
  columnIndexOffset = 'field_6',
  columnIndexLength = 'field_7',
  cryptoMetadata = 'field_8',
  encryptedColumnMetadata = 'field_9',
}

export const enum ColumnCryptoMetaDataField {
  encryptionWithFooterKey = 'field_1',
  encryptionWithColumnKey = 'field_2',
}

export const enum ColumnIndexField {
  nullPages = 'field_1',
  minValues = 'field_2',
  maxValues = 'field_3',
  boundaryOrder = 'field_4',
  nullCounts = 'field_5',
  repetitionLevelHistograms = 'field_6',
  definitionLevelHistograms = 'field_7',
  nanCounts = 'field_8',
}

export const enum ColumnMetaDataField {
  type = 'field_1',
  encodings = 'field_2',
  pathInSchema = 'field_3',
  codec = 'field_4',
  numValues = 'field_5',
  totalUncompressedSize = 'field_6',
  totalCompressedSize = 'field_7',
  keyValueMetadata = 'field_8',
  dataPageOffset = 'field_9',
  indexPageOffset = 'field_10',
  dictionaryPageOffset = 'field_11',
  statistics = 'field_12',
  encodingStats = 'field_13',
  bloomFilterOffset = 'field_14',
  bloomFilterLength = 'field_15',
  sizeStatistics = 'field_16',
  geospatialStatistics = 'field_17',
}

export const enum ColumnOrderField {
  typeOrder = 'field_1',
  ieee754TotalOrder = 'field_2',
  int96TimestampOrder = 'field_3',
}

export const enum DataPageHeaderField {
  numValues = 'field_1',
  encoding = 'field_2',
  definitionLevelEncoding = 'field_3',
  repetitionLevelEncoding = 'field_4',
  statistics = 'field_5',
}

export const enum DataPageHeaderV2Field {
  numValues = 'field_1',
  numNulls = 'field_2',
  numRows = 'field_3',
  encoding = 'field_4',
  definitionLevelsByteLength = 'field_5',
  repetitionLevelsByteLength = 'field_6',
  isCompressed = 'field_7',
  statistics = 'field_8',
}

export const enum DecimalTypeField {
  scale = 'field_1',
  precision = 'field_2',
}

export const enum DictionaryPageHeaderField {
  numValues = 'field_1',
  encoding = 'field_2',
  isSorted = 'field_3',
}

export const enum EncryptionAlgorithmField {
  aesGcmV1 = 'field_1',
  aesGcmCtrV1 = 'field_2',
}

export const enum FileAadField {
  aadPrefix = 'field_1',
  aadFileUnique = 'field_2',
  supplyAadPrefix = 'field_3',
}

export const enum FileCryptoMetaDataField {
  encryptionAlgorithm = 'field_1',
  keyMetadata = 'field_2',
}

export const enum FileMetaDataField {
  version = 'field_1',
  schema = 'field_2',
  numRows = 'field_3',
  rowGroups = 'field_4',
  keyValueMetadata = 'field_5',
  createdBy = 'field_6',
  columnOrders = 'field_7',
  encryptionAlgorithm = 'field_8',
  footerSigningKeyMetadata = 'field_9',
}

export const enum GeographyTypeField {
  crs = 'field_1',
  algorithm = 'field_2',
}

export const enum GeometryTypeField {
  crs = 'field_1',
}

export const enum GeospatialStatisticsField {
  bbox = 'field_1',
  geospatialTypes = 'field_2',
}

export const enum IntTypeField {
  bitWidth = 'field_1',
  isSigned = 'field_2',
}

export const enum FiniteVectorTypeField {
  numElements = 'field_1',
}

export const enum KeyValueField {
  key = 'field_1',
  value = 'field_2',
}

export const enum LogicalTypeField {
  string = 'field_1',
  map = 'field_2',
  list = 'field_3',
  enum = 'field_4',
  decimal = 'field_5',
  date = 'field_6',
  time = 'field_7',
  timestamp = 'field_8',
  integer = 'field_10',
  unknown = 'field_11',
  json = 'field_12',
  bson = 'field_13',
  uuid = 'field_14',
  float16 = 'field_15',
  variant = 'field_16',
  geometry = 'field_17',
  geography = 'field_18',
  file = 'field_19',
  finiteVector = 'field_20',
}

export const enum OffsetIndexField {
  pageLocations = 'field_1',
  unencodedByteArrayDataBytes = 'field_2',
}

export const enum PageEncodingStatsField {
  pageType = 'field_1',
  encoding = 'field_2',
  count = 'field_3',
}

export const enum PageHeaderField {
  type = 'field_1',
  uncompressedPageSize = 'field_2',
  compressedPageSize = 'field_3',
  crc = 'field_4',
  dataPageHeader = 'field_5',
  indexPageHeader = 'field_6',
  dictionaryPageHeader = 'field_7',
  dataPageHeaderV2 = 'field_8',
}

export const enum PageLocationField {
  offset = 'field_1',
  compressedPageSize = 'field_2',
  firstRowIndex = 'field_3',
}

export const enum RowGroupField {
  columns = 'field_1',
  totalByteSize = 'field_2',
  numRows = 'field_3',
  sortingColumns = 'field_4',
  fileOffset = 'field_5',
  totalCompressedSize = 'field_6',
  ordinal = 'field_7',
}

export const enum SchemaElementField {
  type = 'field_1',
  typeLength = 'field_2',
  repetitionType = 'field_3',
  name = 'field_4',
  numChildren = 'field_5',
  convertedType = 'field_6',
  scale = 'field_7',
  precision = 'field_8',
  fieldId = 'field_9',
  logicalType = 'field_10',
}

export const enum SizeStatisticsField {
  unencodedByteArrayDataBytes = 'field_1',
  repetitionLevelHistogram = 'field_2',
  definitionLevelHistogram = 'field_3',
}

export const enum SortingColumnField {
  columnIdx = 'field_1',
  descending = 'field_2',
  nullsFirst = 'field_3',
}

export const enum StatisticsField {
  max = 'field_1',
  min = 'field_2',
  nullCount = 'field_3',
  distinctCount = 'field_4',
  maxValue = 'field_5',
  minValue = 'field_6',
  isMaxValueExact = 'field_7',
  isMinValueExact = 'field_8',
  nanCount = 'field_9',
}

export const enum TimeTypeField {
  isAdjustedToUTC = 'field_1',
  unit = 'field_2',
}

export const enum TimeUnitField {
  millis = 'field_1',
  micros = 'field_2',
  nanos = 'field_3',
}

export const enum TimestampTypeField {
  isAdjustedToUTC = 'field_1',
  unit = 'field_2',
}

export const enum VariantTypeField {
  specificationVersion = 'field_1',
}
