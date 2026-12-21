export const sequenceStatsBaseId = 9_000;
export const rowIdStatsBaseId = 9_200;
export const timestampStatsBaseId = 9_400;
export const statsFieldIdWidth = 200;
export const columnStatsStartId = 10_000;
export const columnStatsEndId = 200_000_000;

export function nextV4PartitionFieldId(id: number): number {
  const lineageEnd = timestampStatsBaseId + statsFieldIdWidth;
  if (id >= sequenceStatsBaseId && id < lineageEnd) {
    return lineageEnd;
  }
  if (id >= columnStatsStartId && id < columnStatsEndId) {
    return columnStatsEndId;
  }
  return id;
}
