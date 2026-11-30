/** First partition field ID assigned by the Iceberg v1 reference
 * implementation. */
export const legacyPartitionFieldIdStart = 1000;

/** Last assigned partition field ID before a table has any partition fields. */
export const initialLastAssignedPartitionFieldId =
  legacyPartitionFieldIdStart - 1;
