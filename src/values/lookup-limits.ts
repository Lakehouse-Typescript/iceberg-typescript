/** Tuning limits for choosing dense lookup tables for integer value sets. */
export const minimumDenseLookupMembers = 32;
export const denseLookupSpanPerMember = 128;
export const maxDenseIntegerLookupSpan = 128 * 1024;
export const maxDenseLongLookupSpan = 8 * 1024 * 1024;
