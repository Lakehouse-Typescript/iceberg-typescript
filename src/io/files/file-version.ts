/** Opaque storage version token and modification time for one object. */
export interface FileVersion {
  /** Opaque provider token identifying this object version. */
  readonly version: string;
  /** Object modification time in Unix milliseconds. */
  readonly lastModifiedMs: number;
}
