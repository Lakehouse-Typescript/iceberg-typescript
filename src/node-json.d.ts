interface JSON {
  /** Wraps a JSON primitive token for verbatim output by JSON.stringify. */
  rawJSON(text: string): object;
}
