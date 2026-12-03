export const hrtime = {
  bigint: () => BigInt(Math.trunc(performance.now() * 1_000_000)),
};

export const versions = {};
