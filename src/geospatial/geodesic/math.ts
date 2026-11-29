// Adapted from GeographicLib by Charles Karney. See THIRD_PARTY_NOTICES.

export const degree = Math.PI / 180;

export function square(x: number) {
  return x * x;
}

export function hypot(x: number, y: number) {
  // Keep the geodesic reference rounding for these bounded inputs.
  return Math.sqrt(x * x + y * y);
}

export function copySign(x: number, y: number) {
  return Math.abs(x) * (y < 0 || (y === 0 && 1 / y < 0) ? -1 : 1);
}

export function sum(u: number, v: number) {
  const s = u + v;
  const up = s - v;
  const vpp = s - up;
  // Return the rounded sum and its exact rounding error.
  const t = s ? 0 - (up - u + (vpp - v)) : s;
  return { s, t };
}

export function coefficient(values: number[], index: number): number {
  return values[index] ?? NaN;
}

export function polynomial(
  order: number,
  p: number[],
  s: number,
  x: number,
) {
  let y = order < 0 ? 0 : coefficient(p, s++);
  while (--order >= 0) {
    y = y * x + coefficient(p, s++);
  }
  return y;
}

export function roundAngle(x: number) {
  // Round tiny angles onto a coarser grid to avoid near-singular cases.
  // Preserve signed zero for direction at meridians and poles.
  const z = 1 / 16;
  const y = Math.abs(x);
  // The compiler mustn't "simplify" z - (z - y) to y
  return copySign(y < z ? z - (z - y) : y, x);
}

export function remainder(x: number, y: number) {
  x %= y;
  if (x < -y / 2) {
    return x + y;
  }
  return x < y / 2 ? x : x - y;
}

export function normalizeAngle(x: number) {
  // Place angle in [-180, 180].
  const y = remainder(x, 360);
  return Math.abs(y) === 180 ? copySign(180, x) : y;
}

export function validLatitude(x: number) {
  // Replace angle with NaN if outside [-90, 90].
  return Math.abs(x) > 90 ? NaN : x;
}

export function angleDifference(x: number, y: number) {
  // Compute y - x and reduce to [-180,180] accurately.
  const r = sum(remainder(-x, 360), remainder(y, 360));
  let { s: d, t: e } = sum(remainder(r.s, 360), r.t);
  // Fix the sign if d = -180, 0, 180.
  if (d === 0 || Math.abs(d) === 180)
  // If e === 0, take sign from y - x
  // else (e !== 0, implies d = +/-180), d and e must have opposite signs
  {
    d = copySign(d, e === 0 ? y - x : -e);
  }
  return { d: d, e: e };
}

export function sinCosDegrees(x: number) {
  return sinCos(x, undefined);
}

export function sinCosCorrected(x: number, correction: number) {
  return sinCos(x, correction);
}

function sinCos(x: number, correction: number | undefined) {
  // Reduce to [-45, 45] in degrees before converting to radians.
  const normalized = x % 360;
  const quadrant = Math.round(normalized / 90);
  const reduced = normalized - 90 * quadrant;
  const angle =
    correction === undefined ? reduced : roundAngle(reduced + correction);
  const radians = angle * degree;
  let s = Math.sin(radians);
  let c = Math.cos(radians);
  if (Math.abs(angle) === 45) {
    c = Math.sqrt(0.5);
    s = copySign(c, radians);
  } else if (Math.abs(angle) === 30) {
    c = Math.sqrt(0.75);
    s = copySign(0.5, radians);
  }

  switch (quadrant & 3) {
    case 1:
      [s, c] = [c, -s];
      break;
    case 2:
      [s, c] = [-s, -c];
      break;
    case 3:
      [s, c] = [-c, s];
      break;
  }
  if (s === 0) {
    s = copySign(s, correction === undefined ? x : x + correction);
  }
  return { s, c: c + 0 };
}

export function atan2Degrees(y: number, x: number) {
  // In order to minimize round-off errors, this function rearranges the
  // arguments so that result of atan2 is in the range [-pi/4, pi/4] before
  // converting it to degrees and mapping the result to the correct
  // quadrant.
  let q = 0;
  if (Math.abs(y) > Math.abs(x)) {
    [y, x] = [x, y];
    q = 2;
  } // swap(x, y)
  if (copySign(1, x) < 0) {
    x = -x;
    ++q;
  }
  // here x >= 0 and x >= abs(y), so angle is in [-pi/4, pi/4]
  const ang = Math.atan2(y, x) / degree;
  switch (q) {
    case 1:
      return copySign(180, y) - ang;
    case 2:
      return 90 - ang;
    case 3:
      return -90 + ang;
    default:
      return ang;
  }
}
