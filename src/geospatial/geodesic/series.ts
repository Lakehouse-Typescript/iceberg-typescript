// Adapted from GeographicLib by Charles Karney. See THIRD_PARTY_NOTICES.

import { coefficient, polynomial, square } from './math.js';

export const order = 6;
const c3Count = (order * (order - 1)) / 2;
const c4Count = (order * (order + 1)) / 2;
export const tiny = Math.sqrt(Number.MIN_VALUE / Number.EPSILON);
export const equatorialRadius = 6378137;
export const flattening = 1 / 298.257223563;
export const axisRatio = 1 - flattening;
export const eccentricitySquared = flattening * (2 - flattening);
export const secondEccentricitySquared =
  eccentricitySquared / square(axisRatio);
const thirdFlattening = flattening / (2 - flattening);
const eccentricity = Math.sqrt(eccentricitySquared);
export const authalicRadiusSquared =
  (equatorialRadius ** 2 / 2) *
  (1 +
    ((1 - eccentricitySquared) * Math.atanh(eccentricity)) / eccentricity);

const a3Coefficients = new Array<number>(order);
const c3Coefficients = new Array<number>(c3Count);
const c4Coefficients = new Array<number>(c4Count);

// prettier-ignore
const a1Coefficients = [
  // (1-eps)*A1-1, polynomial in eps2 of order 3
  +1, 4, 64, 0, 256
];

// prettier-ignore
const c1Coefficients = [
  // C1[1]/eps^1, polynomial in eps2 of order 2
  -1, 6, -16, 32,
  // C1[2]/eps^2, polynomial in eps2 of order 2
  -9, 64, -128, 2048,
  // C1[3]/eps^3, polynomial in eps2 of order 1
  +9, -16, 768,
  // C1[4]/eps^4, polynomial in eps2 of order 1
  +3, -5, 512,
  // C1[5]/eps^5, polynomial in eps2 of order 0
  -7, 1280,
  // C1[6]/eps^6, polynomial in eps2 of order 0
  -7, 2048
];

// prettier-ignore
const a2Coefficients = [
  // (eps+1)*A2-1, polynomial in eps2 of order 3
  -11, -28, -192, 0, 256
];

// prettier-ignore
const c2Coefficients = [
  // C2[1]/eps^1, polynomial in eps2 of order 2
  +1, 2, 16, 32,
  // C2[2]/eps^2, polynomial in eps2 of order 2
  +35, 64, 384, 2048,
  // C2[3]/eps^3, polynomial in eps2 of order 1
  +15, 80, 768,
  // C2[4]/eps^4, polynomial in eps2 of order 1
  +7, 35, 512,
  // C2[5]/eps^5, polynomial in eps2 of order 0
  +63, 1280,
  // C2[6]/eps^6, polynomial in eps2 of order 0
  +77, 2048
];

// prettier-ignore
const a3Source = [
  // A3, coeff of eps^5, polynomial in n of order 0
  -3, 128,
  // A3, coeff of eps^4, polynomial in n of order 1
  -2, -3, 64,
  // A3, coeff of eps^3, polynomial in n of order 2
  -1, -3, -1, 16,
  // A3, coeff of eps^2, polynomial in n of order 2
  +3, -1, -2, 8,
  // A3, coeff of eps^1, polynomial in n of order 1
  +1, -1, 2,
  // A3, coeff of eps^0, polynomial in n of order 0
  +1, 1
];

// prettier-ignore
const c3Source = [
  // C3[1], coeff of eps^5, polynomial in n of order 0
  +3, 128,
  // C3[1], coeff of eps^4, polynomial in n of order 1
  +2, 5, 128,
  // C3[1], coeff of eps^3, polynomial in n of order 2
  -1, 3, 3, 64,
  // C3[1], coeff of eps^2, polynomial in n of order 2
  -1, 0, 1, 8,
  // C3[1], coeff of eps^1, polynomial in n of order 1
  -1, 1, 4,
  // C3[2], coeff of eps^5, polynomial in n of order 0
  +5, 256,
  // C3[2], coeff of eps^4, polynomial in n of order 1
  +1, 3, 128,
  // C3[2], coeff of eps^3, polynomial in n of order 2
  -3, -2, 3, 64,
  // C3[2], coeff of eps^2, polynomial in n of order 2
  +1, -3, 2, 32,
  // C3[3], coeff of eps^5, polynomial in n of order 0
  +7, 512,
  // C3[3], coeff of eps^4, polynomial in n of order 1
  -10, 9, 384,
  // C3[3], coeff of eps^3, polynomial in n of order 2
  +5, -9, 5, 192,
  // C3[4], coeff of eps^5, polynomial in n of order 0
  +7, 512,
  // C3[4], coeff of eps^4, polynomial in n of order 1
  -14, 7, 512,
  // C3[5], coeff of eps^5, polynomial in n of order 0
  +21, 2560
];

// prettier-ignore
const c4Source = [
  // C4[0], coeff of eps^5, polynomial in n of order 0
  +97, 15015,
  // C4[0], coeff of eps^4, polynomial in n of order 1
  +1088, 156, 45045,
  // C4[0], coeff of eps^3, polynomial in n of order 2
  -224, -4784, 1573, 45045,
  // C4[0], coeff of eps^2, polynomial in n of order 3
  -10656, 14144, -4576, -858, 45045,
  // C4[0], coeff of eps^1, polynomial in n of order 4
  +64, 624, -4576, 6864, -3003, 15015,
  // C4[0], coeff of eps^0, polynomial in n of order 5
  +100, 208, 572, 3432, -12012, 30030, 45045,
  // C4[1], coeff of eps^5, polynomial in n of order 0
  +1, 9009,
  // C4[1], coeff of eps^4, polynomial in n of order 1
  -2944, 468, 135135,
  // C4[1], coeff of eps^3, polynomial in n of order 2
  +5792, 1040, -1287, 135135,
  // C4[1], coeff of eps^2, polynomial in n of order 3
  +5952, -11648, 9152, -2574, 135135,
  // C4[1], coeff of eps^1, polynomial in n of order 4
  -64, -624, 4576, -6864, 3003, 135135,
  // C4[2], coeff of eps^5, polynomial in n of order 0
  +8, 10725,
  // C4[2], coeff of eps^4, polynomial in n of order 1
  +1856, -936, 225225,
  // C4[2], coeff of eps^3, polynomial in n of order 2
  -8448, 4992, -1144, 225225,
  // C4[2], coeff of eps^2, polynomial in n of order 3
  -1440, 4160, -4576, 1716, 225225,
  // C4[3], coeff of eps^5, polynomial in n of order 0
  -136, 63063,
  // C4[3], coeff of eps^4, polynomial in n of order 1
  +1024, -208, 105105,
  // C4[3], coeff of eps^3, polynomial in n of order 2
  +3584, -3328, 1144, 315315,
  // C4[4], coeff of eps^5, polynomial in n of order 0
  -128, 135135,
  // C4[4], coeff of eps^4, polynomial in n of order 1
  -2560, 832, 405405,
  // C4[5], coeff of eps^5, polynomial in n of order 0
  +128, 99099
];

export function sinCosSeries(
  sinp: boolean,
  sinx: number,
  cosx: number,
  c: number[],
) {
  // Evaluate
  // y = sinp ? sum(c[i] * sin( 2*i    * x), i, 1, n) :
  //            sum(c[i] * cos((2*i+1) * x), i, 0, n-1)
  // using Clenshaw summation.  N.B. c[0] is unused for sin series
  // Approx operation count = (n + 5) mult and (2 * n + 2) add
  const ar = 2 * (cosx - sinx) * (cosx + sinx); // 2 * cos(2 * x)
  let k = c.length, // Point to one beyond last element
    n = k - (sinp ? 1 : 0),
    y0 = n & 1 ? coefficient(c, --k) : 0,
    y1 = 0; // accumulators for sum
  // Now n is even
  n = Math.floor(n / 2);
  while (n--) {
    // Unroll loop x 2, so accumulators return to their original role
    y1 = ar * y0 - y1 + coefficient(c, --k);
    y0 = ar * y1 - y0 + coefficient(c, --k);
  }
  return sinp
    ? 2 * sinx * cosx * y0 // sin(2 * x) * y0
    : cosx * (y0 - y1); // cos(x) * (y0 - y1)
}

export function a1MinusOne(eps: number) {
  const p = Math.floor(order / 2),
    t =
      polynomial(p, a1Coefficients, 0, square(eps)) /
      coefficient(a1Coefficients, p + 1);
  return (t + eps) / (1 - eps);
}

export function a2MinusOne(eps: number) {
  const p = Math.floor(order / 2),
    t =
      polynomial(p, a2Coefficients, 0, square(eps)) /
      coefficient(a2Coefficients, p + 1);
  return (t - eps) / (1 + eps);
}

export function fillC1(eps: number, c: number[]) {
  const eps2 = square(eps);
  let d = eps,
    o = 0,
    l: number,
    p: number;
  for (l = 1; l <= order; ++l) {
    // l is index of C1[l]
    p = Math.floor((order - l) / 2); // order of polynomial in eps^2
    c[l] =
      (d * polynomial(p, c1Coefficients, o, eps2)) /
      coefficient(c1Coefficients, o + p + 1);
    o += p + 2;
    d *= eps;
  }
}

export function fillC2(eps: number, c: number[]) {
  const eps2 = square(eps);
  let d = eps,
    o = 0,
    l: number,
    p: number;
  for (l = 1; l <= order; ++l) {
    // l is index of C2[l]
    p = Math.floor((order - l) / 2); // order of polynomial in eps^2
    c[l] =
      (d * polynomial(p, c2Coefficients, o, eps2)) /
      coefficient(c2Coefficients, o + p + 1);
    o += p + 2;
    d *= eps;
  }
}

function fillA3Coefficients() {
  let o = 0,
    k = 0,
    j: number,
    p: number;
  for (j = order - 1; j >= 0; --j) {
    // coeff of eps^j
    p = Math.min(order - j - 1, j); // order of polynomial in n
    a3Coefficients[k++] =
      polynomial(p, a3Source, o, thirdFlattening) /
      coefficient(a3Source, o + p + 1);
    o += p + 2;
  }
}

function fillC3Coefficients() {
  let o = 0,
    k = 0,
    l: number,
    j: number,
    p: number;
  for (l = 1; l < order; ++l) {
    // l is index of C3[l]
    for (j = order - 1; j >= l; --j) {
      // coeff of eps^j
      p = Math.min(order - j - 1, j); // order of polynomial in n
      c3Coefficients[k++] =
        polynomial(p, c3Source, o, thirdFlattening) /
        coefficient(c3Source, o + p + 1);
      o += p + 2;
    }
  }
}

function fillC4Coefficients() {
  let o = 0,
    k = 0,
    l: number,
    j: number,
    p: number;
  for (l = 0; l < order; ++l) {
    // l is index of C4[l]
    for (j = order - 1; j >= l; --j) {
      // coeff of eps^j
      p = order - j - 1; // order of polynomial in n
      c4Coefficients[k++] =
        polynomial(p, c4Source, o, thirdFlattening) /
        coefficient(c4Source, o + p + 1);
      o += p + 2;
    }
  }
}

export function a3(eps: number) {
  // Evaluate A3
  return polynomial(order - 1, a3Coefficients, 0, eps);
}

export function fillC3(eps: number, c: number[]) {
  // Evaluate C3 coeffs
  // The sine series starts at index 1.
  let mult = 1,
    o = 0,
    l: number,
    p: number;
  for (l = 1; l < order; ++l) {
    // l is index of C3[l]
    p = order - l - 1; // order of polynomial in eps
    mult *= eps;
    c[l] = mult * polynomial(p, c3Coefficients, o, eps);
    o += p + 1;
  }
}

export function fillC4(eps: number, c: number[]) {
  // Evaluate C4 coeffs
  // The cosine series starts at index 0.
  let mult = 1,
    o = 0,
    l: number,
    p: number;
  for (l = 0; l < order; ++l) {
    // l is index of C4[l]
    p = order - l - 1; // order of polynomial in eps
    c[l] = mult * polynomial(p, c4Coefficients, o, eps);
    o += p + 1;
    mult *= eps;
  }
}

fillA3Coefficients();
fillC3Coefficients();
fillC4Coefficients();
