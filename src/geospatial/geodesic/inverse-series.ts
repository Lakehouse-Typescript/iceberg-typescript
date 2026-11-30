// Adapted from GeographicLib by Charles Karney. See THIRD_PARTY_NOTICES.

import { coefficient, hypot, square } from './math.js';
import {
  a1MinusOne,
  a2MinusOne,
  a3,
  axisRatio,
  fillC1,
  fillC2,
  fillC3,
  flattening,
  order,
  secondEccentricitySquared,
  sinCosSeries,
  tiny,
} from './series.js';

const thirdFlattening = flattening / (2 - flattening);
const tolerance = Math.sqrt(Number.EPSILON);
const tol1 = 200 * Number.EPSILON;
const xThresholdToleranceFactor = 1_000;
const xthresh = xThresholdToleranceFactor * tolerance;
const shortLineTolerance =
  (0.1 * tolerance) /
  Math.sqrt((Math.max(0.001, flattening) * (1 - flattening / 2)) / 2);

function astroid(x: number, y: number) {
  // Solve k^4+2*k^3-(x^2+y^2-1)*k^2-2*y^2*k-y^2 = 0 for positive
  // root k.  This solution is adapted from Geocentric::Reverse.
  const p = square(x);
  const q = square(y);
  const r = (p + q - 1) / 6;
  let k: number, u: number;
  if (!(q === 0 && r <= 0)) {
    // Avoid possible division by zero when r = 0 by multiplying
    // equations for s and t by r^3 and r, resp.
    const scaled = (p * q) / 4; // scaled = r^3 * s
    const r2 = square(r);
    const r3 = r * r2;
    // The discriminant of the quadratic equation for cube.  This is
    // zero on the evolute curve p^(1/3)+q^(1/3) = 1
    const disc = scaled * (scaled + 2 * r3);
    u = r;
    if (disc >= 0) {
      let cube = scaled + r3;
      // Pick the sign on the sqrt to maximize abs(cube).  This
      // minimizes loss of precision due to cancellation.  The
      // result is unchanged because of the way the root is used
      // in definition of u.
      cube += cube < 0 ? -Math.sqrt(disc) : Math.sqrt(disc); // cube = (r * t)^3
      // N.B. cbrt always returns the real root.  cbrt(-8) = -2.
      const root = Math.cbrt(cube); // root = r * t
      // root can be zero; but then r2 / root -> 0.
      u += root + (root !== 0 ? r2 / root : 0);
    } else {
      // The discriminant is negative, but the resulting u is real.
      const angle = Math.atan2(Math.sqrt(-disc), -(scaled + r3));
      // There are three possible cube roots.  We choose the
      // root which avoids cancellation.  Note that disc < 0
      // implies that r < 0.
      u += 2 * r * Math.cos(angle / 3);
    }
    const v = Math.sqrt(square(u) + q); // guaranteed positive
    // Avoid loss of accuracy when u < 0.
    const uv = u < 0 ? q / (v - u) : u + v; // u+v, guaranteed positive
    const w = (uv - q) / (2 * v); // positive?
    // Rearrange expression for k to avoid loss of accuracy due to
    // subtraction.  Division by 0 not possible because uv > 0, w >= 0.
    k = uv / (Math.sqrt(uv + square(w)) + w); // guaranteed positive
  } else {
    // q === 0 && r <= 0
    // y = 0 with |x| <= 1.  Handle this case directly.
    // for y small, positive root is k = abs(y)/sqrt(1-x^2)
    k = 0;
  }
  return k;
}

export function lengths(
  eps: number,
  sig12: number,
  ssig1: number,
  csig1: number,
  dn1: number,
  ssig2: number,
  csig2: number,
  dn2: number,
  includeDistance: boolean,
  c1: number[],
  c2: number[],
) {
  const a1m1 = a1MinusOne(eps);
  const a2m1 = a2MinusOne(eps);
  const a1 = 1 + a1m1;
  const a2 = 1 + a2m1;
  fillC1(eps, c1);
  fillC2(eps, c2);
  let distance = NaN;
  let correction: number;
  if (includeDistance) {
    const b1 = seriesDelta(ssig1, csig1, ssig2, csig2, c1);
    const b2 = seriesDelta(ssig1, csig1, ssig2, csig2, c2);
    distance = a1 * (sig12 + b1);
    correction = a1 * b1 - a2 * b2;
  } else {
    for (let i = 1; i <= order; i++) {
      c2[i] = a1 * coefficient(c1, i) - a2 * coefficient(c2, i);
    }
    correction = seriesDelta(ssig1, csig1, ssig2, csig2, c2);
  }
  const j12 = (a1m1 - a2m1) * sig12 + correction;
  // Keep the products grouped for cancellation at coincident points.
  const reducedLength =
    dn2 * (csig1 * ssig2) - dn1 * (ssig1 * csig2) - csig1 * csig2 * j12;
  return { distance, reducedLength };
}

function seriesDelta(
  ssig1: number,
  csig1: number,
  ssig2: number,
  csig2: number,
  c: number[],
) {
  return (
    sinCosSeries(true, ssig2, csig2, c) - sinCosSeries(true, ssig1, csig1, c)
  );
}

export function inverseStart(
  sbet1: number,
  cbet1: number,
  sbet2: number,
  cbet2: number,
  lam12: number,
  slam12: number,
  clam12: number,
) {
  // Return a starting point for Newton's method in salp1 and calp1
  // (function value is -1).  If Newton's method doesn't need to be
  // used, return also salp2 and calp2 and function value is sig12.
  // salp2, calp2 only updated if return val >= 0.
  const vals = {
    sig12: -1,
    salp1: NaN,
    calp1: NaN,
    salp2: NaN,
    calp2: NaN,
    dnm: NaN,
  };
  const sbet12 = sbet2 * cbet1 - cbet2 * sbet1;
  const cbet12 = cbet2 * cbet1 + sbet2 * sbet1;
  const sbet12a = sbet2 * cbet1 + cbet2 * sbet1;
  const shortline = cbet12 >= 0 && sbet12 < 0.5 && cbet2 * lam12 < 0.5;
  let somg12: number, comg12: number;
  if (shortline) {
    let sbetm2 = square(sbet1 + sbet2);
    // sin((bet1+bet2)/2)^2
    // =  (sbet1 + sbet2)^2 / ((sbet1 + sbet2)^2 + (cbet1 + cbet2)^2)
    sbetm2 /= sbetm2 + square(cbet1 + cbet2);
    vals.dnm = Math.sqrt(1 + secondEccentricitySquared * sbetm2);
    const omg12 = lam12 / (axisRatio * vals.dnm);
    somg12 = Math.sin(omg12);
    comg12 = Math.cos(omg12);
  } else {
    somg12 = slam12;
    comg12 = clam12;
  }

  vals.salp1 = cbet2 * somg12;
  vals.calp1 =
    comg12 >= 0
      ? sbet12 + (cbet2 * sbet1 * square(somg12)) / (1 + comg12)
      : sbet12a - (cbet2 * sbet1 * square(somg12)) / (1 - comg12);

  const ssig12 = hypot(vals.salp1, vals.calp1);
  const csig12 = sbet1 * sbet2 + cbet1 * cbet2 * comg12;
  if (shortline && ssig12 < shortLineTolerance) {
    // really short lines
    vals.salp2 = cbet1 * somg12;
    vals.calp2 =
      sbet12 -
      cbet1 *
        sbet2 *
        (comg12 >= 0 ? square(somg12) / (1 + comg12) : 1 - comg12);
    // norm(vals.salp2, vals.calp2);
    const t = hypot(vals.salp2, vals.calp2);
    vals.salp2 /= t;
    vals.calp2 /= t;
    // Set return value
    vals.sig12 = Math.atan2(ssig12, csig12);
  } else if (
    csig12 >= 0 ||
    ssig12 >= 6 * thirdFlattening * Math.PI * square(cbet1)
  ) {
    // Nothing to do, zeroth order spherical approximation is OK
  } else {
    // Scale lam12 and bet2 to x, y coordinate system where antipodal
    // point is at origin and singular point is at y = 0, x = -1.
    const lam12x = Math.atan2(-slam12, -clam12);
    const k2 = square(sbet1) * secondEccentricitySquared;
    const eps = k2 / (2 * (1 + Math.sqrt(1 + k2)) + k2);
    const lamscale = flattening * cbet1 * a3(eps) * Math.PI;
    const betscale = lamscale * cbet1;
    const x = lam12x / lamscale;
    const y = sbet12a / betscale;

    if (y > -tol1 && x > -1 - xthresh) {
      vals.salp1 = Math.min(1, -x);
      vals.calp1 = -Math.sqrt(1 - square(vals.salp1));
    } else {
      // Estimate the starting azimuth from the auxiliary longitude.
      const k = astroid(x, y);
      const omg12a = lamscale * ((-x * k) / (1 + k));
      somg12 = Math.sin(omg12a);
      comg12 = -Math.cos(omg12a);
      // Update spherical estimate of alp1 using omg12 instead of
      // lam12
      vals.salp1 = cbet2 * somg12;
      vals.calp1 = sbet12a - (cbet2 * sbet1 * square(somg12)) / (1 - comg12);
    }
  }
  // Sanity check on starting guess.  Backwards check allows NaN through.
  // jshint -W018
  if (!(vals.salp1 <= 0)) {
    // norm(vals.salp1, vals.calp1);
    const t = hypot(vals.salp1, vals.calp1);
    vals.salp1 /= t;
    vals.calp1 /= t;
  } else {
    vals.salp1 = 1;
    vals.calp1 = 0;
  }
  return vals;
}

export function longitudeDelta(
  sbet1: number,
  cbet1: number,
  dn1: number,
  sbet2: number,
  cbet2: number,
  dn2: number,
  salp1: number,
  calp1: number,
  slam120: number,
  clam120: number,
  diffp: boolean,
  c1: number[],
  c2: number[],
  c3: number[],
) {
  const vals = {
    ssig1: NaN,
    csig1: NaN,
    ssig2: NaN,
    csig2: NaN,
    salp2: NaN,
    calp2: NaN,
    sig12: NaN,
    eps: NaN,
    domg12: NaN,
    lam12: NaN,
    dlam12: NaN,
  };
  let t: number;
  if (sbet1 === 0 && calp1 === 0)
  // Break degeneracy of equatorial line.  This case has already been
  // handled.
  {
    calp1 = -tiny;
  }

  // sin(alp1) * cos(bet1) = sin(alp0)
  const salp0 = salp1 * cbet1;
  const calp0 = hypot(calp1, salp1 * sbet1); // calp0 > 0

  // tan(bet1) = tan(sig1) * cos(alp1)
  // tan(omg1) = sin(alp0) * tan(sig1) = tan(omg1)=tan(alp1)*sin(bet1)
  vals.ssig1 = sbet1;
  const somg1 = salp0 * sbet1;
  const comg1 = calp1 * cbet1;
  vals.csig1 = comg1;
  // norm(vals.ssig1, vals.csig1);
  t = hypot(vals.ssig1, vals.csig1);
  vals.ssig1 /= t;
  vals.csig1 /= t;
  // norm(somg1, comg1); -- don't need to normalize!

  // Enforce symmetries in the case abs(bet2) = -bet1.  Need to be careful
  // about this case, since this can yield singularities in the Newton
  // iteration.
  // sin(alp2) * cos(bet2) = sin(alp0)
  vals.salp2 = cbet2 !== cbet1 ? salp0 / cbet2 : salp1;
  // calp2 = sqrt(1 - sq(salp2))
  //       = sqrt(sq(calp0) - sq(sbet2)) / cbet2
  // and subst for calp0 and rearrange to give (choose positive sqrt
  // to give alp2 in [0, pi/2]).
  const betaDifference =
    cbet1 < -sbet1
      ? (cbet2 - cbet1) * (cbet1 + cbet2)
      : (sbet1 - sbet2) * (sbet1 + sbet2);
  vals.calp2 =
    cbet2 !== cbet1 || Math.abs(sbet2) !== -sbet1
      ? Math.sqrt(square(calp1 * cbet1) + betaDifference) / cbet2
      : Math.abs(calp1);
  // tan(bet2) = tan(sig2) * cos(alp2)
  // tan(omg2) = sin(alp0) * tan(sig2).
  vals.ssig2 = sbet2;
  const somg2 = salp0 * sbet2;
  const comg2 = vals.calp2 * cbet2;
  vals.csig2 = comg2;
  // norm(vals.ssig2, vals.csig2);
  t = hypot(vals.ssig2, vals.csig2);
  vals.ssig2 /= t;
  vals.csig2 /= t;
  // norm(somg2, comg2); -- don't need to normalize!

  // sig12 = sig2 - sig1, limit to [0, pi]
  vals.sig12 = Math.atan2(
    Math.max(0, vals.csig1 * vals.ssig2 - vals.ssig1 * vals.csig2),
    vals.csig1 * vals.csig2 + vals.ssig1 * vals.ssig2,
  );

  // omg12 = omg2 - omg1, limit to [0, pi]
  const somg12 = Math.max(0, comg1 * somg2 - somg1 * comg2);
  const comg12 = comg1 * comg2 + somg1 * somg2;
  // eta = omg12 - lam120
  const eta = Math.atan2(
    somg12 * clam120 - comg12 * slam120,
    comg12 * clam120 + somg12 * slam120,
  );
  const k2 = square(calp0) * secondEccentricitySquared;
  vals.eps = k2 / (2 * (1 + Math.sqrt(1 + k2)) + k2);
  fillC3(vals.eps, c3);
  const b312 =
    sinCosSeries(true, vals.ssig2, vals.csig2, c3) -
    sinCosSeries(true, vals.ssig1, vals.csig1, c3);
  vals.domg12 = -flattening * a3(vals.eps) * salp0 * (vals.sig12 + b312);
  vals.lam12 = eta + vals.domg12;
  if (diffp) {
    if (vals.calp2 === 0) {
      vals.dlam12 = (-2 * axisRatio * dn1) / sbet1;
    } else {
      const nvals = lengths(
        vals.eps,
        vals.sig12,
        vals.ssig1,
        vals.csig1,
        dn1,
        vals.ssig2,
        vals.csig2,
        dn2,
        false,
        c1,
        c2,
      );
      vals.dlam12 = nvals.reducedLength;
      vals.dlam12 *= axisRatio / (vals.calp2 * cbet2);
    }
  }
  return vals;
}
