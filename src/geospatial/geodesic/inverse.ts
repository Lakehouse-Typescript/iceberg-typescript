// Adapted from GeographicLib by Charles Karney. See THIRD_PARTY_NOTICES.

import { inverseStart, lengths, longitudeDelta } from './inverse-series.js';
import {
  angleDifference,
  copySign,
  degree,
  hypot,
  roundAngle,
  sinCosCorrected,
  sinCosDegrees,
  square,
  validLatitude,
} from './math.js';
import {
  authalicRadiusSquared,
  axisRatio,
  eccentricitySquared,
  equatorialRadius,
  fillC4,
  flattening,
  order,
  secondEccentricitySquared,
  sinCosSeries,
  tiny,
} from './series.js';

const thirdFlattening = flattening / (2 - flattening);
const maxit1 = 20;
const maxit2 = maxit1 + 53 + 10;
const tol0 = Number.EPSILON;
const tol2 = Math.sqrt(tol0);

interface ArcSolution {
  salp1: number;
  calp1: number;
  salp2: number;
  calp2: number;
  arc: number;
  somg12: number;
  comg12: number;
}

interface ReducedLatitudes {
  sbet1: number;
  cbet1: number;
  dn1: number;
  sbet2: number;
  cbet2: number;
  dn2: number;
}

function solveArc(
  { sbet1, cbet1, dn1, sbet2, cbet2, dn2 }: ReducedLatitudes,
  lam12: number,
  slam12: number,
  clam12: number,
  area: boolean,
): ArcSolution {
  const initial = inverseStart(
    sbet1,
    cbet1,
    sbet2,
    cbet2,
    lam12,
    slam12,
    clam12,
  );
  if (initial.sig12 >= 0) {
    const omega = lam12 / (axisRatio * initial.dnm);
    return {
      ...initial,
      arc: initial.sig12 / degree,
      somg12: Math.sin(omega),
      comg12: Math.cos(omega),
    };
  }

  const c1 = new Array<number>(order + 1);
  const c2 = new Array<number>(order + 1);
  const c3 = new Array<number>(order);
  let { salp1, calp1 } = initial;
  let lowerSine = tiny;
  let lowerCosine = 1;
  let upperSine = tiny;
  let upperCosine = -1;
  let nearRoot = false;
  let tightBracket = false;

  // Solve longitude as a function of initial azimuth. Keep a bracket
  // around the root and bisect when the Newton step leaves it.
  for (let iteration = 0; ; iteration++) {
    const step = longitudeDelta(
      sbet1,
      cbet1,
      dn1,
      sbet2,
      cbet2,
      dn2,
      salp1,
      calp1,
      slam12,
      clam12,
      iteration < maxit1,
      c1,
      c2,
      c3,
    );
    const {
      lam12: error,
      dlam12: slope,
      domg12,
      salp2,
      calp2,
      sig12,
    } = step;
    if (
      tightBracket ||
      !(Math.abs(error) >= (nearRoot ? 8 : 1) * tol0) ||
      iteration === maxit2
    ) {
      const sine = area ? Math.sin(domg12) : NaN;
      const cosine = area ? Math.cos(domg12) : NaN;
      return {
        salp1,
        calp1,
        salp2,
        calp2,
        arc: sig12 / degree,
        somg12: slam12 * cosine - clam12 * sine,
        comg12: clam12 * cosine + slam12 * sine,
      };
    }

    if (
      error > 0 &&
      (iteration < maxit1 || calp1 / salp1 > upperCosine / upperSine)
    ) {
      upperSine = salp1;
      upperCosine = calp1;
    } else if (
      error < 0 &&
      (iteration < maxit1 || calp1 / salp1 < lowerCosine / lowerSine)
    ) {
      lowerSine = salp1;
      lowerCosine = calp1;
    }

    const delta = -error / slope;
    if (iteration < maxit1 && slope > 0 && Math.abs(delta) < Math.PI) {
      const sine = Math.sin(delta);
      const cosine = Math.cos(delta);
      const next = salp1 * cosine + calp1 * sine;
      if (next > 0) {
        calp1 = calp1 * cosine - salp1 * sine;
        const norm = hypot(next, calp1);
        salp1 = next / norm;
        calp1 /= norm;
        nearRoot = Math.abs(error) <= 16 * tol0;
        continue;
      }
    }

    salp1 = (lowerSine + upperSine) / 2;
    calp1 = (lowerCosine + upperCosine) / 2;
    const norm = hypot(salp1, calp1);
    salp1 /= norm;
    calp1 /= norm;
    nearRoot = false;
    tightBracket =
      Math.abs(lowerSine - salp1) + (lowerCosine - calp1) < tol0 ||
      Math.abs(salp1 - upperSine) + (calp1 - upperCosine) < tol0;
  }
}

function meridianArc(
  { sbet1, cbet1, dn1, sbet2, cbet2, dn2 }: ReducedLatitudes,
  slam12: number,
  clam12: number,
): ArcSolution | undefined {
  const csig1 = clam12 * cbet1;
  let sigma = Math.atan2(
    Math.max(0, csig1 * sbet2 - sbet1 * cbet2),
    csig1 * cbet2 + sbet1 * sbet2,
  );
  const { distance, reducedLength } = lengths(
    thirdFlattening,
    sigma,
    sbet1,
    csig1,
    dn1,
    sbet2,
    cbet2,
    dn2,
    true,
    new Array<number>(order + 1),
    new Array<number>(order + 1),
  );
  if (!(sigma < tol2 || reducedLength >= 0)) {
    return undefined;
  }
  if (
    sigma < 3 * tiny ||
    (sigma < tol0 && (distance < 0 || reducedLength < 0))
  ) {
    sigma = 0;
  }
  return {
    salp1: slam12,
    calp1: clam12,
    salp2: 0,
    calp2: 1,
    arc: sigma / degree,
    somg12: NaN,
    comg12: NaN,
  };
}

function areaUnderEdge(
  sbet1: number,
  cbet1: number,
  sbet2: number,
  cbet2: number,
  { salp1, calp1, salp2, calp2 }: ArcSolution,
  meridian: boolean,
  somg12: number,
  comg12: number,
) {
  let edgeArea: number;
  let alp12: number;
  // From Lambda12: sin(alp1) * cos(bet1) = sin(alp0)
  const salp0 = salp1 * cbet1;
  const calp0 = hypot(calp1, salp1 * sbet1); // calp0 > 0
  if (calp0 !== 0 && salp0 !== 0) {
    // From Lambda12: tan(bet) = tan(sig) * cos(alp)
    let ssig1 = sbet1;
    let csig1 = calp1 * cbet1;
    let ssig2 = sbet2;
    let csig2 = calp2 * cbet2;
    const k2 = square(calp0) * secondEccentricitySquared;
    const eps = k2 / (2 * (1 + Math.sqrt(1 + k2)) + k2);
    // Multiplier = a^2 * e^2 * cos(alpha0) * sin(alpha0).
    const a4 =
      square(equatorialRadius) * calp0 * salp0 * eccentricitySquared;
    // norm(ssig1, csig1);
    let t = hypot(ssig1, csig1);
    ssig1 /= t;
    csig1 /= t;
    // norm(ssig2, csig2);
    t = hypot(ssig2, csig2);
    ssig2 /= t;
    csig2 /= t;
    const c4a = new Array<number>(order);
    fillC4(eps, c4a);
    const b41 = sinCosSeries(false, ssig1, csig1, c4a);
    const b42 = sinCosSeries(false, ssig2, csig2, c4a);
    edgeArea = a4 * (b42 - b41);
  } else
  // Avoid problems with indeterminate sig1, sig2 on equator
  {
    edgeArea = 0;
  }
  if (
    !meridian &&
    comg12 > -0.7071 && // Long difference not too big
    sbet2 - sbet1 < 1.75
  ) {
    // Lat difference not too big
    // Use tan(Gamma/2) = tan(omg12/2)
    // * (tan(bet1/2)+tan(bet2/2))/(1+tan(bet1/2)*tan(bet2/2))
    // with tan(x/2) = sin(x)/(1+cos(x))
    const domg12 = 1 + comg12;
    const dbet1 = 1 + cbet1;
    const dbet2 = 1 + cbet2;
    alp12 =
      2 *
      Math.atan2(
        somg12 * (sbet1 * dbet2 + sbet2 * dbet1),
        domg12 * (sbet1 * sbet2 + dbet1 * dbet2),
      );
  } else {
    // alp12 = alp2 - alp1, used in atan2 so no need to normalize
    let salp12 = salp2 * calp1 - calp2 * salp1;
    let calp12 = calp2 * calp1 + salp2 * salp1;
    // The right thing appears to happen if alp1 = +/-180 and alp2 = 0, viz
    // salp12 = -0 and alp12 = -180.  However this depends on the sign
    // being attached to 0 correctly.  The following ensures the correct
    // behavior.
    if (salp12 === 0 && calp12 < 0) {
      salp12 = tiny * calp1;
      calp12 = -1;
    }
    alp12 = Math.atan2(salp12, calp12);
  }
  edgeArea += authalicRadiusSquared * alp12;
  return edgeArea;
}

function reducedLatitude(latitude: number) {
  const { s, c } = sinCosDegrees(latitude);
  const reducedSine = axisRatio * s;
  const norm = hypot(reducedSine, c);
  return { sine: reducedSine / norm, cosine: Math.max(tiny, c / norm) };
}

export function inverse(
  lat1: number,
  lon1: number,
  lat2: number,
  lon2: number,
  area: boolean,
) {
  lat1 = roundAngle(validLatitude(lat1));
  lat2 = roundAngle(validLatitude(lat2));
  const longitude = angleDifference(lon1, lon2);
  const longitudeSign = copySign(1, longitude.d);
  const lon12 = longitude.d * longitudeSign;
  const longitudeError = longitude.e * longitudeSign;
  const { s: slam12, c: clam12 } = sinCosCorrected(lon12, longitudeError);
  const lon12s = 180 - lon12 - longitudeError;

  // Reflect and order the endpoints to solve in one canonical hemisphere.
  const swap =
    Math.abs(lat1) < Math.abs(lat2) || Number.isNaN(lat2) ? -1 : 1;
  if (swap < 0) {
    [lat2, lat1] = [lat1, lat2];
  }
  const latitudeSign = copySign(1, -lat1);
  lat1 *= latitudeSign;
  lat2 *= latitudeSign;
  const { sine: sbet1, cosine: cbet1 } = reducedLatitude(lat1);
  let { sine: sbet2, cosine: cbet2 } = reducedLatitude(lat2);

  // Preserve symmetry for equal and opposite reduced latitudes.
  if (cbet1 < -sbet1) {
    if (cbet2 === cbet1) {
      sbet2 = copySign(sbet1, sbet2);
    }
  } else if (Math.abs(sbet2) === -sbet1) {
    cbet2 = cbet1;
  }

  const dn1 = Math.sqrt(1 + secondEccentricitySquared * square(sbet1));
  const dn2 = Math.sqrt(1 + secondEccentricitySquared * square(sbet2));
  const latitudes = { sbet1, cbet1, dn1, sbet2, cbet2, dn2 };
  const meridian =
    lat1 === -90 || slam12 === 0
      ? meridianArc(latitudes, slam12, clam12)
      : undefined;
  let solution = meridian;
  if (!solution && sbet1 === 0 && lon12s >= flattening * 180) {
    const omega = (lon12 * degree) / axisRatio;
    solution = {
      salp1: 1,
      calp1: 0,
      salp2: 1,
      calp2: 0,
      arc: lon12 / axisRatio,
      somg12: Math.sin(omega),
      comg12: Math.cos(omega),
    };
  }
  solution ??= solveArc(latitudes, lon12 * degree, slam12, clam12, area);

  let edgeArea = NaN;
  if (area) {
    edgeArea = areaUnderEdge(
      sbet1,
      cbet1,
      sbet2,
      cbet2,
      solution,
      meridian !== undefined,
      solution.somg12,
      solution.comg12,
    );
    edgeArea *= swap * (longitudeSign * swap) * latitudeSign;
  }

  let { salp1, calp1, salp2, calp2 } = solution;
  if (swap < 0) {
    [salp2, salp1] = [salp1, salp2];
    [calp2, calp1] = [calp1, calp2];
  }
  return {
    arc: solution.arc,
    area: 0 + edgeArea,
    salp1: salp1 * longitudeSign,
    calp1: calp1 * (swap * latitudeSign),
    salp2: salp2 * longitudeSign,
    calp2: calp2 * (swap * latitudeSign),
  };
}
