// Adapted from GeographicLib by Charles Karney. See THIRD_PARTY_NOTICES.

import { inverse } from './inverse.js';
import {
  angleDifference,
  atan2Degrees,
  copySign,
  degree,
  hypot,
  normalizeAngle,
  remainder,
  roundAngle,
  sinCosDegrees,
  square,
  sum,
  validLatitude,
} from './math.js';
import {
  a3,
  authalicRadiusSquared,
  axisRatio,
  fillC3,
  order,
  flattening,
  secondEccentricitySquared,
  sinCosSeries,
  tiny,
} from './series.js';

export { authalicRadiusSquared, flattening } from './series.js';

export function inverseAzimuths(
  lat1: number,
  lon1: number,
  lat2: number,
  lon2: number,
): readonly [number, number] {
  const { salp1, calp1, salp2, calp2 } = inverse(
    lat1,
    lon1,
    lat2,
    lon2,
    false,
  );
  return [atan2Degrees(salp1, calp1), atan2Degrees(salp2, calp2)];
}

export function inverseArc(
  lat1: number,
  lon1: number,
  lat2: number,
  lon2: number,
) {
  const { arc, salp1, calp1 } = inverse(lat1, lon1, lat2, lon2, false);
  const latitude = sinCosDegrees(roundAngle(validLatitude(lat1)));
  const reducedSine = axisRatio * latitude.s;
  const norm = hypot(reducedSine, latitude.c);
  const sbet1 = reducedSine / norm;
  const cbet1 = Math.max(tiny, latitude.c / norm);
  const salp0 = salp1 * cbet1;
  const calp0 = hypot(calp1, salp1 * sbet1);
  const somg1 = salp0 * sbet1;
  const comg1 = sbet1 !== 0 || calp1 !== 0 ? cbet1 * calp1 : 1;
  const sigmaNorm = hypot(sbet1, comg1);
  const ssig1 = sbet1 / sigmaNorm;
  const csig1 = comg1 / sigmaNorm;
  const k2 = square(calp0) * secondEccentricitySquared;
  const eps = k2 / (2 * (1 + Math.sqrt(1 + k2)) + k2);
  const c3 = new Array<number>(order);
  fillC3(eps, c3);
  const a3c = -flattening * salp0 * a3(eps);
  const b31 = sinCosSeries(true, ssig1, csig1, c3);
  const east = copySign(1, salp0);
  const sigma1 = Math.atan2(ssig1, csig1);
  const omega1 = Math.atan2(east * somg1, comg1);

  return {
    arc,
    position(arcDegrees: number) {
      const sigma = arcDegrees * degree;
      const { s, c } = sinCosDegrees(arcDegrees);
      const ssig2 = ssig1 * c + csig1 * s;
      let csig2 = csig1 * c - ssig1 * s;
      const sbet2 = calp0 * ssig2;
      let cbet2 = hypot(salp0, calp0 * csig2);
      if (cbet2 === 0) {
        cbet2 = csig2 = tiny;
      }
      const omega =
        east *
        (sigma -
          (Math.atan2(ssig2, csig2) - sigma1) +
          (Math.atan2(east * (salp0 * ssig2), csig2) - omega1));
      const lambda =
        omega + a3c * (sigma + (sinCosSeries(true, ssig2, csig2, c3) - b31));
      return {
        latitude: atan2Degrees(sbet2, axisRatio * cbet2),
        longitude: lon1 + lambda / degree,
      };
    },
  };
}

class AreaSum {
  constructor(
    public high = 0,
    public low = 0,
  ) {}

  add(value: number): void {
    const low = sum(value, this.low);
    const high = sum(low.s, this.high);
    this.high = high.s;
    this.low = high.t;
    if (this.high === 0) {
      this.high = low.t;
    } else {
      this.low += low.t;
    }
  }
}

function primeMeridianCrossing(start: number, end: number): number {
  const { d } = angleDifference(start, end);
  const lon1 = normalizeAngle(start);
  const lon2 = normalizeAngle(end);
  if (d > 0 && ((lon1 < 0 && lon2 >= 0) || (lon1 > 0 && lon2 === 0))) {
    return 1;
  }
  return d < 0 && lon1 >= 0 && lon2 < 0 ? -1 : 0;
}

type Point = readonly [longitude: number, latitude: number];

function edgeArea(from: Point, to: Point): number {
  return inverse(from[1], from[0], to[1], to[0], true).area;
}

export function signedPolygonArea() {
  const surface = 4 * Math.PI * authalicRadiusSquared;
  const total = new AreaSum();
  let first: Point | undefined;
  let last: Point | undefined;
  let crossings = 0;

  return {
    add([longitude, latitude]: Point): void {
      const point: Point = [longitude, latitude];
      if (last) {
        total.add(edgeArea(last, point));
        crossings += primeMeridianCrossing(last[0], point[0]);
      }
      first ??= point;
      last = point;
    },
    area(): number {
      if (!first || !last || first === last) {
        return 0;
      }
      const closed = new AreaSum(total.high, total.low);
      closed.add(edgeArea(last, first));
      closed.high = remainder(closed.high, surface);
      closed.add(0);
      if ((crossings + primeMeridianCrossing(last[0], first[0])) & 1) {
        closed.add(((closed.high < 0 ? 1 : -1) * surface) / 2);
      }
      closed.high = -closed.high;
      closed.low = -closed.low;
      if (closed.high > surface / 2) {
        closed.add(-surface);
      } else if (closed.high <= -surface / 2) {
        closed.add(surface);
      }
      return 0 + closed.high;
    },
  };
}
