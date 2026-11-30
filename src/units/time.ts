export const millisecondsPerSecond = 1_000;
export const millisecondsPerSecondBigInt = BigInt(millisecondsPerSecond);
export const millisecondsPerMinute = millisecondsPerSecond * 60;
export const millisecondsPerHour = millisecondsPerMinute * 60;
export const millisecondsPerDay = millisecondsPerHour * 24;
export const millisecondsPerMinuteBigInt = BigInt(millisecondsPerMinute);
export const millisecondsPerDayBigInt = BigInt(millisecondsPerDay);

export const microsecondsPerMillisecond = BigInt(millisecondsPerSecond);
export const nanosecondsPerMicrosecond = BigInt(millisecondsPerSecond);
export const nanosecondsPerMillisecond =
  microsecondsPerMillisecond * nanosecondsPerMicrosecond;
export const microsecondsPerSecond =
  millisecondsPerSecondBigInt * microsecondsPerMillisecond;
export const nanosecondsPerSecond =
  millisecondsPerSecondBigInt * nanosecondsPerMillisecond;

export const secondsPerMinute = 60n;
export const minutesPerHour = 60n;
export const hoursPerDay = 24n;
export const secondsPerHour = secondsPerMinute * minutesPerHour;
export const secondsPerDay = secondsPerHour * hoursPerDay;
export const nanosecondsPerMinute = secondsPerMinute * nanosecondsPerSecond;
export const microsecondsPerHour = secondsPerHour * microsecondsPerSecond;
export const nanosecondsPerHour = secondsPerHour * nanosecondsPerSecond;
export const microsecondsPerDay = secondsPerDay * microsecondsPerSecond;
export const nanosecondsPerDay = secondsPerDay * nanosecondsPerSecond;

export const microsecondPrecisionDigits = 6;
export const nanosecondPrecisionDigits = 9;
