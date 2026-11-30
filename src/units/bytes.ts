export const bytesPerKibibyte = 1024;
export const bytesPerMebibyte = bytesPerKibibyte ** 2;
export const bytesPerGibibyte = bytesPerMebibyte * bytesPerKibibyte;

export const bytesPerKibibyteBigInt = BigInt(bytesPerKibibyte);
export const bytesPerMebibyteBigInt = BigInt(bytesPerMebibyte);
export const bytesPerGibibyteBigInt = BigInt(bytesPerGibibyte);
