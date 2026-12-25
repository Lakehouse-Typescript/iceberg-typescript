# Test Iceberg with Arrow

The lockfile uses the [Arrow 0.1.0 release build](https://github.com/Lakehouse-Typescript/arrow-typescript/tree/88e90cec101e605f7eadb021f82fae236c160f7e).
The archive has the same bytes as the npm release candidate. Both the
development dependency and the optional peer accept `arrow-typescript >=0.1.0`.

Run `npm ci` and `npm run test:package` to check the public APIs in an
isolated application. The package test covers record batches, Arrow IPC
streams and CLI output, including 64-bit integers.
