# Arrow development package

The lockfile uses the tarball from `npm pack` at
[arrow-typescript 9270793][source].
It includes the Apache-2.0 license. Both development and consumer ranges start
at 0.1.0. The package tests install this same build in an isolated application.

To refresh, run `npm pack` in the Arrow checkout, copy the tarball here,
update the lockfile resolution and integrity, then run `npm ci` and
`npm run test:package`. After the npm release, the registry can supply the
same package directly.

[source]: https://github.com/Lakehouse-Typescript/arrow-typescript/tree/9270793
