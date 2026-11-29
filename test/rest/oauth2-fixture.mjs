const catalogUrl = 'https://catalog.invalid';

const tokenUrl = 'https://issuer.invalid/token?tenant=iceberg';

const identifier = { namespace: ['test'], name: 'events' };

const fixtures = {
  tokenUrl,
  clientId: 'report client:one',
  clientSecret: 'fixture+secret:value',
};

const accessType = 'urn:ietf:params:oauth:token-type:access_token';

const exchangeGrant = 'urn:ietf:params:oauth:grant-type:token-exchange';

const json = (body, init) => Response.json(body, init);

const authenticationFailure = () =>
  json(
    { error: { type: 'NotAuthorizedException', message: 'Invalid token' } },
    {
      status: 401,
      headers: {
        'www-authenticate': 'Bearer realm="iceberg", error="invalid_token"',
      },
    },
  );

export {
  accessType,
  authenticationFailure,
  catalogUrl,
  exchangeGrant,
  fixtures,
  identifier,
  json,
  tokenUrl,
};
