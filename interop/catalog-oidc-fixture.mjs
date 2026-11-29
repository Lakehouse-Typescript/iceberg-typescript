import { generateKeyPairSync, sign } from 'node:crypto';
import { once } from 'node:events';
import { createServer } from 'node:http';

const clientId = 'lakekeeper-fixture';
const clientSecret = 'lakekeeper-fixture-secret';
const audience = 'lakekeeper';
const kid = 'fixture-key';

function encoded(value) {
  return Buffer.from(JSON.stringify(value)).toString('base64url');
}

export async function startCatalogIssuer(cleanup) {
  const { publicKey, privateKey } = generateKeyPairSync('rsa', {
    modulusLength: 2048,
  });
  let grants = 0;
  let issuer;
  const server = createServer(async (request, response) => {
    const json = (status, body) => {
      response.writeHead(status, { 'Content-Type': 'application/json' });
      response.end(JSON.stringify(body));
    };
    if (request.url === '/.well-known/openid-configuration') {
      return json(200, {
        issuer,
        jwks_uri: issuer + '/jwks',
        token_endpoint: issuer + '/token',
      });
    }
    if (request.url === '/jwks') {
      return json(200, {
        keys: [{ ...publicKey.export({ format: 'jwk' }), kid, alg: 'RS256' }],
      });
    }
    if (request.url !== '/token' || request.method !== 'POST') {
      return json(404, {});
    }
    const basic = Buffer.from(clientId + ':' + clientSecret).toString('base64');
    if (request.headers.authorization !== 'Basic ' + basic) {
      return json(401, { error: 'invalid_client' });
    }
    const chunks = [];
    for await (const chunk of request) {
      chunks.push(chunk);
    }
    const form = new URLSearchParams(Buffer.concat(chunks).toString());
    if (form.get('grant_type') !== 'client_credentials') {
      return json(400, { error: 'unsupported_grant_type' });
    }
    grants++;
    return json(200, {
      access_token: token(),
      token_type: 'Bearer',
      expires_in: 300,
    });
  }).listen(0, '127.0.0.1');
  await once(server, 'listening');
  issuer = 'http://127.0.0.1:' + server.address().port;
  cleanup.push(() => new Promise((resolve) => server.close(resolve)));

  function token() {
    const issued = Math.floor(Date.now() / 1_000);
    const claims = encoded({
      iss: issuer,
      aud: audience,
      sub: clientId,
      iat: issued,
      exp: issued + 300,
      name: 'Lakekeeper fixture',
    });
    const unsigned = encoded({ alg: 'RS256', kid, typ: 'JWT' }) + '.' + claims;
    const signature = sign('RSA-SHA256', Buffer.from(unsigned), privateKey);
    return unsigned + '.' + signature.toString('base64url');
  }

  return {
    issuer,
    audience,
    token,
    grants: () => grants,
    oauth2: { tokenUrl: issuer + '/token', clientId, clientSecret },
  };
}
