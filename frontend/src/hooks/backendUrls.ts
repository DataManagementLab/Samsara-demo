const defaultProtocol = window.location.protocol === 'https:' ? 'wss' : 'ws';
const defaultHttpProtocol = window.location.protocol === 'https:' ? 'https' : 'http';
// Ports can be supplied from parent-level env files (vite envDir is set to '..').
const defaultServerPort = import.meta.env.SERVER_PORT || '6981';
const defaultServerHost = `${defaultProtocol}://${window.location.hostname}:${defaultServerPort}`;
const defaultServerHttpHost = `${defaultHttpProtocol}://${window.location.hostname}:${defaultServerPort}`;

const trimTrailingSlash = (value: string) => value.replace(/\/+$/, '');

// Explicit URL vars win; otherwise fallback to host/protocol-derived defaults.
export const serverWsBase = trimTrailingSlash(
  import.meta.env.SERVER_WS_URL || defaultServerHost,
);

export const serverHttpBase = trimTrailingSlash(
  import.meta.env.SERVER_HTTP_URL || defaultServerHttpHost,
);

export const queueWsBase = trimTrailingSlash(
  import.meta.env.QUEUE_WS_URL || serverWsBase,
);

export const wsUrl = (base: string, path: string) => `${base}${path}`;

export const httpUrl = (base: string, path: string) => `${base}${path}`;