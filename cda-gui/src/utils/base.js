// base.js
// Change the target in vite.config.js (e.g. with the VITE_CDA_API_ROOT var)
// to target other CDA instances. the application itself will *always*
// assume it's on the same host/path/etc.
// redirects such as these need to be handled at a higher level.
export function getBasePath() {
  const configuredRoot = "./cwms-data";
  return new URL(configuredRoot, window.location.origin).pathname.replace(/\/$/, "");
}

export function getOrigin() {
  const { origin } = window.location;
  return origin;
}

export function getPathname() {
  const { pathname } = window.location;
  return pathname;
}
