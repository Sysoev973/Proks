// Counter-based sampling: no shared PRNG state or dependence on VU scheduling.
function sample(seed, iteration, stream) {
  let x = seed + Math.imul(iteration, 0x9e3779b9) + Math.imul(stream, 0x85ebca6b);
  // MurmurHash3 finalizer
  x = Math.imul(x ^ (x >>> 16), 0x85ebca6b);
  x = Math.imul(x ^ (x >>> 13), 0xc2b2ae35);
  return ((x ^ (x >>> 16)) >>> 0) / 4294967296;
}

export function inputPair(profile, seed, iteration, planned, books, skew, replicas, warmup) {
  const draw = (stream) => sample(seed, iteration, stream + (warmup ? 4 : 0));
  const book = (stream) => 1001 + Math.floor(books * Math.pow(draw(stream), skew));
  const random = profile === 'random' ||
    (profile === 'switch' && !warmup && 3 * iteration >= planned && 3 * iteration < 2 * planned);
  const card = book(0);
  return {
    card,
    authors: random ? book(1) : card,
    cardProxy: Math.floor(draw(2) * replicas),
    authorsProxy: Math.floor(draw(3) * replicas),
  };
}
