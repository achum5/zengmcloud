// FACES IN AN ORDER THE CARD WORKS OUT EACH POINT ONCE (or near it): a card
// keeps the last few dozen points it has worked out (moved by his bones,
// shaded) and works one out again only when a face asks for one it no
// longer has. The men's faces came in the order they were made - each
// coarser body's (see lod.ts) all over him - so their points were worked
// out 1.6 to 1.9 times a face where 0.6 to 0.8 would do (2026-12-04): the
// bodies were most of the card's time on a phone, and it was that, not
// their pixels. Same faces, same picture, another order (Tom Forsyth's
// "Linear-Speed Vertex Cache Optimisation", 2006).

const CACHE = 32;
const LAST_FACE = 0.75;
const DECAY = 1.5;
const VALENCE_SCALE = 2;
const VALENCE_POWER = -0.5;

// (A point's score: by where it is in the cache, and how many of its
// faces are left - the fewer, the sooner it is done with.)
const BY_AT = Float64Array.from({ length: CACHE }, (_, at) =>
	at < 3 ? LAST_FACE : (1 - (at - 3) / (CACHE - 3)) ** DECAY,
);
const BY_LEFT = Float64Array.from({ length: 64 }, (_, n) =>
	n === 0 ? 0 : VALENCE_SCALE * n ** VALENCE_POWER,
);
const scoreOf = (at: number, left: number) =>
	left === 0
		? -1
		: (at >= 0 ? BY_AT[at]! : 0) +
			(left < 64 ? BY_LEFT[left]! : VALENCE_SCALE * left ** VALENCE_POWER);

// `tris`: three points a face, any numbers 0 or more. Returns the same
// faces (each's points in the same turn, so the side it faces kept) in the
// new order.
export const facesInOrder = (tris: readonly number[]): number[] => {
	const steps = facesInOrderSteps(tris);
	for (;;) {
		const r = steps.next();
		if (r.done) {
			return r.value;
		}
	}
};
// (The same a little at a time: each `next` another so many faces of it.)
const ORDER_STEP = 2048;
export function* facesInOrderSteps(
	tris: readonly number[],
): Generator<undefined, number[], undefined> {
	const T = Math.floor(tris.length / 3);
	if (T < 3) {
		return tris.slice();
	}
	// (Points numbered 0 on, here.)
	let most = 0;
	for (let i = 0; i < T * 3; i++) {
		most = Math.max(most, tris[i]!);
	}
	const local = new Int32Array(most + 1).fill(-1);
	const v = new Int32Array(T * 3);
	let V = 0;
	for (let i = 0; i < T * 3; i++) {
		const p = tris[i]!;
		if (local[p]! < 0) {
			local[p] = V;
			V += 1;
		}
		v[i] = local[p]!;
	}
	// Each point's faces.
	const left = new Int32Array(V);
	for (let i = 0; i < T * 3; i++) {
		left[v[i]!]! += 1;
	}
	const start = new Int32Array(V + 1);
	for (let p = 0; p < V; p++) {
		start[p + 1] = start[p]! + left[p]!;
	}
	const facesOf = new Int32Array(T * 3);
	const fill = start.slice(0, V);
	for (let t = 0; t < T; t++) {
		for (let c = 0; c < 3; c++) {
			const p = v[t * 3 + c]!;
			facesOf[fill[p]!] = t;
			fill[p]! += 1;
		}
	}
	// Where in the cache each point is (-1 none), and its score.
	const at = new Int32Array(V).fill(-1);
	const score = new Float64Array(V);
	for (let p = 0; p < V; p++) {
		score[p] = scoreOf(-1, left[p]!);
	}
	const faceScore = (f: number) =>
		score[v[f * 3]!]! + score[v[f * 3 + 1]!]! + score[v[f * 3 + 2]!]!;
	const out = new Uint8Array(T);
	const order = new Int32Array(T);
	let cache = new Int32Array(CACHE + 3);
	let next = new Int32Array(CACHE + 3);
	let inCache = 0;
	// (The best face to start from; after a run with nothing in the cache
	// to go on, the next not yet out, from where the last look ended.)
	let best = 0;
	for (let t = 1; t < T; t++) {
		if (faceScore(t) > faceScore(best)) {
			best = t;
		}
	}
	let scan = 0;
	yield;
	for (let n = 0; n < T; n++) {
		if (n % ORDER_STEP === ORDER_STEP - 1) {
			yield;
		}
		if (best < 0) {
			while (out[scan]) {
				scan += 1;
			}
			best = scan;
		}
		const t = best;
		out[t] = 1;
		order[n] = t;
		let made = 0;
		for (let c = 0; c < 3; c++) {
			const p = v[t * 3 + c]!;
			left[p]! -= 1;
			// (This face off the point's list of those left.)
			const s = start[p]!;
			const e = s + left[p]!;
			for (let j = s; j <= e; j++) {
				if (facesOf[j] === t) {
					facesOf[j] = facesOf[e]!;
					facesOf[e] = t;
					break;
				}
			}
			next[made] = p;
			made += 1;
		}
		const a = next[0]!;
		const b = next[1]!;
		const c = next[2]!;
		for (let i = 0; i < inCache; i++) {
			const p = cache[i]!;
			if (p !== a && p !== b && p !== c) {
				next[made] = p;
				made += 1;
			}
		}
		// (Those pushed out of it, out of it.)
		for (let i = 0; i < made; i++) {
			at[next[i]!] = i < CACHE ? i : -1;
		}
		for (let i = 0; i < made; i++) {
			const p = next[i]!;
			score[p] = scoreOf(at[p]!, left[p]!);
		}
		best = -1;
		let bestScore = -1;
		for (let i = 0; i < made; i++) {
			const p = next[i]!;
			for (let j = start[p]!; j < start[p]! + left[p]!; j++) {
				const f = facesOf[j]!;
				const fs = faceScore(f);
				if (fs > bestScore) {
					bestScore = fs;
					best = f;
				}
			}
		}
		const was = cache;
		cache = next;
		next = was;
		inCache = Math.min(made, CACHE);
	}
	const res = new Array<number>(T * 3);
	for (let i = 0; i < T; i++) {
		const t = order[i]!;
		res[i * 3] = tris[t * 3]!;
		res[i * 3 + 1] = tris[t * 3 + 1]!;
		res[i * 3 + 2] = tris[t * 3 + 2]!;
	}
	return res;
}

// How many points a face the card works out, faces in this order (a cache
// of `size`, first in first out - what a phone's card is near enough).
export const pointsPerFace = (
	tris: ArrayLike<number>,
	from = 0,
	count = tris.length,
	size = CACHE,
) => {
	const q: number[] = [];
	const inQ = new Set<number>();
	let missed = 0;
	for (let i = from; i < from + count; i++) {
		const p = tris[i]!;
		if (!inQ.has(p)) {
			missed += 1;
			q.push(p);
			inQ.add(p);
			if (q.length > size) {
				inQ.delete(q.shift()!);
			}
		}
	}
	return count === 0 ? 0 : missed / (count / 3);
};
