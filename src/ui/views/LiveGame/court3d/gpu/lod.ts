// FEWER FACES OF THE SAME BODY, for a man too small on the picture to show
// them all: the card's time on the men goes with how many faces they have,
// not how many pixels (each face, however small, costs it a few pixels'
// work). Points are let go one at a time, each onto a neighbour where
// letting it go moves his surface least (the sum of its squared distances
// from the planes of the faces it was in, and theirs) - the points kept as
// they are, so each coarser body is only another list of faces of the same
// points. The edge of each kind of face (where his shorts meet his thigh,
// his shoe his shin), and the open edges of the mesh, are kept where they
// are: a point on one goes only along it. And a point goes onto one that
// moves with the same bones (see `unlike`), so he bends where he did.

export type Coarser = { tris: Uint32Array; kind: Uint8Array };

// (How hard the kinds' edges and the open ones are held where they are,
// against his surface.)
const BORDER_WEIGHT = 1;
// (Each face counts by how big it is - heights squared - this many times over,
// so what else letting a point go costs is told in the same numbers.)
const AREA_WEIGHT = 1e4;
// (No face turned more than this much over by a point letting go: cosine.)
const TURN = 0.3;

type Heap = { cost: number[]; v: number[]; stamp: number[] };
const heapPush = (h: Heap, cost: number, v: number, stamp: number) => {
	let i = h.cost.length;
	h.cost.push(cost);
	h.v.push(v);
	h.stamp.push(stamp);
	while (i > 0) {
		const p = (i - 1) >> 1;
		if (h.cost[p]! <= cost) {
			break;
		}
		h.cost[i] = h.cost[p]!;
		h.v[i] = h.v[p]!;
		h.stamp[i] = h.stamp[p]!;
		i = p;
	}
	h.cost[i] = cost;
	h.v[i] = v;
	h.stamp[i] = stamp;
};
const heapPop = (h: Heap): [number, number] | undefined => {
	const n = h.cost.length;
	if (n === 0) {
		return undefined;
	}
	const top: [number, number] = [h.v[0]!, h.stamp[0]!];
	const cost = h.cost.pop()!;
	const v = h.v.pop()!;
	const stamp = h.stamp.pop()!;
	if (n > 1) {
		let i = 0;
		const m = n - 1;
		for (;;) {
			const l = i * 2 + 1;
			if (l >= m) {
				break;
			}
			const r = l + 1;
			const c = r < m && h.cost[r]! < h.cost[l]! ? r : l;
			if (h.cost[c]! >= cost) {
				break;
			}
			h.cost[i] = h.cost[c]!;
			h.v[i] = h.v[c]!;
			h.stamp[i] = h.stamp[c]!;
			i = c;
		}
		h.cost[i] = cost;
		h.v[i] = v;
		h.stamp[i] = stamp;
	}
	return top;
};

// `pos`: each point at rest (x, y, z); `tris`: the faces, three points
// each, and `kind` each face's kind; `unlike(i, j)`: what else it costs for
// point i to go onto j (0: nothing). `targets`: how many faces each coarser
// body is to have, most first - each made from the one before.
//
// AS HE IS POSED, AND AS HE IS SEEN (`as`): his surface held not only as he
// stands at rest but in each of `poses` too - each point where it is in it -
// so that a knee bent or an arm up is still a knee and an arm in as few faces;
// and each face counting as much as is ever seen of it (`seen`, 0 - 1: his
// thighs up inside his shorts next to nothing).
export type SeenAs = {
	poses: readonly Float32Array[];
	seen: ArrayLike<number>;
};
export const coarserBodies = (
	pos: Float32Array,
	tris: ArrayLike<number>,
	kind: ArrayLike<number>,
	unlike: (i: number, j: number) => number,
	targets: readonly number[],
	as?: SeenAs,
): Coarser[] => {
	const steps = coarserSteps(pos, tris, kind, unlike, targets, as);
	for (;;) {
		const r = steps.next();
		if (r.done) {
			return r.value;
		}
	}
};
// The same, a little at a time: stopping every so often (each `next`
// another little of it), its bodies what it returns at the end - made
// while the card goes on drawing, not all at once.
export function* coarserSteps(
	pos: Float32Array,
	tris: ArrayLike<number>,
	kind: ArrayLike<number>,
	unlike: (i: number, j: number) => number,
	targets: readonly number[],
	as?: SeenAs,
): Generator<undefined, Coarser[], undefined> {
	const n = pos.length / 3;
	const poses = [pos, ...(as?.poses ?? [])];
	const K = poses.length;
	const seen = as?.seen;
	const T = tris.length / 3;
	const tv = Int32Array.from(tris);
	const alive = new Uint8Array(T).fill(1);
	let left = T;
	// The faces each point is in.
	const faces: number[][] = Array.from({ length: n }, () => []);
	for (let t = 0; t < T; t++) {
		for (let c = 0; c < 3; c++) {
			faces[tv[t * 3 + c]!]!.push(t);
		}
	}
	yield;
	// The kinds each point is in (a bit each).
	const kinds = new Uint32Array(n);
	for (let t = 0; t < T; t++) {
		for (let c = 0; c < 3; c++) {
			kinds[tv[t * 3 + c]!]! |= 1 << kind[t]!;
		}
	}
	yield;
	// Each point's quadric in each pose: a2 ab ac ad b2 bc bd c2 cd d2.
	const Q = new Float64Array(n * K * 10);
	const addPlane = (
		v: number,
		k: number,
		a: number,
		b: number,
		c: number,
		d: number,
		w: number,
	) => {
		const o = (v * K + k) * 10;
		Q[o]! += w * a * a;
		Q[o + 1]! += w * a * b;
		Q[o + 2]! += w * a * c;
		Q[o + 3]! += w * a * d;
		Q[o + 4]! += w * b * b;
		Q[o + 5]! += w * b * c;
		Q[o + 6]! += w * b * d;
		Q[o + 7]! += w * c * c;
		Q[o + 8]! += w * c * d;
		Q[o + 9]! += w * d * d;
	};
	const normalOf = (
		a: number,
		b: number,
		c: number,
		out: number[],
		pos = poses[0]!,
	) => {
		const ux = pos[b * 3]! - pos[a * 3]!;
		const uy = pos[b * 3 + 1]! - pos[a * 3 + 1]!;
		const uz = pos[b * 3 + 2]! - pos[a * 3 + 2]!;
		const vx = pos[c * 3]! - pos[a * 3]!;
		const vy = pos[c * 3 + 1]! - pos[a * 3 + 1]!;
		const vz = pos[c * 3 + 2]! - pos[a * 3 + 2]!;
		out[0] = uy * vz - uz * vy;
		out[1] = uz * vx - ux * vz;
		out[2] = ux * vy - uy * vx;
		return Math.hypot(out[0], out[1], out[2]);
	};
	const nn = [0, 0, 0];
	for (const [k, pos] of poses.entries()) {
		for (let t = 0; t < T; t++) {
			if ((t & 4095) === 4095) {
				yield;
			}
			const a = tv[t * 3]!;
			const l = normalOf(a, tv[t * 3 + 1]!, tv[t * 3 + 2]!, nn, pos);
			if (l === 0) {
				continue;
			}
			const nx = nn[0]! / l;
			const ny = nn[1]! / l;
			const nz = nn[2]! / l;
			const d = -(
				nx * pos[a * 3]! +
				ny * pos[a * 3 + 1]! +
				nz * pos[a * 3 + 2]!
			);
			const w = (l / 2) * AREA_WEIGHT * (seen ? seen[t]! : 1);
			for (let c = 0; c < 3; c++) {
				addPlane(tv[t * 3 + c]!, k, nx, ny, nz, d, w);
			}
		}
	}
	// The edges no point may leave: open ones (one face) and those between
	// two kinds - each held by a plane through it, across its face.
	const key = (a: number, b: number) => (a < b ? a * n + b : b * n + a);
	const edgeFaces = new Map<number, number[]>();
	for (let t = 0; t < T; t++) {
		if ((t & 4095) === 4095) {
			yield;
		}
		for (let c = 0; c < 3; c++) {
			const k = key(tv[t * 3 + c]!, tv[t * 3 + ((c + 1) % 3)]!);
			const had = edgeFaces.get(k);
			if (had) {
				had.push(t);
			} else {
				edgeFaces.set(k, [t]);
			}
		}
	}
	const border = new Set<number>();
	const borderCount = new Uint8Array(n);
	const locked = new Uint8Array(n);
	let e = 0;
	for (const [k, fs] of edgeFaces) {
		e += 1;
		if ((e & 4095) === 4095) {
			yield;
		}
		const a = Math.floor(k / n);
		const b = k % n;
		if (fs.length > 2) {
			locked[a] = 1;
			locked[b] = 1;
			continue;
		}
		if (fs.length === 2 && kind[fs[0]!] === kind[fs[1]!]) {
			continue;
		}
		border.add(k);
		borderCount[a]! += 1;
		borderCount[b]! += 1;
		for (const [q, pos] of poses.entries()) {
			for (const t of fs) {
				const l = normalOf(tv[t * 3]!, tv[t * 3 + 1]!, tv[t * 3 + 2]!, nn, pos);
				if (l === 0) {
					continue;
				}
				const ex = pos[b * 3]! - pos[a * 3]!;
				const ey = pos[b * 3 + 1]! - pos[a * 3 + 1]!;
				const ez = pos[b * 3 + 2]! - pos[a * 3 + 2]!;
				let px = ey * nn[2]! - ez * nn[1]!;
				let py = ez * nn[0]! - ex * nn[2]!;
				let pz = ex * nn[1]! - ey * nn[0]!;
				const pl = Math.hypot(px, py, pz);
				if (pl === 0) {
					continue;
				}
				px /= pl;
				py /= pl;
				pz /= pl;
				const d = -(
					px * pos[a * 3]! +
					py * pos[a * 3 + 1]! +
					pz * pos[a * 3 + 2]!
				);
				// (As much as a face on it half as deep as the edge is long.)
				const w =
					BORDER_WEIGHT *
					((ex * ex + ey * ey + ez * ez) / 2) *
					AREA_WEIGHT *
					(seen ? seen[t]! : 1);
				addPlane(a, q, px, py, pz, d, w);
				addPlane(b, q, px, py, pz, d, w);
			}
		}
	}
	// (A point where edges branch - more than two on it: where three kinds
	// meet - stays.)
	for (let v = 0; v < n; v++) {
		if (borderCount[v]! > 2) {
			locked[v] = 1;
		}
	}
	// (The planes of both, from where v is: in every pose, one with another.)
	const errorAt = (v1: number, v2: number, v: number) => {
		let sum = 0;
		for (let k = 0; k < K; k++) {
			const o1 = (v1 * K + k) * 10;
			const o2 = (v2 * K + k) * 10;
			const pos = poses[k]!;
			const x = pos[v * 3]!;
			const y = pos[v * 3 + 1]!;
			const z = pos[v * 3 + 2]!;
			sum +=
				(Q[o1]! + Q[o2]!) * x * x +
				2 * (Q[o1 + 1]! + Q[o2 + 1]!) * x * y +
				2 * (Q[o1 + 2]! + Q[o2 + 2]!) * x * z +
				2 * (Q[o1 + 3]! + Q[o2 + 3]!) * x +
				(Q[o1 + 4]! + Q[o2 + 4]!) * y * y +
				2 * (Q[o1 + 5]! + Q[o2 + 5]!) * y * z +
				2 * (Q[o1 + 6]! + Q[o2 + 6]!) * y +
				(Q[o1 + 7]! + Q[o2 + 7]!) * z * z +
				2 * (Q[o1 + 8]! + Q[o2 + 8]!) * z +
				Q[o1 + 9]! +
				Q[o2 + 9]!;
		}
		return sum / K;
	};
	// A point's neighbours, into `out` (each once: marked so).
	const mark = new Uint32Array(n);
	let marked = 0;
	const neighbours = (v: number, out: number[]) => {
		marked += 1;
		out.length = 0;
		for (const t of faces[v]!) {
			for (let c = 0; c < 3; c++) {
				const w = tv[t * 3 + c]!;
				if (w !== v && mark[w] !== marked) {
					mark[w] = marked;
					out.push(w);
				}
			}
		}
		return out;
	};
	// (i's, marked apart: see can.)
	const near = new Uint32Array(n);
	let nearOf = 0;
	const nearTo = (i: number, out: number[]) => {
		neighbours(i, out);
		nearOf += 1;
		for (const w of out) {
			near[w] = nearOf;
		}
		return out;
	};
	const nj: number[] = [];
	// Can i go onto j: the mesh kept a mesh (the link condition), no face
	// turned over, the kinds' edges kept.
	const n0 = [0, 0, 0];
	const n1 = [0, 0, 0];
	// (i's neighbours marked first: see nearTo.)
	const can = (i: number, j: number) => {
		if (locked[i]) {
			return false;
		}
		if ((kinds[i]! & ~kinds[j]!) !== 0) {
			return false;
		}
		if (borderCount[i]! > 0 && !border.has(key(i, j))) {
			return false;
		}
		let shared = 0;
		for (const t of faces[i]!) {
			if (tv[t * 3] === j || tv[t * 3 + 1] === j || tv[t * 3 + 2] === j) {
				shared += 1;
			}
		}
		let common = 0;
		for (const w of neighbours(j, nj)) {
			if (near[w] === nearOf) {
				common += 1;
			}
		}
		if (common !== shared) {
			return false;
		}
		for (const t of faces[i]!) {
			const a = tv[t * 3]!;
			const b = tv[t * 3 + 1]!;
			const c = tv[t * 3 + 2]!;
			if (a === j || b === j || c === j) {
				continue;
			}
			const l0 = normalOf(a, b, c, n0);
			const l1 = normalOf(
				a === i ? j : a,
				b === i ? j : b,
				c === i ? j : c,
				n1,
			);
			if (l0 === 0 || l1 === 0) {
				return false;
			}
			const cos =
				(n0[0]! * n1[0]! + n0[1]! * n1[1]! + n0[2]! * n1[2]!) / (l0 * l1);
			if (cos < TURN) {
				return false;
			}
		}
		return true;
	};
	// Each point's cheapest way to go, on a heap (stale ones passed over).
	const best = new Int32Array(n).fill(-1);
	const stamp = new Uint32Array(n);
	const gone = new Uint8Array(n);
	const heap: Heap = { cost: [], v: [], stamp: [] };
	const weigh = (i: number) => {
		stamp[i]! += 1;
		best[i] = -1;
		if (gone[i] || locked[i]) {
			return;
		}
		// (The cheapest first, each tried till one can be: see can.)
		const ni = nearTo(i, []);
		const costs = ni.map((j) => errorAt(i, j, j) + unlike(i, j));
		const order = ni.map((_, k) => k).sort((a, b) => costs[a]! - costs[b]!);
		for (const k of order) {
			if (can(i, ni[k]!)) {
				best[i] = ni[k]!;
				heapPush(heap, costs[k]!, i, stamp[i]!);
				return;
			}
		}
	};
	yield;
	for (let v = 0; v < n; v++) {
		weigh(v);
		if ((v & 127) === 127) {
			yield;
		}
	}
	const out: Coarser[] = [];
	let since = 0;
	const take = () => {
		const ts = new Uint32Array(left * 3);
		const ks = new Uint8Array(left);
		let k = 0;
		for (let t = 0; t < T; t++) {
			if (alive[t]) {
				ts[k * 3] = tv[t * 3]!;
				ts[k * 3 + 1] = tv[t * 3 + 1]!;
				ts[k * 3 + 2] = tv[t * 3 + 2]!;
				ks[k] = kind[t]!;
				k += 1;
			}
		}
		out.push({ tris: ts, kind: ks });
	};
	for (const target of targets) {
		while (left > target) {
			since += 1;
			if (since === 32) {
				since = 0;
				yield;
			}
			const top = heapPop(heap);
			if (!top) {
				break;
			}
			const [i, s] = top;
			if (s !== stamp[i] || gone[i]) {
				continue;
			}
			const j = best[i]!;
			const ni = nearTo(i, []);
			if (j < 0 || gone[j] || !can(i, j)) {
				weigh(i);
				continue;
			}
			// i goes onto j.
			for (const t of faces[i]!) {
				const a = t * 3;
				if (tv[a] === j || tv[a + 1] === j || tv[a + 2] === j) {
					alive[t] = 0;
					left -= 1;
					for (let c = 0; c < 3; c++) {
						const w = tv[a + c]!;
						if (w !== i) {
							faces[w] = faces[w]!.filter((f) => f !== t);
						}
					}
				} else {
					for (let c = 0; c < 3; c++) {
						if (tv[a + c] === i) {
							tv[a + c] = j;
						}
					}
					faces[j]!.push(t);
				}
			}
			faces[i] = [];
			gone[i] = 1;
			for (let k = 0; k < 10 * K; k++) {
				Q[j * 10 * K + k]! += Q[i * 10 * K + k]!;
			}
			// (Its edges on the kinds' edges now j's.)
			if (borderCount[i]! > 0) {
				for (const w of ni) {
					if (border.delete(key(i, w)) && w !== j) {
						border.add(key(j, w));
					}
				}
				borderCount[j] = 0;
				for (const w of neighbours(j, nj)) {
					if (border.has(key(j, w))) {
						borderCount[j]! += 1;
					}
				}
			}
			weigh(j);
			for (const w of neighbours(j, [])) {
				weigh(w);
			}
		}
		take();
	}
	return out;
}
