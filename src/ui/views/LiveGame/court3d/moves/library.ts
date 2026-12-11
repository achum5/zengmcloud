// REAL MOVEMENT: THE LIBRARY. Captured men (a motion-capture lab's - see
// tools/court3d-mocap) frame by frame: where each
// stood on the floor and which way his hips faced, and every joint the
// court needs in his own frame - his hips at the middle of the floor under
// him, +z the way they face, +x his left, y up off the floor - all of it
// over the length of his legs, so a tall man and a short one are the same
// numbers.

// The joints kept (as the capture's skeleton names them: each the far end
// of its bone - the femur's the knee, the tibia's the ankle, and so on).
export const JOINTS = [
	"lhipjoint",
	"rhipjoint",
	"lfemur",
	"rfemur",
	"ltibia",
	"rtibia",
	"ltoes",
	"rtoes",
	"lowerback",
	"thorax",
	"head",
	"lclavicle",
	"rclavicle",
	"lhumerus",
	"rhumerus",
	"lradius",
	"rradius",
	"lfingers",
	"rfingers",
] as const;
export type JointName = (typeof JOINTS)[number];
export const J = JOINTS.length;
export const AT = Object.fromEntries(JOINTS.map((n, i) => [n, i])) as Record<
	JointName,
	number
>;
// Each joint's twin on his other side (itself, in the middle).
const TWIN = JOINTS.map((n) => {
	const other =
		n[0] === "l" ? `r${n.slice(1)}` : n[0] === "r" ? `l${n.slice(1)}` : n;
	return (JOINTS as readonly string[]).includes(other)
		? AT[other as JointName]
		: AT[n];
});

export type Move = {
	name: string;
	// What kind of movement it is (see KINDS).
	kind: string;
	fps: number;
	n: number;
	// Per frame: where his hips are on the floor (x, z) and the way they
	// face (fx, fz) - legs.
	root: Float32Array;
	// Per frame, per joint: x, y, z in his own frame - legs.
	joints: Float32Array;
	// The moments in it that count, by name (frames): an act's - off the
	// floor, the ball let go, down again (see finish.ts).
	marks?: Readonly<Record<string, number>>;
};

// The kinds: with the ball, dribbling; guarding, in a stance; off the
// ball, anything a man does on his feet; the moves that are acts of their
// own (a jumper, a layup); and up on his feet ready, knees bent (a help man
// sagging off).
export const KINDS = ["dribble", "defend", "move", "shot", "ready"] as const;

type P3 = readonly [number, number, number];

// A captured man's frames (each joint's place on the capture's floor, y
// up, as bvh.py writes them; his legs `leg` long, his ankles
// `floor` high with a foot down) as a Move.
export const moveOf = (
	name: string,
	kind: string,
	fps: number,
	frames: readonly Readonly<Record<string, P3>>[],
	leg: number,
	floor: number,
): Move => {
	const n = frames.length;
	const root = new Float32Array(n * 4);
	const joints = new Float32Array(n * J * 3);
	frames.forEach((j, i) => {
		const l = j.lhipjoint!;
		const r = j.rhipjoint!;
		const hx = l[0] - r[0];
		const hz = l[2] - r[2];
		const h = Math.hypot(hx, hz) || 1;
		const fx = -hz / h;
		const fz = hx / h;
		const mx = (l[0] + r[0]) / 2;
		const mz = (l[2] + r[2]) / 2;
		root.set([mx / leg, mz / leg, fx, fz], i * 4);
		JOINTS.forEach((name, k) => {
			const p = j[name]!;
			const dx = p[0] - mx;
			const dz = p[2] - mz;
			const o = (i * J + k) * 3;
			// (His left: up crossed with forward, (fz, -fx).)
			joints[o] = (dx * fz - dz * fx) / leg;
			joints[o + 1] = (p[1] - floor) / leg;
			joints[o + 2] = (dx * fx + dz * fz) / leg;
		});
	});
	return { name, kind, fps, n, root, joints };
};

// How long a captured man's legs are, hip to ankle (as they mostly are:
// film has them a little longer or shorter each frame), and how high his
// ankles are with a foot down (low in the clip - not the very lowest, a
// glitch of the capture).
export const measured = (frames: readonly Readonly<Record<string, P3>>[]) => {
	const d = (a: P3, b: P3) => Math.hypot(a[0] - b[0], a[1] - b[1], a[2] - b[2]);
	const legs = frames
		.filter((_, i) => i % 4 === 0)
		.map(
			(j) =>
				(d(j.lfemur!, j.lhipjoint!) +
					d(j.ltibia!, j.lfemur!) +
					d(j.rfemur!, j.rhipjoint!) +
					d(j.rtibia!, j.rfemur!)) /
				2,
		)
		.sort((a, b) => a - b);
	const low = frames
		.map((j) => Math.min(j.ltibia![1], j.rtibia![1]))
		.sort((a, b) => a - b);
	return {
		leg: legs[Math.floor(legs.length / 2)] ?? 1,
		floor: low[Math.floor(low.length * 0.05)] ?? 0,
	};
};

// The same man the other way round: his left for his right (the floor too,
// so where he goes turns the other way).
export const mirrorOf = (m: Move): Move => {
	const root = new Float32Array(m.root.length);
	const joints = new Float32Array(m.joints.length);
	for (let i = 0; i < m.n; i++) {
		const o = i * 4;
		root[o] = -m.root[o]!;
		root[o + 1] = m.root[o + 1]!;
		root[o + 2] = -m.root[o + 2]!;
		root[o + 3] = m.root[o + 3]!;
		for (let k = 0; k < J; k++) {
			const from = (i * J + TWIN[k]!) * 3;
			const to = (i * J + k) * 3;
			joints[to] = -m.joints[from]!;
			joints[to + 1] = m.joints[from + 1]!;
			joints[to + 2] = m.joints[from + 2]!;
		}
	}
	return { ...m, name: `${m.name}~`, root, joints };
};

// WHERE HE GOES, NOT HOW HIS HIPS SWAY: his hips' place and the way they
// face smoothed over a stride (twice, `half` frames either side - fewer at
// either end), his joints in that frame instead of his hips' own. His hips
// swing and turn in it as the captured man's did, and where it goes and
// turns is where he is going - what is matched to his path, and what his
// path is held to (see player.ts).
export const smoothedOf = (m: Move, half = 8): Move => {
	const n = m.n;
	const pass = (src: Float32Array) => {
		const out = new Float32Array(n * 4);
		for (let i = 0; i < n; i++) {
			const h = Math.min(half, i, n - 1 - i);
			for (let d = 0; d < 4; d++) {
				let s = 0;
				for (let k = i - h; k <= i + h; k++) {
					s += src[k * 4 + d]!;
				}
				out[i * 4 + d] = s / (2 * h + 1);
			}
		}
		return out;
	};
	const root = pass(pass(m.root));
	const joints = new Float32Array(m.joints.length);
	for (let i = 0; i < n; i++) {
		const o = i * 4;
		const fl = Math.hypot(root[o + 2]!, root[o + 3]!) || 1;
		root[o + 2] = root[o + 2]! / fl;
		root[o + 3] = root[o + 3]! / fl;
		const [rx, rz, fx, fz] = [
			m.root[o]!,
			m.root[o + 1]!,
			m.root[o + 2]!,
			m.root[o + 3]!,
		];
		const [sx, sz, gx, gz] = [
			root[o]!,
			root[o + 1]!,
			root[o + 2]!,
			root[o + 3]!,
		];
		for (let k = 0; k < J; k++) {
			const q = (i * J + k) * 3;
			const left = m.joints[q]!;
			const fwd = m.joints[q + 2]!;
			const dx = rx - sx + fwd * fx + left * fz;
			const dz = rz - sz + fwd * fz - left * fx;
			joints[q] = dx * gz - dz * gx;
			joints[q + 1] = m.joints[q + 1]!;
			joints[q + 2] = dx * gx + dz * gz;
		}
	}
	return { ...m, root, joints };
};

// FIT FOR THE COURT: a frame of a man on his feet as a player is - not up
// off the floor in a jump (both feet), a leg kicked up, a hand up over his
// head or out to his side (a capture's own set-up pose, a wave), bent over
// or leant right back or to his side (picking something up), down in a
// squat, or with a hand on his hip - and a guard out of his stance.
const AIR = 0.17;
const KICK = 0.65;
const OUT = 0.7;
const BENT = 40;
const BACK = -15;
const TIPPED = 20;
const SQUAT = 0.7;
// A guard's hips no higher than this in his stance (legs).
const STANCE = 0.9;
// A hand on his hip: its wrist this close under his hips or over them, its
// elbow this far out to his side (legs).
const ON_HIPS = [0.12, 0.34] as const;
export const fitAt = (m: Move, i: number): boolean => {
	const o = Math.max(0, Math.min(m.n - 1, i)) * J * 3;
	const j = m.joints;
	const y = (k: number) => j[o + k * 3 + 1]!;
	const lo = Math.min(y(AT.ltibia), y(AT.rtibia));
	const hi = Math.max(y(AT.ltibia), y(AT.rtibia));
	if (lo > AIR || hi > KICK) {
		return false;
	}
	const head = y(AT.head);
	for (const k of [AT.lradius, AT.rradius]) {
		if (y(k) > head || Math.abs(j[o + k * 3]!) > OUT) {
			return false;
		}
	}
	const hips = (y(AT.lhipjoint) + y(AT.rhipjoint)) / 2;
	if (hips < SQUAT) {
		return false;
	}
	// (A guard's stretch only in his stance: down in it, not stood up.)
	if (m.kind === "defend" && hips > STANCE) {
		return false;
	}
	// (A hand on his hip, stood about or walking - a lab's, not a court's: a
	// guard's arms are out like it in his stance.)
	if (m.kind === "move" || m.kind === "ready") {
		const mx = (j[o + AT.lhipjoint * 3]! + j[o + AT.rhipjoint * 3]!) / 2;
		for (const [w, e] of [
			[AT.lradius, AT.lhumerus],
			[AT.rradius, AT.rhumerus],
		] as const) {
			if (
				y(w) > hips - ON_HIPS[0] &&
				Math.abs(j[o + e * 3]! - mx) > ON_HIPS[1]
			) {
				return false;
			}
		}
	}
	// (Up from between his hips to between his shoulders.)
	const mid = (a: number, b: number, d: number) =>
		(j[o + a * 3 + d]! + j[o + b * 3 + d]!) / 2;
	const f =
		mid(AT.lclavicle, AT.rclavicle, 2) - mid(AT.lhipjoint, AT.rhipjoint, 2);
	const s =
		mid(AT.lclavicle, AT.rclavicle, 0) - mid(AT.lhipjoint, AT.rhipjoint, 0);
	const u = mid(AT.lclavicle, AT.rclavicle, 1) - hips;
	const n = Math.hypot(f, s, u) || 1;
	const lean = (Math.asin(f / n) * 180) / Math.PI;
	const tilt = (Math.atan2(s, u) * 180) / Math.PI;
	return lean <= BENT && lean >= BACK && Math.abs(tilt) <= TIPPED;
};

// His joints at frame `i` (between frames, part the way), into `out`.
export const jointsAt = (m: Move, i: number, out: Float32Array) => {
	const k = Math.max(0, Math.min(m.n - 1, i));
	const a = Math.floor(k);
	const b = Math.min(m.n - 1, a + 1);
	const w = k - a;
	const A = a * J * 3;
	const B = b * J * 3;
	for (let d = 0; d < J * 3; d++) {
		out[d] = m.joints[A + d]! + (m.joints[B + d]! - m.joints[A + d]!) * w;
	}
	return out;
};

// THE FILE (gzipped - see load.ts): a little JSON saying what is in it,
// then every frame's floor and joints as whole numbers (SCALE to a leg),
// each as it differs from where the two frames before it would put it -
// the low bytes of all of them, then the high: as small as it squeezes.
const SCALE = 2000;
const PER = 4 + J * 3;
export const pack = (moves: readonly Move[]): Uint8Array => {
	const head = new TextEncoder().encode(
		JSON.stringify({
			v: 2,
			joints: JOINTS,
			moves: moves.map((m) => ({
				name: m.name,
				kind: m.kind,
				fps: m.fps,
				n: m.n,
				...(m.marks ? { marks: m.marks } : {}),
			})),
		}),
	);
	const frames = moves.reduce((s, m) => s + m.n, 0);
	const N = frames * PER;
	const out = new Uint8Array(4 + head.length + N * 2);
	new DataView(out.buffer).setUint32(0, head.length, true);
	out.set(head, 4);
	const lo = 4 + head.length;
	const hi = lo + N;
	let o = 0;
	for (const m of moves) {
		const p1 = new Int32Array(PER);
		const p2 = new Int32Array(PER);
		for (let i = 0; i < m.n; i++) {
			for (let k = 0; k < PER; k++) {
				const v = k < 4 ? m.root[i * 4 + k]! : m.joints[i * J * 3 + k - 4]!;
				const q = Math.round(v * SCALE);
				const r = q - (i === 0 ? 0 : i === 1 ? p1[k]! : 2 * p1[k]! - p2[k]!);
				if (r < -32768 || r > 32767) {
					throw new Error(`${m.name}: frame ${i} too far from the last`);
				}
				out[lo + o] = r & 255;
				out[hi + o] = (r >> 8) & 255;
				o++;
				p2[k] = p1[k]!;
				p1[k] = q;
			}
		}
	}
	return out;
};
export const unpack = (buf: ArrayBuffer): Move[] => {
	const bytes = new Uint8Array(buf);
	const len = new DataView(buf).getUint32(0, true);
	const head = JSON.parse(
		new TextDecoder().decode(bytes.subarray(4, 4 + len)),
	) as {
		v: number;
		joints: string[];
		moves: {
			name: string;
			kind: string;
			fps: number;
			n: number;
			marks?: Record<string, number>;
		}[];
	};
	if (head.v !== 2 || head.joints.join() !== JOINTS.join()) {
		throw new Error("moves library: not this one");
	}
	const frames = head.moves.reduce((s, m) => s + m.n, 0);
	const N = frames * PER;
	const lo = 4 + len;
	const hi = lo + N;
	let o = 0;
	return head.moves.map((m) => {
		const root = new Float32Array(m.n * 4);
		const joints = new Float32Array(m.n * J * 3);
		const p1 = new Int32Array(PER);
		const p2 = new Int32Array(PER);
		for (let i = 0; i < m.n; i++) {
			for (let k = 0; k < PER; k++) {
				const r = ((bytes[hi + o]! << 24) >> 16) | bytes[lo + o]!;
				o++;
				const q = r + (i === 0 ? 0 : i === 1 ? p1[k]! : 2 * p1[k]! - p2[k]!);
				p2[k] = p1[k]!;
				p1[k] = q;
				if (k < 4) {
					root[i * 4 + k] = q / SCALE;
				} else {
					joints[i * J * 3 + k - 4] = q / SCALE;
				}
			}
		}
		return { ...m, root, joints };
	});
};
