// REAL MEN ON FILM, as the game holds them: stretches of NBA men with no ball
// in their hands, read off game film as joints (never the film itself), 15
// frames a second - each frame how he carries himself, where each foot is under
// him and whether it is down, how his path goes round about then, and how one
// frame sits next to another to go from the one to the other. Each stretch is
// two: as filmed, and its mirror image, worked out as it is read.
//
// Written by tools/court3d-film (see its README): do not edit, bake it again.
export const FILM_HZ = 15;
// How he carries himself, in order: the pose's own numbers (see poses.ts,
// degrees), how high his hips ride and how far they sway off his path, forward
// and to his left (a typical man's feet), his pelvis tipped, how far round
// each knee is about the line from hip to ankle (radians), his trunk bent to the side.
export const SAID = [
	"legs",
	"lean",
	"twist",
	"tilt",
	"hipN",
	"kneeN",
	"hipF",
	"kneeF",
	"wideN",
	"wideF",
	"spinN",
	"spinF",
	"toeN",
	"toeF",
	"shN",
	"elN",
	"abN",
	"wrN",
	"shF",
	"elF",
	"abF",
	"wrF",
	"elbowN",
	"elbowF",
	"hips",
	"swayF",
	"swayS",
	"hipTilt",
	"kneeOutN",
	"kneeOutF",
	"sideBend",
] as const;
export const SAID_N = SAID.length;
export const AT = Object.fromEntries(SAID.map((n, i) => [n, i])) as Record<
	(typeof SAID)[number],
	number
>;
// (Each foot, his right then his left: how far forward of his path and to his
// left it stands, how far up off that it is, how far up on its toes - 1 all the
// way, under 0 on its heel - and which way it points off the way he faces.)
export const FOOT_N = 5;

// As the file has it before the numbers themselves.
export type FilmHead = {
	// So many frames; how many numbers say how a path goes round about one, and
	// how one sits next to another; how many groups of like frames there are.
	n: number;
	kf: number;
	kq: number;
	kc: number;
	// (How much one of each number is.)
	say: number[];
	foot: number[];
	qf: number;
	qq: number;
	qlow: number;
	qdear: number;
	// (Which way round each of those is in a mirror.)
	sgF: number[];
	sgQ: number[];
	// (How a path is summed up in the first of them - see choose.ts pathSays -
	// and what each group's middle one has.)
	W: number[][];
	centers: number[][];
	// Each stretch, one after another: how many frames, and whose.
	long: number[];
	man: number[];
};
export type FilmLib = {
	head: FilmHead;
	n: number;
	say: Int16Array;
	foot: Int16Array;
	// (Each foot down or not, each half of the frame: a bit each.)
	down: Uint8Array;
	// (The last frame of the stretch each is in.)
	end: Int16Array;
	// The frames a chain may go over to, a group of like ones after another -
	// from which on each group is - and, last, those with next to nothing of
	// their stretch left; where in that each frame is. How each one's path goes,
	// and how low he is, are in that order: they are looked through end to end.
	order: Int16Array;
	place: Int16Array;
	start: Int32Array;
	f: Int8Array;
	low: Int16Array;
	// (What each costs to go by, over how far it goes from a man's way: the film
	// that suits nearly everybody more, so that no few of it carry them all.)
	dear: Uint16Array;
	q: Int8Array;
	centers: Float32Array;
	W: Float32Array;
};
// (Next to nothing: less than so many frames.)
const LEFT = 6;

// Out of the file (gzipped as it is fetched: see load.ts). Every number of a
// frame is in it as a column down the frames, as how it changes from one to the
// next; two bytes' first ones all before the second.
export const readFilm = (bytes: Uint8Array): FilmLib => {
	const long = new DataView(bytes.buffer, bytes.byteOffset).getUint32(0, true);
	const head: FilmHead = JSON.parse(
		new TextDecoder().decode(bytes.subarray(4, 4 + long)),
	);
	const { n, kf, kq, kc } = head;
	let o = 4 + long;
	const end = new Int16Array(n);
	const begins = new Uint8Array(n);
	let at = 0;
	for (const l of head.long) {
		begins[at] = 1;
		end.fill(at + l - 1, at, at + l);
		at += l;
	}
	const read = <T extends Int8Array | Int16Array>(out: T, wide: number): T => {
		const two = out.BYTES_PER_ELEMENT === 2;
		const all = n * wide;
		for (let k = 0, i = o; k < wide; k++) {
			let v = 0;
			for (let j = 0; j < n; j++, i++) {
				const d = two ? bytes[i]! | (bytes[i + all]! << 8) : bytes[i]!;
				v = begins[j] ? d : v + d;
				out[j * wide + k] = v;
			}
		}
		o += two ? 2 * all : all;
		return out;
	};
	const say = read(new Int16Array(n * SAID_N), SAID_N);
	const foot = read(new Int16Array(n * 2 * FOOT_N), 2 * FOOT_N);
	const lows = read(new Int16Array(n), 1);
	const goes = read(new Int8Array(n * kf), kf);
	const q = read(new Int8Array(n * kq), kq);
	const down = bytes.slice(o, o + n);
	const group = bytes.subarray(o + n, o + 2 * n);
	const costs = bytes.subarray(o + 2 * n, o + 3 * n);
	const order = new Int16Array(n);
	const place = new Int16Array(n);
	const start = new Int32Array(kc + 1);
	const f = new Int8Array(n * kf);
	const low = new Int16Array(n);
	const dear = new Uint16Array(n);
	let m = 0;
	const put = (j: number) => {
		order[m] = j;
		place[j] = m;
		low[m] = lows[j]!;
		dear[m] = (costs[j] ?? 0) * head.qdear;
		for (let k = 0; k < kf; k++) {
			f[m * kf + k] = goes[j * kf + k]!;
		}
		m++;
	};
	for (let g = 0; g < kc; g++) {
		start[g] = m;
		for (let j = 0; j < n; j++) {
			if (group[j] === g && end[j]! - j >= LEFT) {
				put(j);
			}
		}
	}
	start[kc] = m;
	for (let j = 0; j < n; j++) {
		if (end[j]! - j < LEFT) {
			put(j);
		}
	}
	return {
		head,
		n,
		say,
		foot,
		down,
		end,
		order,
		place,
		start,
		f,
		low,
		dear,
		q,
		centers: Float32Array.from(head.centers.flat()),
		W: Float32Array.from(head.W.flat()),
	};
};
// Which number of his mirror image each is, and which way round.
export const SAID_MIRROR = SAID.map((n) =>
	SAID.indexOf(
		(n.endsWith("N")
			? `${n.slice(0, -1)}F`
			: n.endsWith("F") && n !== "swayF"
				? `${n.slice(0, -1)}N`
				: n) as (typeof SAID)[number],
	),
);
export const SAID_SIGN = SAID.map((n) =>
	/^(legs|twist|tilt|spin|swayS|hipTilt|sideBend|kneeOut)/.test(n) ? -1 : 1,
);
