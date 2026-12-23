import {
	CROWD_LAG_N,
	FAN_PACE,
	fanLagOf,
	fanPaceOf,
	seatUnits,
	wavingAt,
} from "./crowdLag.ts";
import type { Pt, Pt3, Side } from "./geometry.ts";

// THE PEOPLE COURTSIDE, WHO THEY ARE AND WHAT THEY DO: those in the seats on
// the floor and at the scorer's table, each one of the people made in
// Blender (tools/court3d-arena/courtsidePeople.py) in his own colors, moving
// from one of their poses to another as the game goes - drawn on the card
// by gpu/courtsidePeople.ts. (Where there is no card, the painted ones: see
// arena.ts drawCourtside.)

// Their poses, in the order the files have them (courtsidePeople.tool.test.ts
// makes them).
export const FRAMES = [
	"sat",
	"satUp",
	"satLean",
	"satFold",
	"satTalk",
	"satPhone",
	"satClap",
	"satClapOut",
	"satFist",
	"satHead",
	"rise1",
	"rise2",
	"up",
	"upClap",
	"upClapOut",
	"cheer",
	"cheerOut",
	"fist",
	"fistHigh",
	"upHead",
	"armsOut",
	"towel",
	"towelOut",
] as const;
type FrameName = (typeof FRAMES)[number];
const F = Object.fromEntries(FRAMES.map((n, i) => [n, i])) as Record<
	FrameName,
	number
>;

// The bodies, by what they have on, and the heads.
export const BODIES = [
	"suit",
	"crew",
	"zip",
	"jersey",
	"teeW",
	"denimW",
	"hoodie",
	"tee",
	"crewW",
	"bomber",
	"polo",
	"jerseyW",
] as const;
export const HEADS = [
	"crop",
	"fade",
	"bald",
	"part",
	"curly",
	"cap",
	"wavy",
	"headset",
	"older",
	"long",
	"ponytail",
	"bun",
	"curls",
	"bob",
	"capLong",
	"beanie",
] as const;
type Body = (typeof BODIES)[number];
type Head = (typeof HEADS)[number];

// What of him has a color of its own, in the order the card has them.
export const COLORS = [
	"skin",
	"top",
	"top2",
	"pants",
	"hair",
	"shoes",
	"cap",
	"extra",
] as const;
type Colors = Record<(typeof COLORS)[number], string>;

export type Who = {
	body: number;
	head: number;
	// (As he was made, times this; the other way round, his left his right.)
	size: number;
	mirror: boolean;
	colors: Colors;
	phone: boolean;
	towel: boolean;
};
// One of them, in his seat: the floor under the middle of it, the way it
// faces (the seat as high as a chair courtside's: see SEAT).
export type Person = {
	at: Pt3;
	face: Pt;
	who: Who;
	// (His number, for all that is his own.)
	cell: number;
	home: boolean;
	end?: Side;
	// How soon he is up when the building is (0 to 1).
	rise: number;
	// At the scorer's table: there to work.
	works?: boolean;
	// In the front rows of the near side's stands (see nearRows.ts): which of
	// them, and how badly he wants his seat (see bowlFans.ts takenAt).
	row?: number;
	want?: number;
};
// How high the seat they were made to sit on is (feet).
export const SEAT = 1.45;

const bright = (hex: string) => {
	const n = Number.parseInt(hex.slice(1), 16);
	return (
		(0.3 * ((n >> 16) & 255) + 0.59 * ((n >> 8) & 255) + 0.11 * (n & 255)) / 255
	);
};
const isHex = (c: string) => /^#[\da-f]{6}$/i.test(c);

const NIGHT = ["#16171b", "#1d2230", "#2b2d33", "#23303f"];
const TIES = ["#7a1319", "#23466e", "#2b2b30", "#8d6f1e", "#5b2a52"];
const DARK_HAIR = ["#16120f", "#16120f", "#1f1712", "#2b1f16"];
// (A ball or a name on the front of these.)
const MARKED = new Set<Body>(["crew", "crewW", "tee", "teeW", "hoodie"]);
const DENIM = ["#33486b", "#26364f", "#54708f", "#1f2329"];

// WHO SOMEBODY IS among them, from what is known of him: a woman or not, his
// skin, what he has on (and its color, and the team's two), his hair - and
// what of that is left open by `r`.
export const whoOf = (
	p: {
		female: boolean;
		skin: string;
		outfit: "suit" | "sweater" | "jacket" | "shirt" | "jersey" | "polo";
		color: string;
		// The home team's, or his own.
		team: readonly [string, string];
		hair: string;
		shoes: string;
		cap?: boolean;
		headset?: boolean;
		phone?: boolean;
		towel?: boolean;
	},
	r: () => number,
): Who => {
	const pick = <T>(a: readonly T[]): T =>
		a[Math.min(a.length - 1, Math.floor(r() * a.length))]!;
	const { female, outfit, color, team } = p;
	const other = color === team[0] ? team[1] : team[0];
	const body: Body = female
		? outfit === "jersey"
			? "jerseyW"
			: outfit === "jacket"
				? "denimW"
				: outfit === "shirt"
					? pick(["teeW", "teeW", "crewW"] as const)
					: outfit === "polo"
						? "crewW"
						: pick(["crewW", "crewW", "denimW"] as const)
		: outfit === "suit"
			? "suit"
			: outfit === "sweater"
				? pick(["zip", "zip", "crew"] as const)
				: outfit === "jacket"
					? pick(["zip", "bomber", "hoodie"] as const)
					: outfit === "jersey"
						? "jersey"
						: outfit === "polo"
							? "polo"
							: pick(["tee", "crew", "crew", "hoodie", "tee"] as const);
	const dark = isHex(p.skin) && bright(p.skin) < 0.42;
	const mid = isHex(p.skin) && !dark && bright(p.skin) < 0.58;
	const head: Head = p.headset
		? "headset"
		: female
			? p.cap
				? "capLong"
				: pick(
						dark
							? (["bun", "curls", "curls", "ponytail"] as const)
							: mid
								? (["long", "bun", "curls", "ponytail", "bob"] as const)
								: (["long", "long", "ponytail", "bob"] as const),
					)
			: p.cap
				? pick(["cap", "cap", "beanie"] as const)
				: pick(
						dark
							? (["fade", "fade", "bald", "curly", "crop"] as const)
							: mid
								? (["crop", "fade", "bald", "wavy", "curly", "older"] as const)
								: ([
										"crop",
										"part",
										"wavy",
										"older",
										"part",
										"bald",
										"crop",
									] as const),
					);
	const smart = body === "suit" || body === "zip" || body === "polo";
	// (What goes over a shirt of its own, not as light as one.)
	const over = body === "suit" || body === "bomber" || body === "zip";
	const top =
		over && isHex(color) && bright(color) > (body === "suit" ? 0.45 : 0.8)
			? pick(NIGHT)
			: color;
	return {
		body: BODIES.indexOf(body),
		head: HEADS.indexOf(head),
		size: (female ? 0.98 : 1) * (0.965 + r() * 0.07),
		mirror: body !== "jersey" && body !== "jerseyW" && r() < 0.5,
		colors: {
			skin: p.skin,
			top,
			// (What is on the front of most: nothing.)
			top2:
				body === "suit"
					? pick(["#f1f1ee", "#f1f1ee", "#dbe5f2"])
					: MARKED.has(body) && r() < 0.7
						? top
						: other,
			pants:
				body === "suit"
					? top
					: smart
						? pick(["#1b1d23", "#24262c", "#2c2f38", "#6b5d49"])
						: pick(DENIM),
			hair:
				head === "older"
					? pick(["#8d8983", "#6e6a66", "#3b2c20"])
					: dark || mid
						? pick(DARK_HAIR)
						: p.hair,
			shoes: smart ? pick(["#1b1c20", "#3a261a", "#1b1c20"]) : p.shoes,
			cap: isHex(other) && r() < 0.5 ? other : team[0],
			extra: body === "suit" ? pick(TIES) : "#f0efec",
		},
		phone: !!p.phone,
		towel: !!p.towel,
	};
};

// ---- what they do ----------------------------------------------------------

// From one of their poses to another, each with the time it takes (ms), or
// over and back between two of them (`hz`, times a second); and which way
// each has his head turned (from straight ahead: to his left, up).
export type Doing = {
	from: Uint8Array;
	to: Uint8Array;
	// How far on the way from the one to the other he is now (0 to 1).
	part: Float32Array;
	turn: Float32Array;
	nod: Float32Array;
	// Rocking a little on his feet, or in his seat (radians: ahead, over).
	lean: Float32Array;
	over: Float32Array;
	// Bent over from the waist, out of the way of somebody (radians: ahead,
	// to his left).
	bentA: Float32Array;
	bentL: Float32Array;
	// (Who they have all just had in among them, and till when they have: see
	// Among.)
	had?: { at: Pt; till: number };
	// (Working it out: when he started on it, how long it takes, how often a
	// second; whether he comes into it moving, and goes on out of it; the
	// halves of an over-and-back done.)
	since: Float64Array;
	takes: Float32Array;
	hz: Float32Array;
	flows: Uint8Array;
	halves: Int32Array;
	// (His own pace and ways: see seatUnits, four each.)
	own: Float32Array;
	// (When each was last worked out: those out of sight are not.)
	at: Float64Array;
	now: number;
};
export const doingFor = (
	people: readonly Person[],
	n = people.length,
): Doing => ({
	from: new Uint8Array(n),
	to: new Uint8Array(n),
	part: new Float32Array(n),
	turn: new Float32Array(n),
	nod: new Float32Array(n),
	lean: new Float32Array(n),
	over: new Float32Array(n),
	bentA: new Float32Array(n),
	bentL: new Float32Array(n),
	since: new Float64Array(n),
	takes: new Float32Array(n),
	hz: new Float32Array(n),
	flows: new Uint8Array(n),
	halves: new Int32Array(n),
	own: Float32Array.from(people.flatMap((p) => seatUnits(p.cell))),
	at: new Float64Array(n).fill(Number.NaN),
	now: Number.NaN,
});

const isSat = (f: number) => f < F.rise1;
const RISING = [F.rise1, F.rise2];
const PAIRS: readonly (readonly [number, number])[] = [
	[F.satClap, F.satClapOut],
	[F.upClap, F.upClapOut],
	[F.cheer, F.cheerOut],
	[F.fist, F.fistHigh],
	[F.towel, F.towelOut],
];
const partner = new Int8Array(FRAMES.length).fill(-1);
for (const [a, b] of PAIRS) {
	partner[a] = b;
	partner[b] = a;
}
// THE NEXT POSE ON HIS WAY from one to another: up out of his seat by way of
// half up, his arms up by way of his chest - not straight there through
// himself.
export const nextPose = (from: number, to: number): number => {
	if (from === to || partner[from] === to) {
		return to;
	}
	if (RISING.includes(from)) {
		return isSat(to)
			? from === F.rise2
				? F.rise1
				: F.satUp
			: from === F.rise1
				? F.rise2
				: F.up;
	}
	if (isSat(from)) {
		if (isSat(to) && from !== F.satHead && to !== F.satHead) {
			return to;
		}
		if (from === F.satHead || (to === F.satHead && partner[from] === -1)) {
			return F.satClap;
		}
		return isSat(to) ? to : F.rise1;
	}
	if (from === F.up) {
		return isSat(to) || to === F.rise1 || to === F.rise2
			? F.rise2
			: to === F.upClap || to === F.upClapOut
				? to
				: F.upClap;
	}
	if (from === F.upClap || from === F.upClapOut) {
		return isSat(to) || RISING.includes(to) ? F.up : to;
	}
	return F.upClap;
};
const takesTo = (from: number, to: number, quick: number): number => {
	const k = 1.25 - 0.45 * quick;
	if (RISING.includes(from) || RISING.includes(to)) {
		// (Down again slower than up.)
		return (to > from ? 210 : 290) * k;
	}
	if (isSat(from) && isSat(to)) {
		return (partner[to] === -1 ? 800 : 300) * k;
	}
	return 250 * k;
};

// (A number 0..1 of his own for each stretch of time.)
const chance = (cell: number, k: number) => {
	let h = Math.imul(cell + 1, 0x9e3779b1) ^ Math.imul(k + 7, 0x85ebca6b);
	h ^= h >>> 15;
	h = Math.imul(h, 0x2c1b3c6d);
	h ^= h >>> 13;
	return (h >>> 0) / 4294967296;
};

// How he sits while nothing is going on, a while at a time.
const idle = (p: Person, now: number, u: number, when: number): number => {
	const every = 6000 + 9000 * u;
	const r = chance(p.cell, Math.floor(now / every + when * 16));
	if (p.who.phone && r < 0.6) {
		return F.satPhone;
	}
	if (p.works) {
		return r < 0.7 ? F.satUp : r < 0.85 ? F.sat : F.satLean;
	}
	const s = p.who.phone ? (r - 0.6) / 0.4 : r;
	return s < 0.4
		? F.sat
		: s < 0.6
			? F.satUp
			: s < 0.76
				? F.satLean
				: s < 0.92
					? F.satFold
					: F.satTalk;
};

// What he is about: a pose held, or over and back between it and the other
// of its pair so many times a second (what `goal` and `goalHz` are left at).
let goal = 0;
let goalHz = 0;
const towelOr = (p: Person, more: number) =>
	p.who.towel ? F.towel : more < 0.62 ? F.cheer : F.fist;
const aim = (
	p: Person,
	lag: ArrayLike<number>,
	now: number,
	hand: boolean,
	quick: number,
	u: number,
	when: number,
	more: number,
) => {
	const pace = fanPaceOf(u);
	const i =
		((p.end === undefined ? 0 : 1 + p.end) * CROWD_LAG_N + fanLagOf(quick)) * 4;
	goalHz = 0;
	if (!p.works && p.rise < lag[i]! * (p.home ? 0.95 : 0.4)) {
		const arms = Math.round(lag[i + 1]!);
		const out = wavingAt(arms, now / 1000, pace, when, more);
		if (arms === -1 || (arms === 4 && !out)) {
			// (On his feet, still: a few of them hardly able to look.)
			goal = p.cell % 5 === 0 ? F.upHead : p.cell % 11 === 3 ? F.armsOut : F.up;
			return;
		}
		if (arms === 1 || arms === 3 || out) {
			goal = arms === 3 ? (p.who.towel ? F.towel : F.cheer) : towelOr(p, more);
			goalHz = (pace / FAN_PACE.wave) * (goal === F.towel ? 1.15 : 1);
			return;
		}
		goal = F.upClap;
		goalHz = pace * FAN_PACE.clapHz * 0.9;
		return;
	}
	const chant = lag[i + 2]! >= 2 && p.home && more < 0.4;
	if (!p.works && (hand ? more < 0.88 : chant)) {
		goal = hand && more < 0.1 ? F.satFist : F.satClap;
		goalHz = goal === F.satClap ? pace * FAN_PACE.clapHz * 0.9 : 0;
		return;
	}
	goal = idle(p, now, u, when);
};

const begin = (
	d: Doing,
	i: number,
	from: number,
	to: number,
	at: number,
	takes: number,
	hz: number,
	flows: number,
) => {
	d.from[i] = from;
	d.to[i] = to;
	d.since[i] = at;
	d.takes[i] = takes;
	d.hz[i] = hz;
	d.flows[i] = flows;
	d.halves[i] = 0;
};

// (A while without a frame, or the clock jumped: there at once.)
const JUMP_MS = 600;
const TURN_MOST = 1.05;
const TURN_MS = 260;
const BREATH = 0.07;

// A PLAYER COMING IN AMONG THEM: those whose feet he is at half up out of
// their seats, or right up, out of his way; those round them watching him,
// and giving him a hand for it, and once he is up and away. (Within so far
// of him: feet; for so long after: ms.)
export type Among = {
	// Where he is, his hips, and his head: over the floor.
	at: Pt;
	head: Pt;
};
const AT_FEET = 5.5;
const AT_HIM = 13;
const AFTER_MS = 2600;
// And those he comes down on or beside - no room to stand in: their hands up
// in front of them to him, and what they can of themselves out of his way,
// bent over from the waist away from him, the more the nearer they have him
// (from this near, feet, till he is on them; no further over than this, nor
// back into a chair, radians).
const BESIDE = 2.9;
const GIVES_FROM = 3.4;
const GIVES_AT = 1.1;
const GIVES = 0.62;
const GIVES_BACK = 0.3;
// (Quickly out of his way, and back in his own time: ms.)
const GIVES_MS = 110;
const RIGHTS_MS = 380;
const dist2 = (a: Pt, b: Pt) => (a.x - b.x) ** 2 + (a.y - b.y) ** 2;
const lookOut = (more: number, close: boolean) => {
	goal = close ? (more < 0.45 ? F.up : F.rise2) : F.satClap;
	goalHz = close ? 0 : 1.1 + more;
};
// The nearest of him to `p`, from his hips to his head.
const nearest: Pt = { x: 0, y: 0 };
const nearestOf = ({ at, head }: Among, p: Pt): number => {
	const dx = head.x - at.x;
	const dy = head.y - at.y;
	const l2 = dx * dx + dy * dy;
	const u =
		l2 > 0
			? Math.min(1, Math.max(0, ((p.x - at.x) * dx + (p.y - at.y) * dy) / l2))
			: 0;
	nearest.x = at.x + dx * u;
	nearest.y = at.y + dy * u;
	return dist2(nearest, p);
};
const gives = (
	d: Doing,
	i: number,
	{ at, face }: Person,
	// (How near he is - `nearest` left where - or nobody.)
	off2: number,
	gone: number,
) => {
	let a = 0;
	let l = 0;
	if (off2 < GIVES_FROM ** 2) {
		const off = Math.sqrt(off2);
		const w = Math.min(1, (GIVES_FROM - off) / (GIVES_FROM - GIVES_AT));
		const x = at.x - nearest.x;
		const y = at.y - nearest.y;
		const by = (GIVES * w * w * (3 - 2 * w)) / Math.max(off, 0.3);
		a = Math.max(-GIVES_BACK, (x * face.x + y * face.y) * by);
		l = (x * face.y - y * face.x) * by;
	}
	const more = Math.hypot(a, l) > Math.hypot(d.bentA[i]!, d.bentL[i]!);
	const by = 1 - Math.exp(-gone / (more ? GIVES_MS : RIGHTS_MS));
	d.bentA[i]! += (a - d.bentA[i]!) * by;
	d.bentL[i]! += (l - d.bentL[i]!) * by;
	if (Math.abs(d.bentA[i]!) + Math.abs(d.bentL[i]!) < 1e-3) {
		d.bentA[i] = 0;
		d.bentL[i] = 0;
	}
};

// THEM ALL AT `now` (the wall clock, ms): the crowd a moment ago and before
// that (`lag`, see crowdLag.ts), whether the home fans and the visitors' are
// giving a hand, and where they look (the ball).
export const peopleDo = (
	people: readonly Person[],
	d: Doing,
	now: number,
	lag: ArrayLike<number>,
	hands: readonly [road: boolean, home: boolean],
	look: Pt3 | undefined,
	// (Only so many of them, which: those in sight. One back in it after a
	// while out of it is there at once, as after a jump of the clock.)
	n = people.length,
	which?: ArrayLike<number>,
	// (A man off his feet over the line, coming in at them.)
	down?: Among,
) => {
	d.now = now;
	if (down) {
		d.had = { at: { x: down.at.x, y: down.at.y }, till: now + AFTER_MS };
	} else if (d.had && !(now < d.had.till && now > d.had.till - 2 * AFTER_MS)) {
		d.had = undefined;
	}
	for (let k = 0; k < n; k++) {
		const i = which ? which[k]! : k;
		const p = people[i]!;
		const gone = now - d.at[i]!;
		const jumped = !(gone >= 0 && gone < JUMP_MS);
		d.at[i] = now;
		const quick = d.own[i * 4]!;
		const u = d.own[i * 4 + 1]!;
		const when = d.own[i * 4 + 2]!;
		const more = d.own[i * 4 + 3]!;
		aim(p, lag, now, hands[p.home ? 1 : 0], quick, u, when, more);
		const off = down && !p.works ? nearestOf(down, p.at) : Infinity;
		if (off < BESIDE ** 2) {
			goal = F.satClapOut;
			goalHz = 0;
		} else if (off < AT_HIM ** 2) {
			lookOut(more, off < AT_FEET ** 2);
		} else if (d.had && !down && !p.works) {
			if (dist2(d.had.at, p.at) < AT_HIM ** 2) {
				lookOut(more, false);
			}
		}
		gives(d, i, p, off, jumped ? Infinity : gone);
		if (jumped) {
			begin(d, i, goal, goal, now, 0, 0, 0);
		}
		for (let tries = 0; tries < 4; tries++) {
			const from = d.from[i]!;
			const since = d.since[i]!;
			if (d.hz[i]! > 0) {
				// Over and back: on to something else only from one end of it.
				const half = Math.floor((now - since) * 0.002 * d.hz[i]!);
				if (half === d.halves[i]) {
					break;
				}
				d.halves[i] = half;
				if (goalHz > 0 && (goal === from || goal === d.to[i])) {
					break;
				}
				const at = half % 2 === 0 ? from : d.to[i]!;
				begin(d, i, at, at, now, 0, 0, 0);
				continue;
			}
			if (from !== d.to[i]) {
				const end = since + d.takes[i]!;
				if (now < end) {
					break;
				}
				const at = d.to[i]!;
				begin(d, i, at, at, end, 0, 0, d.flows[i]! & 2 ? 1 : 0);
				continue;
			}
			if (goalHz > 0 && (from === goal || partner[from] === goal)) {
				begin(
					d,
					i,
					from,
					partner[from]!,
					since < now ? now : since,
					0,
					goalHz,
					0,
				);
				continue;
			}
			if (from === goal) {
				break;
			}
			const to = nextPose(from, goal);
			const on = to === goal || partner[to] === goal ? 0 : 2;
			// (Straight on from the one before, where he came through it.)
			const at = d.flows[i]! & 1 ? since : now;
			begin(
				d,
				i,
				from,
				to,
				at,
				takesTo(from, to, quick),
				0,
				(d.flows[i]! & 1) | on,
			);
		}
		const from = d.from[i]!;
		if (d.hz[i]! > 0) {
			d.part[i] =
				0.5 -
				0.5 * Math.cos((now - d.since[i]!) * 0.001 * d.hz[i]! * 2 * Math.PI);
		} else if (from !== d.to[i]) {
			const t = Math.min(1, Math.max(0, (now - d.since[i]!) / d.takes[i]!));
			const v0 = d.flows[i]! & 1;
			const v1 = d.flows[i]! & 2 ? 1 : 0;
			d.part[i] =
				t * t * (3 - 2 * t) + v0 * t * (1 - t) * (1 - t) - v1 * t * t * (1 - t);
		} else {
			d.part[i] = 0;
		}
		// Breathing, shifting about a little; on his feet, his weight from
		// one to the other.
		const slow = now * 0.001 * (0.8 + 0.5 * u) + when * 40;
		const s = Math.sin(slow * 1.1) * 0.6 + Math.sin(slow * 0.47 + 2) * 0.4;
		const c = Math.sin(slow * 0.71 + more * 6);
		const much = isSat(from) ? 0.012 : 0.02;
		d.lean[i] = s * much;
		d.over[i] = c * much;
		// His head to the ball, as far as it goes (now and then elsewhere: up
		// at the board, at who is beside him) - or in his phone.
		let turn = 0;
		let nod = 0;
		const at = off < AT_HIM ** 2 ? { ...down!.at, z: 2.5 } : look;
		if (from !== F.satPhone && at) {
			const r = chance(
				p.cell + 977,
				Math.floor(now / (2600 + 2600 * u) + when),
			);
			const x = at.x - p.at.x;
			const y = at.y - p.at.y;
			const ahead = x * p.face.x + y * p.face.y;
			const left = x * p.face.y - y * p.face.x;
			const far = Math.hypot(x, y);
			if (from === F.satTalk || r < 0.06) {
				turn = (p.cell % 2 === 0 ? 1 : -1) * (0.7 + 0.25 * more);
				nod = -0.03;
			} else if (r < 0.12) {
				turn = Math.atan2(left, Math.max(ahead, 4)) * 0.4;
				nod = 0.4;
			} else {
				turn = Math.atan2(left, ahead);
				nod = Math.atan2(
					at.z - p.at.z - (isSat(from) ? 4 : 5.5),
					Math.max(far, 6),
				);
			}
			turn = Math.min(TURN_MOST, Math.max(-TURN_MOST, turn));
			nod = Math.min(0.45, Math.max(-0.3, nod));
		}
		const by = jumped
			? 1
			: (1 - Math.exp(-gone / TURN_MS)) * (0.6 + 0.4 * quick);
		d.turn[i]! += (turn - d.turn[i]!) * by;
		d.nod[i]! += (nod - d.nod[i]!) * by;
	}
	return d;
};
export const breathOf = (d: Doing, i: number, cell: number): number =>
	d.from[i] === d.to[i] && d.from[i]! < F.satTalk
		? BREATH * (0.5 - 0.5 * Math.cos(d.now * 0.0011 + cell))
		: 0;
// (What he breathes toward: a little more upright, or less.)
export const breathTo = (from: number) => (from === F.satUp ? F.sat : F.satUp);
