import type { Authored } from "./authored.ts";
import { makeCamera, project } from "./camera.ts";
import { makeCourtRng } from "../courtRng.ts";
import { dress, faceFor, inCloth, type CrewMember } from "./crewWho.ts";
import {
	isFemale,
	kinBuild,
	kinFace,
	realFace,
	type Kid,
	type RealKin,
	type Relation,
} from "./draftKin.ts";
import type { PlayerState } from "./evaluate.ts";
import type { Pt } from "./geometry.ts";
import {
	castState,
	groundAt,
	PODIUM,
	seatAt,
	seatsOf,
	TABLES,
	type Beat,
	type DraftRoom,
	type FamilyTable,
} from "./draftStage.ts";
import { coarseHere } from "./here.ts";
import { bodyOf, type AnimName } from "./poses.ts";

// THE ROOM ROUND HIM IN THE FLESH (see draftStage.ts, draftClock.ts): the
// tables the cameras come in close on - each scene's own, found by going
// through its shots - with everybody at them drawn as he is, not painted on
// (see draftHall.ts farGuests); and his own table's guest. Sat waiting
// on it, talking among themselves, turning to the podium as the
// commissioner comes to it and to him as his name is read; clapping it,
// some of them up on their feet - his own table's up for him.
//
// Families, each table of them (see draftKin.ts): his own table's guest one
// of his, looking it; and each of the others a young man of its own with
// his mother and father, a brother or a sister, a grandmother, somebody who
// is nobody's relation - each taking after him.

export const GUEST_PID = -400;
// Tables in the flesh, at most (five to a table), on a phone and on a bigger
// screen - at the rest, pictures.
const NEAR_MOST = { phone: 6, screen: 9 };
// What counts as close: somebody sat at it a good part of the picture's
// height (the painted ones' height, ft, over the picture's), for long
// enough (ms, of either shape of picture).
const GUEST_TALL = 7.2;
const CLOSE = 0.6;
const CLOSE_MS = 1500;
const NEAREST = 2.6;
// (Each shape of picture the cameras are tried at: a TV's, a phone's.)
const SHAPES = [
	[1280, 720, false],
	[390, 520, true],
] as const;

// The tables the cameras come in close on over a scene, closest first.
export const closeTables = (
	aimAt: (t: number, narrow: boolean) => ReturnType<Authored["aim"]>,
	span: number,
	skip: readonly Pt[],
	most = NEAR_MOST,
): Pt[] => {
	const step = Math.max(250, span / 240);
	const tables = TABLES.filter(
		(c) => !skip.some((s) => s.x === c.x && s.y === c.y),
	);
	const seats = tables.map((c) => seatsOf(c).map((a) => seatAt(c, a)));
	const score = tables.map(() => 0);
	for (const [w, h, narrow] of SHAPES) {
		for (let t = 0; t < span; t += step) {
			const { shot, rig } = aimAt(t, narrow);
			const cam = makeCamera(shot, w, h, rig);
			for (const [i, round] of seats.entries()) {
				const close = round.some((p) => {
					const q = project(cam, { x: p.x, y: p.y, z: 0 });
					const tall = GUEST_TALL * q.k;
					return (
						q.depth >= NEAREST &&
						tall / h > CLOSE &&
						q.x > -tall * 0.3 &&
						q.x < w + tall * 0.3 &&
						q.y > 0 &&
						q.y - tall < h
					);
				});
				if (close) {
					score[i]! += step / SHAPES.length;
				}
			}
		}
	}
	return tables
		.map((table, i) => ({ table, ms: score[i]! }))
		.filter((c) => c.ms >= CLOSE_MS)
		.sort((a, b) => b.ms - a.ms)
		.slice(0, coarseHere() ? most.phone : most.screen)
		.map((c) => c.table);
};

// ---- who they are ---------------------------------------------------------

// Who somebody at a table is: one of a family, taking after the young man
// it is there for (the pick; or a table's own - himself sat at it); or
// nobody's relation.
type Who =
	| { as: "friend" }
	| { as: "him"; kid: Kid }
	// (One of his who is in the game himself: see draftStage.ts kinAt.)
	| { as: "real"; real: RealKin }
	| { as: Relation; kid: Kid | undefined; family: string; n: number };
type Guest = {
	pid: number;
	// Which of the room's people: the same one in the same chair all night.
	key: string;
	who: Who;
	seat: Pt & { yaw: number };
	// At his family's table: up on their feet for him.
	his: boolean;
	// How soon each of them does what the room does (0 to 1) - and, the
	// first few, up on their feet clapping him.
	rise: number;
	// Their own way of looking round the room, waiting.
	glance: number;
};

const SUITS = [
	"#1c2230",
	"#23252b",
	"#2e3440",
	"#3b3f47",
	"#14151a",
	"#4a4036",
	"#2a3346",
	"#5b5f66",
];
const SHIRTS = ["#f2f2ee", "#cfdcef", "#e9e4da", "#dfe7f2", "#1b1c20"];
const TIES = [
	"#6b1f2a",
	"#24365c",
	"#3c4a2a",
	"#5a3a6e",
	"#8a6d1f",
	"#1a1b20",
	"#7d8590",
];
// Dressed for a night out: a gown, or a top and dark trousers.
const GOWNS = [
	"#7a2d8c",
	"#1f4f8f",
	"#a3243b",
	"#1d6b5a",
	"#c9a227",
	"#e8e4dc",
	"#16161a",
	"#2f6f3a",
	"#b8577a",
];
const pickOf = <T>(rng: () => number, a: readonly T[]): T =>
	a[Math.floor(rng() * a.length)]!;

// A table's own family (five chairs): who is round it.
const FAMILIES: (Relation | "him" | "friend")[][] = [
	["him", "mom", "dad", "brother", "friend"],
	["him", "mom", "dad", "sister", "grandma"],
	["him", "mom", "uncle", "sister", "friend"],
	["him", "mom", "dad", "aunt", "brother"],
	["him", "dad", "grandpa", "sister", "friend"],
	["him", "mom", "dad", "friend", "friend"],
	["him", "mom", "grandma", "brother", "aunt"],
];
// Who else is at the pick's own table with his mother and father.
const HIS_GUESTS: Relation[] = [
	"sister",
	"brother",
	"aunt",
	"uncle",
	"grandma",
	"sister",
	"grandpa",
];
// The young man a table is there for: a face of his own, a player's size.
const tableKid = (key: string): Kid => {
	const rng = makeCourtRng(`draft|table|${key}`);
	const hgt = Math.round(740 + rng() * 100) / 10;
	return {
		face: faceFor(`draft|table|${key}`, false),
		hgt,
		weight: Math.round((0.0325 + rng() * 0.0055) * hgt * hgt),
	};
};

const guestOf = ({ pid, key, who }: Guest): CrewMember => {
	const rng = makeCourtRng(`draft|guest|${key}`);
	const kin =
		who.as === "friend" || who.as === "him" || who.as === "real"
			? undefined
			: who;
	const female = kin ? isFemale(kin.as) : who.as === "friend" && rng() < 0.42;
	const face = kin
		? kinFace(kin.kid, kin.as, kin.family, kin.n)
		: who.as === "real"
			? realFace(who.real)
			: ((who.as === "him" ? who.kid.face : undefined) ??
				faceFor(`draft|guest|${key}`, female));
	const build = kin
		? kinBuild(kin.kid, kin.as, rng)
		: who.as === "real"
			? { hgt: who.real.hgt, weight: who.real.weight }
			: who.as === "him" && who.kid.hgt && who.kid.weight
				? { hgt: who.kid.hgt, weight: who.kid.weight }
				: female
					? { hgt: 62 + rng() * 7, weight: 118 + rng() * 50 }
					: { hgt: 68 + rng() * 9, weight: 160 + rng() * 80 };
	if (female) {
		const gown = pickOf(rng, GOWNS);
		// (A jacket and trousers of it over a blouse, or a top of it.)
		const whole = rng() < 0.55;
		return {
			pid,
			role: "staff",
			team: 1,
			extra: true,
			...build,
			face,
			dress: inCloth(
				dress(gown, whole ? gown : "#16161a", {
					sleeves: whole || rng() >= 0.5 ? "long" : "short",
					...(whole
						? {
								shirt: gown === "#e8e4dc" ? "#16161a" : pickOf(rng, SHIRTS),
							}
						: { plain: true }),
					trousers: true,
				}),
			),
		};
	}
	const suit = pickOf(rng, SUITS);
	const shirt = pickOf(rng, SHIRTS);
	const tie = rng() < 0.7 ? pickOf(rng, TIES) : undefined;
	return {
		pid,
		role: "staff",
		team: 1,
		extra: true,
		...build,
		face,
		dress: inCloth(
			dress(suit, suit, {
				sleeves: "long",
				shirt,
				...(tie ? { tie } : {}),
				trousers: true,
			}),
		),
	};
};

// ---- what they do ---------------------------------------------------------

const smooth = (u: number) => {
	const v = Math.min(1, Math.max(0, u));
	return v * v * (3 - 2 * v);
};
const wrap = (a: number) => {
	let d = a;
	while (d > Math.PI) {
		d -= Math.PI * 2;
	}
	while (d < -Math.PI) {
		d += Math.PI * 2;
	}
	return d;
};
const yawTo = (from: Pt, to: Pt) => Math.atan2(to.y - from.y, to.x - from.x);
// (Turned this far on their necks at most, degrees.)
const LOOK_MOST = 70;
export const lookOf = (seat: Pt, yaw: number, to: Pt) =>
	Math.max(
		-LOOK_MOST,
		Math.min(LOOK_MOST, (wrap(yawTo(seat, to) - yaw) * 180) / Math.PI),
	);
const unit = (n: number): number => {
	const x = Math.sin(n * 12.9898 + 78.233) * 43758.5453;
	return x - Math.floor(x);
};
// Where the stage's podium is: what the room glances up at, waiting.
const STAGE_AT: Pt = { x: PODIUM.x + 6, y: PODIUM.y };

// Waiting, each of them looking round in a way of their own: across the
// table, to the one either side, up at the stage - a few seconds on each,
// turned onto the next over half a second.
const GLANCES = [0, 0, 40, -40, 22, -22, "stage"] as const;
const glanceAt = (g: Guest, t: number): number => {
	const span = 2600 + g.glance * 3400;
	const at = t + g.glance * 9000;
	const k = Math.floor(at / span);
	const one = (n: number) => {
		const v = GLANCES[Math.floor(unit(g.pid * 13 + n * 7) * GLANCES.length)]!;
		return v === "stage" ? lookOf(g.seat, g.seat.yaw, STAGE_AT) : v;
	};
	const u = smooth((at - k * span) / 500);
	return one(k - 1) * (1 - u) + one(k) * u;
};

// A LONG NIGHT OF WAITING, and nobody sits through it with his hands in his
// lap: each of them talks to the table a while (whoever has the floor: see
// acting.ts), listens, has a look at a phone, sits back - so many seconds at
// each, in an order of their own. The young man a table is there for has his
// hands locked in front of him as often as not. (Each: how much of the time.)
const LIFE: [AnimName, number][] = [
	["sitTalk", 0.36],
	["tableSit", 0.36],
	["planePhone", 0.14],
	["sitListen", 0.14],
];
const HIS_LIFE: [AnimName, number][] = [
	["tableClasp", 0.4],
	["sitTalk", 0.2],
	["tableSit", 0.2],
	["planePhone", 0.2],
];
// (So long at each: ms, and as much again by who it is.)
const LIFE_MS = 5200;
const lifeAnim = (g: Guest, k: number): AnimName => {
	const all = g.who.as === "him" ? HIS_LIFE : LIFE;
	let u = unit(g.pid * 29 + k * 11 + 5);
	for (const [anim, w] of all) {
		u -= w;
		if (u < 0) {
			return anim;
		}
	}
	return "tableSit";
};
// What they are at at t, and were just before: as beats (the same two till
// they are on to the next). Only what is over by `till` begun.
type Life = { k: number; beats: Beat[] };
const lifeAt = (g: Guest, was: Life | undefined, t: number, till: number) => {
	const span = LIFE_MS * (1 + g.glance);
	const off = g.rise * span;
	const k = Math.floor((t + off) / span);
	if (was?.k === k) {
		return was;
	}
	const one = (n: number): Beat => {
		const t1 = (n + 1) * span - off;
		return {
			t0: n * span - off,
			t1,
			at: g.seat,
			yaw: g.seat.yaw,
			anim: t1 > till ? "tableSit" : lifeAnim(g, n),
		};
	};
	return { k, beats: [one(k - 1), one(k), one(k + 1)] };
};

// When the room claps (see DraftRoom.clapAt), as so many stretches of it.
const stretches = (on: (t: number) => boolean, span: number) => {
	const out: [number, number][] = [];
	let from: number | undefined;
	for (let t = 0; t <= span; t += 100) {
		const v = on(t);
		if (v && from === undefined) {
			from = t;
		} else if (!v && from !== undefined) {
			out.push([from, t]);
			from = undefined;
		}
	}
	if (from !== undefined) {
		out.push([from, span]);
	}
	return out;
};

const CHAIR_UP_MS = 900;
const CHAIR_DOWN_MS = 900;
const TO_END = 24 * 60 * 60 * 1000;

const beatsOf = (
	g: Guest,
	claps: [number, number][],
	upFrom: number | undefined,
	focus: ((t: number) => Pt) | undefined,
	stands: boolean,
): Beat[] => {
	const { seat } = g;
	const sit = (t0: number, t1: number, anim: AnimName = "tableSit"): Beat => ({
		t0,
		t1,
		at: seat,
		yaw: seat.yaw,
		anim,
	});
	const toward = (t: number) =>
		focus ? yawTo(seat, focus(t)) : seat.yaw + Math.PI;
	// His own table: up out of their chairs as his name is read, clapping
	// him, and on their feet from then on.
	if (g.his && upFrom !== undefined) {
		const up = upFrom + g.rise * 500;
		return [
			sit(0, up),
			sit(up, up + CHAIR_UP_MS, "chairUp"),
			{
				t0: up + CHAIR_UP_MS,
				t1: TO_END,
				at: seat,
				yaw: toward(up + CHAIR_UP_MS),
				anim: "clap",
			},
		];
	}
	const beats: Beat[] = [];
	let t = 0;
	for (const [n, [a, b]] of claps.entries()) {
		// (Not everybody claps, and nobody all at once.)
		if (g.rise > 0.88) {
			continue;
		}
		const from = a + g.rise * 700;
		if (stands && n === 0) {
			// Up on their feet for him, a while, and back down.
			const up = from + 200;
			const down = b + 1200 + g.rise * 900;
			beats.push(
				sit(t, up),
				sit(up, up + CHAIR_UP_MS, "chairUp"),
				{
					t0: up + CHAIR_UP_MS,
					t1: down,
					at: seat,
					yaw: toward(up + CHAIR_UP_MS),
					anim: "clap",
				},
				sit(down, down + CHAIR_DOWN_MS, "chairDown"),
			);
			t = down + CHAIR_DOWN_MS;
			continue;
		}
		const to = Math.max(from + 900, b - (1 - g.rise) * 600);
		if (from <= t) {
			continue;
		}
		beats.push(sit(t, from), sit(from, to, "tableClap"));
		t = to;
	}
	beats.push(sit(t, TO_END));
	return beats;
};

// ---- the scene, with them in it --------------------------------------------

type Staged = Pick<Authored, "ms" | "moment" | "aim" | "cast" | "castAt"> & {
	room: DraftRoom;
};

export const withGuests = <S extends Staged>(
	s: S,
	o: {
		// Who they are: the same people at the same tables all night.
		seed: string;
		// How long to go through its shots for (if not all of it).
		span?: number;
		// Tables in the flesh at most, if not as many as usual.
		most?: { phone: number; screen: number };
		// Where the room's eyes are, from when (see stageDraftNight focus).
		focus?: (t: number) => Pt;
		heedFrom?: number;
	},
): S => {
	const body = bodyOf();
	const span = Math.min(s.ms, o.span ?? s.ms);
	const near = closeTables(
		(t, narrow) =>
			s.aim(
				t,
				narrow,
				s.moment(t, () => body),
			),
		span,
		s.room.families.map((f) => f.table),
		o.most,
	);
	const guests: Guest[] = [];
	const add = (
		seat: Pt & { yaw: number },
		his: boolean,
		key: string,
		who: Who,
		rng: () => number,
	) => {
		guests.push({
			pid: GUEST_PID - guests.length,
			key,
			who,
			seat,
			his,
			rise: rng(),
			glance: rng(),
		});
	};
	// His own table's guests first (the first faces drawn - see Court3D):
	// more of his family.
	const families: FamilyTable[] = s.room.families.map((f) => {
		const family = String(f.pid ?? `${f.table.x},${f.table.y}`);
		const rng = makeCourtRng(`draft|guests|${o.seed}|his|${family}`);
		const from = Math.floor(rng() * HIS_GUESTS.length);
		for (const [i, a] of f.guests.entries()) {
			// (A brother of his who is in the game himself, if there is one
			// more of them than hugs him: see draftStage.ts kinAt.)
			const real = f.real?.[i];
			add(
				seatAt(f.table, a),
				true,
				`${o.seed}|his|${family}|${i}`,
				real
					? { as: "real", real }
					: {
							as: HIS_GUESTS[(from + i) % HIS_GUESTS.length]!,
							kid: f.kid,
							family,
							// (Not his mother, father or brother over again: see
							// kinOf.)
							n: i + 1,
						},
				rng,
			);
		}
		return {
			...f,
			guests: [],
		};
	});
	const standing = new Set<number>();
	for (const [i, table] of near.entries()) {
		// A family of its own, the same one at the same table all night: who,
		// in which chairs.
		const at = `${o.seed}|${table.x}|${table.y}`;
		const rng = makeCourtRng(`draft|guests|${at}`);
		const kid = tableKid(at);
		const round = [...pickOf(rng, FAMILIES)];
		for (let k = round.length - 1; k > 0; k--) {
			const j = Math.floor(rng() * (k + 1));
			[round[k], round[j]] = [round[j]!, round[k]!];
		}
		for (const [k, a] of seatsOf(table).entries()) {
			// (Now and then an empty chair - somebody off talking to
			// somebody.)
			if (rng() < 0.1) {
				continue;
			}
			const as = round[k] ?? "friend";
			add(
				seatAt(table, a),
				false,
				`${at}|${k}`,
				as === "friend"
					? { as }
					: as === "him"
						? { as, kid }
						: { as, kid, family: at, n: k },
				rng,
			);
			// (A few at the tables nearest his up on their feet for him - the
			// same draws at a table further off, so who is at it is the same.)
			const up = rng() < 0.22;
			if (i < 3 && up) {
				standing.add(guests.at(-1)!.pid);
			}
		}
	}

	const claps = stretches(s.room.clapAt, s.ms);
	const upFrom = stretches(s.room.upAt, s.ms)[0]?.[0];
	const all = guests.map((g): { g: Guest; beats: Beat[]; life?: Life } => ({
		g,
		beats: beatsOf(g, claps, upFrom, o.focus, standing.has(g.pid)),
	}));
	// (Everybody sat still from here on: the podium, or the first of the
	// clapping.)
	const quiet = Math.min(
		o.heedFrom ?? Infinity,
		upFrom ?? Infinity,
		claps[0]?.[0] ?? Infinity,
	);
	const cast = guests.map(guestOf);
	const heedFrom = o.heedFrom ?? Infinity;
	const castAt = (t: number): PlayerState[] => {
		const focus = o.focus && t >= heedFrom ? o.focus(t) : undefined;
		const out = s.castAt?.(t) ?? [];
		for (const one of all) {
			const { g } = one;
			// (Waiting, till something happens in the room.)
			if (t < quiet) {
				one.life = lifeAt(g, one.life, t, quiet);
			}
			const st = castState(
				g.pid,
				t < quiet ? one.life!.beats : one.beats,
				t,
				groundAt,
			);
			// Their heads: round the room, waiting; on the podium, and on
			// him, once it is time (each in their own moment).
			let look = glanceAt(g, t);
			if (focus) {
				const w = smooth((t - heedFrom - g.rise * 900) / 600);
				if (w > 0) {
					look = look * (1 - w) + lookOf(g.seat, st.yaw, focus) * w;
				}
			}
			st.look = look;
			out.push(st);
		}
		return out;
	};
	return {
		...s,
		cast: [...(s.cast ?? []), ...cast],
		castAt,
		room: {
			...s.room,
			families,
			near,
		},
	};
};
