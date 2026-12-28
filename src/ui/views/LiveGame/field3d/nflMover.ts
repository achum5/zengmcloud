import type { CourtTimeline, Track } from "../court3d/director.ts";
import {
	bodyPoint,
	movedOnto,
	movedSelf,
	type PlayerState,
} from "../court3d/evaluate.ts";
import { loadMover } from "../court3d/mover/load.ts";
import { type Game, moverAhead, selfAt } from "../court3d/mover/men.ts";
import { trunkOf } from "../court3d/moves/retarget.ts";
import { type Body, type Limb, skeleton } from "../court3d/poses.ts";
import type { Part, Play } from "./director.ts";
import { facesIn, manAt, spotIn } from "./evaluate.ts";
import type { Role } from "./formations.ts";
import type { Pt } from "./geometry.ts";
import { gridironState } from "./gridiron.ts";
import { ballOnItsOwn, freeOf } from "./nflFacing.ts";
import type { FieldPlayerState } from "./sprite.ts";

// FOOTBALL'S MEN MOVING BY THEMSELVES, as basketball's do (court3d/mover): a
// play is told to the same engine as a stretch of a game is - who is on the
// field, when each of them has nothing of the play's own to do with his body
// but get where he is going, where that is, which way he faces on the way (see
// nflFacing.ts), and the ball. How he runs, backs off, slides, cuts and stops is
// a small network's (public/img/moves/moverFootball.bin): the same as
// basketball's in every way but what it was taught on, real men's ways through
// NFL plays.

export const loadNflMover = () => loadMover("/img/moves/moverFootball.bin?v=1");

// Who does: the men out in the open. (Those on the line are up against one
// another nearly all of a play.)
const ROLES = new Set<Role>([
	"X",
	"Z",
	"SL",
	"SL2",
	"TE",
	"TE2",
	"RB",
	"FB",
	"SAM",
	"MIKE",
	"WILL",
	"BUCK",
	"CB",
	"NB",
	"FS",
	"SS",
]);
type Man = Track & { part: Part; play: Play };
type Told = CourtTimeline & {
	play: Play;
	bodies: ReadonlyMap<number, Body>;
	// Each man as he was made last, and as he was when he was last the play's.
	selves: Map<number, { t: number; is: ReturnType<typeof selfAt> }>;
	asWas: Map<number, AsWas>;
};
export type Bodies = ReadonlyMap<number, Body>;

const manOf = (play: Play, part: Part): Man => {
	// (All he does but go: from one time he only goes to the next. The ball in
	// his hands, he is not only going.)
	const acts: { t0: number; t1: number }[] = [];
	let from = -Infinity;
	for (const [a, b] of freeOf(play, part)) {
		acts.push({ t0: from, t1: a });
		from = b;
	}
	acts.push({ t0: from, t1: Infinity });
	for (const l of part.legs) {
		if (l.ball) {
			acts.push({ t0: l.t0, t1: l.t1 });
		}
	}
	return {
		pid: part.pid,
		team: part.team,
		acts,
		shown: [[play.t0, true]],
		part,
		play,
	} as unknown as Man;
};
const plays = new WeakMap<Play, Told>();
const toldOf = (play: Play, bodies: Bodies): Told => {
	let told = plays.get(play);
	if (!told) {
		told = {
			play,
			bodies,
			end: play.t1,
			selves: new Map(),
			asWas: new Map(),
			ball: play.ball.map((b) => ({
				kind: b.kind === "fly" ? "fly" : "hold",
				t0: b.t0,
			})),
			tracks: new Map(
				play.parts
					.filter((p) => ROLES.has(p.role))
					.map((p) => [p.pid, manOf(play, p)]),
			),
		} as unknown as Told;
		plays.set(play, told);
	}
	told.bodies = bodies;
	return told;
};

const legOf = (b: Body) => b.thigh + b.shin;
// (A foot no further than this off the turf is down on it, feet.)
const DOWN = 0.12;
const GAME: Game = {
	spot: (tr, t) => spotIn((tr as Man).play, (tr as Man).part, t),
	yaw: (_, tr, t) => facesIn((tr as Man).play, (tr as Man).part, t),
	ball: (tl, t) => {
		const { play } = tl as Told;
		const b = play.ball.findLast((x) => x.t0 <= t) ?? play.ball[0];
		if (b?.kind !== "held") {
			return b && ballOnItsOwn(b, t);
		}
		const who = play.parts.find((p) => p.pid === b.pid);
		return who && spotIn(play, who, t);
	},
	off: () => [],
	guards: (tr) => (tr as Man).team !== (tr as Man).play.offense,
	him: (tl, pid, t) => {
		const { part, play } = tl.tracks.get(pid) as Man;
		const of = manAt(play, part, t);
		const b = (tl as Told).bodies.get(pid);
		if (!of || !b) {
			return undefined;
		}
		const st = gridironState(of, b);
		const sk = skeleton(b, st.posed!);
		const down = (l: Limb) =>
			st.z + Math.min(l.end.u - b.ankleH, (l.tip ?? l.end).u - b.ankleR) < DOWN;
		return {
			sk,
			on: (p) => bodyPoint(st, p),
			down: [down(sk.legR), down(sk.legL)],
			ankle: b.ankleH,
			leg: legOf(b),
		};
	},
	apart: (tl, tr, t) => {
		const { part, play } = tr as Man;
		const me = spotIn(play, part, t);
		let d = Infinity;
		for (const o of play.parts) {
			if (o !== part) {
				const s = spotIn(play, o, t);
				d = Math.min(d, (s.x - me.x) ** 2 + (s.y - me.y) ** 2);
			}
		}
		return Math.sqrt(d);
	},
	leg: (tl, pid) => {
		const b = (tl as Told).bodies.get(pid);
		return b ? legOf(b) : 3;
	},
};

// What is to do for the men of a play over the next step of it from `t` (see
// men.ts moverAhead), a bit at a time.
export const nflSelvesAhead = (
	play: Play | undefined,
	bodies: Bodies,
	t: number,
	cut = false,
): (() => void)[] => {
	if (!play?.nfl) {
		return [];
	}
	const tl = toldOf(play, bodies);
	return moverAhead(
		GAME,
		tl,
		[...tl.tracks.keys()].filter((pid) => bodies.has(pid)),
		t,
		cut,
	);
};

// A man who is all his own: what the play has him as is worked out only so often
// (ms), nothing of it being seen but what he has on his head and in his hands.
const AS_WAS_MS = 100;
type AsWas = {
	from: number;
	st: FieldPlayerState;
	own: PlayerState;
};
// Him at `t`, as he was a moment ago but for where he is (see evaluate.ts
// momentAt) - or nothing, if the play has a hand in him yet.
export const nflAsWas = (
	play: Play,
	pid: number,
	t: number,
): FieldPlayerState | undefined => {
	const tl = plays.get(play);
	const was = tl?.asWas.get(pid);
	if (!was || t < was.from || t >= was.from + AS_WAS_MS) {
		return undefined;
	}
	const me = selfOf(tl!, pid, t);
	if (!me || me.w < 1) {
		return undefined;
	}
	was.st = { ...was.st, x: me.x, y: me.y };
	return was.st;
};
// (Asked for more than once of one moment.)
const selfOf = (tl: Told, pid: number, t: number) => {
	const had = tl.selves.get(pid);
	if (had?.t === t) {
		return had.is;
	}
	const is = selfAt(tl, pid, t);
	tl.selves.set(pid, { t, is });
	return is;
};

// (His head round from his chest, no further than this, degrees.)
const LOOK_MOST = 70;
const turned = (a: number) =>
	(((((a * 180) / Math.PI + 180) % 360) + 360) % 360) - 180;
// The play's man at `t` as the engine has him (see gridiron.ts), moving himself
// as much as he does then.
export const nflSelf = (
	play: Play | undefined,
	st: FieldPlayerState,
	body: Body,
	t: number,
	eyes?: Pt,
): PlayerState => {
	const tl = play && plays.get(play);
	const man = tl?.tracks.get(st.id) as Man | undefined;
	const me = man && selfOf(tl!, st.id, t);
	if (!me) {
		return gridironState(st, body);
	}
	const all = me.w >= 1;
	const was = tl!.asWas.get(st.id);
	const known = was?.st === st ? was.own : undefined;
	const own = known ?? gridironState(st, body);
	if (all && !known) {
		tl!.asWas.set(st.id, { from: t, st, own });
	}
	// (Only partly his own: from where the play has him.)
	const part = all ? me : (selfAt(tl!, st.id, t, own) ?? me);
	const at = all ? { ...own, x: me.x, y: me.y, yaw: me.yaw } : own;
	const to = eyes
		? Math.atan2(eyes.y - at.y, eyes.x - at.x)
		: facesIn(play!, man!.part, t);
	const look = turned(to - at.yaw) + trunkOf(part.j).twist;
	const moved = movedSelf(part.j, part.w);
	return {
		...at,
		look:
			(own.look ?? 0) * (1 - part.w) +
			Math.max(-LOOK_MOST, Math.min(LOOK_MOST, look)) * part.w,
		moved,
		posed: movedOnto({ ...own.posed!, feetAt: undefined }, moved, at),
	};
};
