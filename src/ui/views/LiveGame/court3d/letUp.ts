import {
	attackDir,
	COURT_H,
	COURT_W,
	dist,
	inPlay,
	type Pt,
	rimX,
	type Side,
} from "./geometry.ts";
import { type Greeting, standsFor, stoodTo } from "./mingle.ts";
import { bodyOf } from "./poses.ts";
import { hash01 } from "./hash01.ts";

// THE GAME DECIDED, AND ONLY THE CLOCK LEFT TO RUN. The side with it far
// enough ahead, nobody goes on playing: the man with the ball walks it up,
// stops a few steps over half court out toward a sideline and bounces it, up
// straight, looking round; the man on him leaves him to it; the other eight
// wander - most of them down toward that end, some stopped where they were
// when it was given up, two of them side by side with a word. Nobody is in a
// stance, nobody runs.
//
// When it is given up, and where and how fast they go then, are the NBA's:
// the last trips of 81 games tracked (SportVU), 33 of them run out - and how
// they carry themselves, off the ends of three games on TV. A side well
// ahead or behind plays its trips before that one as hard as any other
// (the same pace and the same room on the ball, to half a foot): it is the
// last of it that nobody plays.
//
// One way through it for the ten of them, a tenth of a second at a time, out
// of where each is and how he is going as it is given up - whoever stages it
// (the director, for where it leaves them; the floor, for the way itself -
// see floor/inGame.ts).

// THE SECONDS LEFT it is given up with, by how far ahead the side with the
// ball is - under the first of these, it is played out.
const GIVEN_UP: [number, number][] = [
	[4, 5.5],
	[5, 7],
	[8, 12.5],
	[10, 20],
	[12, 26],
];
// (Behind by as much as that last but one, the ball theirs: the same men, a
// little later.)
const BEHIND_FROM = 10;
const BEHIND_SECS = 12;
// (Some sooner than others.)
const GIVES = 0.2;
export const givenUpAt = (lead: number, seed: number): number => {
	const own = 1 + GIVES * (2 * hash01(seed, 41) - 1);
	if (lead <= -BEHIND_FROM) {
		return BEHIND_SECS * own;
	}
	if (lead < GIVEN_UP[0]![0]) {
		return 0;
	}
	return own * along(GIVEN_UP, lead);
};
const along = (table: [number, number][], x: number): number => {
	let was = table[0]!;
	for (const at of table) {
		if (x <= at[0]) {
			return at[0] === was[0]
				? at[1]
				: was[1] + ((at[1] - was[1]) * (x - was[0])) / (at[0] - was[0]);
		}
		was = at;
	}
	return was[1];
};

export type LetUp = {
	// From when till the horn (ms), whose ball it is, and who has it.
	t0: number;
	t1: number;
	team: Side;
	holder: number;
	seed: number;
	// (Bounced till then: in his hands for the rest of it.)
	held: number;
	// Where the horn finds each: who, x, y.
	to: [number, number, number][];
	// Two of theirs who don't wait for it.
	greets: Greet[];
};
// ONE OF EACH SIDE TOGETHER BEFORE THE HORN, the game over for them already
// (three games on TV: a hand and a word with five to eight seconds on the
// clock): who, and where each stands for it; set off for it, met, and done
// with their hands at it (ms) - then a word, or nothing.
export type Greet = {
	pids: [number, number];
	at: [Pt, Pt];
	// (The way the first of them faces.)
	u: Pt;
	off: number;
	met: number;
	shook: number;
	style: Greeting["style"];
	word: boolean;
};
// Their benches up off their chairs for the last of it, both of them, so long
// before the horn (ms: fourteen seconds, on film).
export const BENCH_UP = 14_000;
// (One in four of them picks it up, with this long to go, ms.)
const PICKS_UP = 0.25;
const PICKED_UP: [number, number] = [2000, 5000];
export const heldFrom = (t0: number, t1: number, seed: number): number =>
	hash01(seed, 43) < PICKS_UP
		? Math.max(
				t0 + 1000,
				t1 - PICKED_UP[0] - hash01(seed, 47) * (PICKED_UP[1] - PICKED_UP[0]),
			)
		: t1;

// (How often, with so long of it at the least, ms; met so long before the
// horn, ms; no farther from each other than this as they set off, feet.)
const GREETS = 0.65;
const GREETS_LEAST = 7500;
const GREETS_MET: [number, number] = [2600, 5200];
const GREETS_FAR = 16;
const GREETS_WALK = 4.2;
const GREETS_EARLY = 1400;
// (Not there for it by then: no nearer than this, feet, this long before.)
const LAST_STEP = 700;
const LAST_STEP_FT = 2.6;
// (Whoever they are: their hands find each other's as they are drawn, their arms
// bent for it with plenty to spare - see embrace.ts.)
const anyBody = bodyOf();
const greetsIn = (
	men: readonly Stroller[],
	ways: Pt[][],
	{ t0, t1, holder, seed }: Pick<LetUp, "t0" | "t1" | "holder" | "seed">,
	// (These two, settled already: only where and how.)
	only?: Greet,
): Greet[] => {
	if (!only && (t1 - t0 < GREETS_LEAST || hash01(seed, 53) >= GREETS)) {
		return [];
	}
	const met =
		t1 - GREETS_MET[0] - hash01(seed, 59) * (GREETS_MET[1] - GREETS_MET[0]);
	const at = (i: number, t: number) =>
		ways[i]![
			Math.max(
				0,
				Math.min(ways[i]!.length - 1, Math.round((t - t0) / LET_UP_STEP)),
			)
		]!;
	let best: Greet | undefined;
	let least = GREETS_FAR;
	men.forEach((a, i) => {
		men.forEach((b, j) => {
			if (
				a.team !== 0 ||
				b.team !== 1 ||
				a.pid === holder ||
				b.pid === holder ||
				(only && (only.pids[0] !== a.pid || only.pids[1] !== b.pid))
			) {
				return;
			}
			const d0 = dist(at(i, met - 2000), at(j, met - 2000));
			const off = Math.max(
				t0 + 500,
				met - GREETS_EARLY - ((d0 / 2 + 2) / GREETS_WALK) * 1000,
			);
			const A = at(i, off);
			const B = at(j, off);
			const d = dist(A, B);
			const M = { x: (A.x + B.x) / 2, y: (A.y + B.y) / 2 };
			if (
				d >= least ||
				(d / 2 + 2) / GREETS_WALK > (met - off) / 1000 ||
				M.y < 5 ||
				M.y > COURT_H - 5 ||
				M.x < 5 ||
				M.x > COURT_W - 5
			) {
				return;
			}
			const r = hash01(a.pid * 13 + b.pid, seed + 61);
			const style = r < 0.3 ? "dapHug" : r < 0.6 ? "dapPat" : "dap";
			const { apart, aside, ms } = standsFor(style, anyBody, anyBody);
			const s = stoodTo(A, B, M, apart, aside);
			least = d;
			best = {
				pids: [a.pid, b.pid],
				at: [s.A, s.B],
				u: s.u,
				off,
				met,
				shook: met + ms,
				style,
				word: style !== "dapHug",
			};
		});
	});
	return best ? [best] : [];
};

export type Stroller = { pid: number; team: Side; at: Pt; v: Pt };

// HOW MUCH OF IT IS TOWARD THE RIM THEY GO AT (feet a second, all of them
// together), by how far from it he is (feet, up the floor): on up it from his
// own end, about as he likes once he is there.
const DOWN_IT: Record<"off" | "def", [number, number][]> = {
	off: [
		[8, -0.2],
		[25, 0.7],
		[35, 1.4],
		[45, 2.2],
		[57, 4],
		[80, 3.4],
	],
	def: [
		[5, -0.1],
		[15, 0.8],
		[25, 1.6],
		[35, 2.6],
		[45, 4.6],
		[80, 4.8],
	],
};
// (Those of each side who stay about where they are.)
const STAYS = { off: 0.34, def: 0.14 };
// And the rest of it wherever: so long at a time (ms), stopped for so many of
// those, so fast else - now and then off somewhere at a jog.
const MIND: [number, number] = [2200, 4200];
const STOPS = 0.2;
const JOGS = 0.92;
const WANDERS: [number, number] = [1.5, 5];
const JOGGING = 8;
// The man with it: so far from the end line's rim, so far off the middle of
// the floor, up there at a walk.
const HIS_DEPTH: [number, number] = [30, 41];
const HIS_WIDE: [number, number] = [13, 21];
const HIS_WALK: [number, number] = [4.6, 7];
// (From back in his own end, no slower than has him over half court in this
// long, s: the eight seconds run on him too.)
const OVER_IN = 5.5;
// (And shifting about there.)
const HIS_SHIFTS: [number, number] = [0.8, 3.6];
const HIS_STOPS = 0.3;
// Room each leaves the next, and a man of theirs the man with it (feet).
const ROOM = 4.4;
const HIS_ROOM = 14;
// How quickly a man comes to the pace he wants (s) - no harder than this
// (ft/s, a second).
const COMES_TO = 0.6;
const EASY = 9;
// (Late for where the horn is to find him: this much quicker for it, at the
// most, ft/s.)
const MAKES_UP = 2.2;
// (From one mind to the next over this much of it: round to it, not there and
// then.)
const TURNS = 0.45;
export const LET_UP_STEP = 100;
// (Written over for each asked of: see mindOf.)
const MIND_NOW = { cx: 0, cy: 0, less: 1 };

// All of it, from where the ten of them are as it is given up.
export const letUpFrom = (
	men: readonly Stroller[],
	how: Omit<LetUp, "to" | "held" | "greets">,
): LetUp => {
	let ways = waysOf(men, how);
	const greets = greetsIn(men, ways, how);
	if (greets.length > 0) {
		ways = waysOf(men, how, undefined, undefined, greets);
	}
	return {
		...how,
		held: heldFrom(how.t0, how.t1, how.seed),
		to: men.map((m, i) => {
			const { x, y } = ways[i]!.at(-1)!;
			return [m.pid, x, y];
		}),
		greets,
	};
};

// Each man's way from t0 to t1: where he is every LET_UP_STEP, and at t1.
// (`to`: where the horn is to find each, `settled` who is to meet before it -
// the director's; `met`, those who do, put in it.)
export const letUpWays = (
	men: readonly Stroller[],
	how: Pick<LetUp, "t0" | "t1" | "team" | "holder" | "seed">,
	to: LetUp["to"],
	settled: readonly Greet[],
	met: Greet[],
): Pt[][] => {
	const lean = men.map(() => ({ x: 0, y: 0 }));
	const ways = waysOf(men, how, lean, to);
	for (const g of settled) {
		met.push(...greetsIn(men, ways, how, g));
	}
	return met.length > 0 ? waysOf(men, how, lean, undefined, met) : ways;
};
// (`greets`: those who meet on the way - any who can't be there in time from
// where they really are taken out of it. `wind`: how much each leans to where
// the horn is to find him - to `to`, worked out here.)
const waysOf = (
	men: readonly Stroller[],
	{
		t0,
		t1,
		team,
		holder,
		seed,
	}: Pick<LetUp, "t0" | "t1" | "team" | "holder" | "seed">,
	wind = men.map(() => ({ x: 0, y: 0 })),
	to?: LetUp["to"],
	greets: Greet[] = [],
): Pt[][] => {
	const steps = Math.max(1, Math.ceil((t1 - t0) / LET_UP_STEP - 1e-6));
	const rim = rimX(team);
	const dir = attackDir(team);
	const depthAt = (x: number) => (rim - x) * dir;
	const between = ([a, b]: [number, number], u: number) => a + (b - a) * u;
	const minds = men.map((m) => {
		const u = (k: number) => hash01(m.pid * 13 + k, seed);
		if (m.pid === holder) {
			// (Out to the side of the floor he is on.)
			const side = m.at.y + m.v.y - 25 >= 0 ? 1 : -1;
			return {
				goal: {
					x: rim - dir * between(HIS_DEPTH, u(1)),
					y: 25 + side * between(HIS_WIDE, u(2)),
				},
				walk: Math.max(
					between(HIS_WALK, u(3)),
					(depthAt(m.at.x) - depthAt(COURT_W / 2)) / OVER_IN,
				),
				keen: 1,
				long: between(MIND, u(4)),
				from: u(5),
			};
		}
		const s = m.team === team ? "off" : "def";
		return {
			goal: undefined,
			walk: 0,
			// (The rest going the more, for all of them to come to that.)
			keen: u(1) < STAYS[s] ? 0 : 1 / (1 - STAYS[s]),
			long: between(MIND, u(4)),
			from: u(5),
		};
	});
	// (What he is of a mind to do the n'th while of it: which way and how
	// fast, and how much of his way up the floor he goes with it.)
	const mindOf = (m: Stroller, own: (typeof minds)[number], n: number) => {
		const a = 2 * Math.PI * hash01(m.pid * 17 + n, seed + 5);
		const how = hash01(m.pid * 19 + n, seed + 7);
		const stopped = how < (own.goal ? HIS_STOPS : STOPS);
		const go = stopped
			? 0
			: own.goal
				? between(HIS_SHIFTS, how)
				: how > JOGS
					? JOGGING
					: between(WANDERS, (how - STOPS) / (JOGS - STOPS));
		MIND_NOW.cx = Math.cos(a) * go;
		MIND_NOW.cy = Math.sin(a) * go;
		MIND_NOW.less = stopped ? 0.35 : 1;
	};
	const walked = (): Pt[][] => {
		const out: Pt[][] = men.map((m) => [{ ...m.at }]);
		const p = men.map((m) => ({ ...m.at }));
		const v = men.map((m) => ({ ...m.v }));
		const lastStep = new Map<number, Pt>();
		for (let k = 1; k <= steps; k++) {
			const at = Math.min(t1 - t0, k * LET_UP_STEP);
			const dt = (at - (k - 1) * LET_UP_STEP) / 1000;
			const want = men.map((m, i) => {
				const own = minds[i]!;
				const P = p[i]!;
				const beat = at / own.long + own.from;
				const n = Math.floor(beat);
				const over = Math.max(0, (beat - n - 1 + TURNS) / TURNS);
				mindOf(m, own, n);
				if (over > 0) {
					const { cx, cy, less } = MIND_NOW;
					mindOf(m, own, n + 1);
					const u = over * over * (3 - 2 * over);
					MIND_NOW.cx = cx + (MIND_NOW.cx - cx) * u;
					MIND_NOW.cy = cy + (MIND_NOW.cy - cy) * u;
					MIND_NOW.less = less + (MIND_NOW.less - less) * u;
				}
				const { cx, cy, less } = MIND_NOW;
				let x: number;
				let y: number;
				const g = greets.find((q) => q.pids.includes(m.pid));
				if (g && t0 + at >= g.off) {
					// (Over to him: there as the other is.)
					const S = g.at[g.pids[0] === m.pid ? 0 : 1];
					const left = Math.max(0.35, (g.met - t0 - at) / 1000);
					const dx = S.x - P.x;
					const dy = S.y - P.y;
					const go = Math.min(GREETS_WALK * 1.25, Math.hypot(dx, dy) / left);
					const d = Math.max(0.01, Math.hypot(dx, dy));
					return { x: (dx / d) * go, y: (dy / d) * go };
				}
				if (own.goal) {
					const gx = own.goal.x - P.x;
					const gy = own.goal.y - P.y;
					const far = Math.hypot(gx, gy);
					const go = Math.min(own.walk, far / 1.5);
					const shifts = Math.min(1, Math.max(0, (9 - far) / 4));
					x = (far > 0.5 ? (gx / far) * go : 0) + cx * shifts;
					y = (far > 0.5 ? (gy / far) * go : 0) + cy * shifts;
				} else {
					const s = m.team === team ? "off" : "def";
					const on = along(DOWN_IT[s], depthAt(P.x)) * own.keen;
					x = dir * on * less + cx;
					y = cy;
				}
				// (Off the lines, and off each other.)
				x += Math.max(0, 5 - P.x) - Math.max(0, P.x - (COURT_W - 5));
				y += Math.max(0, 5 - P.y) - Math.max(0, P.y - 45);
				for (let j = 0; j < men.length; j++) {
					if (j === i) {
						continue;
					}
					const Q = p[j]!;
					const dx = P.x - Q.x;
					const dy = P.y - Q.y;
					const d = Math.max(0.1, Math.hypot(dx, dy));
					const his = men[j]!.pid === holder && m.team !== team;
					const room = his ? HIS_ROOM : ROOM;
					// (He walks where he likes: the rest give him the room.)
					if (d < room && m.pid !== holder) {
						const push = ((room - d) / room) * (d < 3 ? 8 : 4);
						x += (dx / d) * push;
						y += (dy / d) * push;
					} else if (d < 3.5) {
						x += (dx / d) * 2;
						y += (dy / d) * 2;
					}
				}
				return { x: x + wind[i]!.x, y: y + wind[i]!.y };
			});
			men.forEach((_, i) => {
				const V = v[i]!;
				const W = want[i]!;
				let ax = (W.x - V.x) / COMES_TO;
				let ay = (W.y - V.y) / COMES_TO;
				const a = Math.hypot(ax, ay);
				if (a > EASY) {
					ax *= EASY / a;
					ay *= EASY / a;
				}
				V.x += ax * dt;
				V.y += ay * dt;
				// (Off the floor - he threw it in - he walks in from there.)
				const F0 = p[i]!;
				const on = inPlay(F0);
				let P = inPlay({ x: F0.x + V.x * dt, y: F0.y + V.y * dt });
				if (on.x !== F0.x || on.y !== F0.y) {
					P = { x: F0.x + V.x * dt, y: F0.y + V.y * dt };
				}
				const pid = men[i]!.pid;
				const g = greets.find((q) => q.pids.includes(pid));
				const left = g ? g.met - t0 - at : Infinity;
				if (g && left < LAST_STEP) {
					// (His last step in to the very spot, and stood there.)
					const S = g.at[g.pids[0] === pid ? 0 : 1];
					let F = lastStep.get(pid);
					if (!F) {
						F = p[i]!;
						lastStep.set(pid, F);
						if (dist(F, S) > LAST_STEP_FT) {
							missed.add(g);
						}
					}
					const u = Math.min(1, 1 - left / LAST_STEP);
					const e = u * (2 - u);
					P = { x: F.x + (S.x - F.x) * e, y: F.y + (S.y - F.y) * e };
					V.x = 0;
					V.y = 0;
				}
				p[i] = P;
				out[i]!.push({ ...P });
			});
		}
		return out;
	};
	const missed = new Set<Greet>();
	const goes = () => {
		let out = walked();
		if (missed.size > 0) {
			for (const g of missed) {
				greets.splice(greets.indexOf(g), 1);
			}
			missed.clear();
			out = walked();
		}
		return out;
	};
	let ways = goes();
	if (to) {
		// (To where the horn is to find each, as near as that takes him no
		// quicker than he would: leaned on a little all the way there.)
		const secs = Math.max(0.5, (t1 - t0) / 1000 - COMES_TO);
		for (let n = 0; n < 2; n++) {
			men.forEach((m, i) => {
				const goal = to.find((q) => q[0] === m.pid);
				if (!goal) {
					return;
				}
				const end = ways[i]!.at(-1)!;
				const w = wind[i]!;
				w.x += (goal[1] - end.x) / secs;
				w.y += (goal[2] - end.y) / secs;
				const most = Math.hypot(w.x, w.y);
				if (most > MAKES_UP) {
					w.x *= MAKES_UP / most;
					w.y *= MAKES_UP / most;
				}
			});
			ways = goes();
		}
	}
	return ways;
};
