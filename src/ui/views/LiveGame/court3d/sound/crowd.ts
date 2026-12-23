import type { Call, CourtTimeline } from "../director.ts";
import { endSpotAt, floorSpotOf, seatsAt, tensionAt } from "../evaluate.ts";
import { lastT0 } from "../dribbleClock.ts";
import { hash01 } from "./mix.ts";
import { rimPt, type Side, switchedAt, withBaskets } from "../geometry.ts";
import { inBreak } from "../reviews.ts";
import { TITLE_AT } from "../titleTimes.ts";
import { downsOf, intoSeatsHard } from "./contact.ts";
import { LINE_LET_GO, stopAt } from "./stops.ts";

// THE CROWD: how loud the building is and what it lets out, from what the
// game already knows - how tense it is late (the timeline's tension), how
// many are still in their seats, who scored and how, the calls, a run - and
// nothing it decides. Two crowds: the home fans, nearly all of it, and the
// road fans in a corner. The same for the device playing it (see
// engine.ts) and a film made of it.

// OUT ON THE BREAK: the home side has just got the ball and is on its way
// with it, and next to nobody is back - the building sees it coming, and is
// up before the shot is. Read off where everybody is (every so often, ms,
// for the first few seconds they have it): the ball past the middle and
// going at least so fast (feet a second) at a rim this near (feet), no more
// than so many of the other side nearer it than the ball is. (Whether it goes
// in or not, the same. The ball where the man with it is, or the one it is on
// its way to.)
const RUSH_EVERY = 500;
const RUSH_FROM = 1000;
const RUSH_TILL = 5000;
const RUSH_PACE = 13;
const RUSH_NEAR = 45;
const RUSH_BACK = 1;
const RUSH_MOST = 3500;
const withBallAt = (tl: CourtTimeline, t: number) => {
	for (let k = Math.max(0, lastT0(tl.ball, t)); k < tl.ball.length; k++) {
		const s = tl.ball[k]!;
		if (s.kind === "hold") {
			const tr = tl.tracks.get(s.pid);
			return tr && floorSpotOf(tr, t);
		}
	}
};
const rushesOf = (tl: CourtTimeline, flights: Flight[]): [number, number][] => {
	const out: [number, number][] = [];
	const them = [...tl.tracks.values()].filter((tr) => tr.team !== HOME);
	for (const [k, [t0, side]] of tl.poss.entries()) {
		if (side !== HOME || k === 0) {
			continue;
		}
		const over = Math.min(tl.poss[k + 1]?.[0] ?? tl.end, t0 + RUSH_TILL);
		let was: number | undefined;
		for (let t = t0 + RUSH_FROM - RUSH_EVERY; t < over; t += RUSH_EVERY) {
			const rim = withBaskets(switchedAt(tl, t), () => rimPt(HOME));
			const ball = withBallAt(tl, t);
			if (!ball) {
				was = undefined;
				continue;
			}
			const far = Math.hypot(ball.x - rim.x, ball.y - rim.y);
			const pace = was === undefined ? 0 : ((was - far) * 1000) / RUSH_EVERY;
			was = far;
			if (pace < RUSH_PACE || far > RUSH_NEAR) {
				continue;
			}
			const back = them.filter((tr) => {
				const p = floorSpotOf(tr, t);
				return p && Math.hypot(p.x - rim.x, p.y - rim.y) < far;
			}).length;
			if (back <= RUSH_BACK) {
				const shot = flights.find((f) => f.t0 >= t)?.t0 ?? Infinity;
				out.push([t, Math.min(shot + 500, t + RUSH_MOST)]);
				break;
			}
		}
	}
	return out;
};

// The home side, as the 3D court lays the teams out.
export const HOME: Side = 1;

export type ReactionKind =
	| "cheer"
	| "roar"
	| "groan"
	| "ooh"
	| "boo"
	| "applause"
	// A few of them near a microphone, not the building.
	| "fans";

export type Reaction = {
	t: number;
	kind: ReactionKind;
	// The home fans, or the road fans' few.
	home: boolean;
	// How big (0 to 1).
	size: number;
	// Those sat here, not the building (along the floor and across it, feet).
	at?: { x: number; y: number };
};

// The building's night: a playoff game is louder from the tip; a building
// half empty thinner.
export type CrowdNight = {
	playoffs: boolean;
	full: number;
	// Nobody in the building (a scrimmage in the team's own gym - see
	// teamDay/gymGame.ts): no crowd, no music - the floor alone.
	empty?: boolean;
	// Which building it is, for its own sound (see arena.ts).
	arena?: string;
};

// A shot up in the air: from when he lets it go to when it is decided at
// the rim, and whose. (A pass into a play at the rim - see physics.ts.)
// (`three`: from out past where the arc is nearest the rim.)
export type Flight = {
	t0: number;
	t1: number;
	team: Side;
	made: boolean;
	three: boolean;
	// Where he let it go.
	from?: { x: number; y: number };
	// How many times it hit the iron or the glass before it was decided.
	touches: number;
	// From the line.
	free: boolean;
	// Whose shot.
	pid?: number;
};
const THREE_FROM = 22;

// Which side has the ball at t.
export const possAt = (tl: CourtTimeline, t: number): Side | undefined => {
	const p = tl.poss;
	let lo = 0;
	let hi = p.length - 1;
	let k = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (p[mid]![0] <= t) {
			k = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return k >= 0 ? p[k]![1] : undefined;
};

// A basket's cheer comes this soon after the ball is decided at the rim.
const MADE_WITHIN = 1500;

// A BASKET, AS THE FANS TAKE IT (how big their reaction, 0 to 1): a plain
// one, a big one (a three, a slam, one through contact - the court's roar),
// and each bigger late in a close one - the home fans', and the road fans'
// as much for theirs (fewer of them: see score.ts).
const BASKET = 0.6;
const BASKET_BIG = 0.8;
const BASKET_SLAM = 0.1;
const BASKET_LATE = 0.3;
const basketSize = (big: boolean, dunk: boolean, late: number): number =>
	Math.min(
		1,
		(big ? BASKET_BIG + (dunk ? BASKET_SLAM : 0) : BASKET) + BASKET_LATE * late,
	);

const flightsOf = (tl: CourtTimeline): Flight[] => {
	const out: Flight[] = [];
	const cheers = tl.fx.filter((f) => f.kind === "cheer");
	// (A free throw that goes has no cheer of its own: only its net.)
	const nets = tl.fx.filter((f) => f.kind === "swish").map((f) => f.t);
	const lines = tl.beats.filter((b) => b.type === "ft" || b.type === "missFt");
	const clanks = tl.fx.filter((f) => f.kind === "clank").map((f) => f.t);
	for (let i = 0; i + 1 < tl.ball.length; i++) {
		const a = tl.ball[i]!;
		const b = tl.ball[i + 1]!;
		if (a.kind !== "fly" || b.kind !== "path" || b.t0 !== a.t1) {
			continue;
		}
		const team = possAt(tl, a.t0);
		if (team === undefined) {
			continue;
		}
		const made =
			nets.some((t) => t >= a.t0 && t <= b.t1 + 100) ||
			cheers.some(
				(c) => c.team === team && c.t >= a.t0 && c.t <= b.t1 + MADE_WITHIN,
			);
		const from = endSpotAt(tl, a.from, a.t0);
		const rim = withBaskets(switchedAt(tl, a.t0), () => rimPt(team));
		const three =
			!!from && Math.hypot(from.x - rim.x, from.y - rim.y) >= THREE_FROM;
		const touches = clanks.filter((t) => t >= a.t1 && t <= b.t1).length;
		out.push({
			t0: a.t0,
			t1: b.t1,
			team,
			made,
			three,
			from,
			touches,
			pid: "pid" in a.from ? a.from.pid : undefined,
			free: lines.some((l) => a.t0 >= l.preStart && a.t0 <= l.end),
		});
	}
	return out;
};

// WHEN IT IS WON, and by whom: at the horn that ends it - the building doesn't
// wait for anything said after it - or, a shot still up as it went, as that
// comes down.
export type Won = { t: number; home: boolean };
const HORN_BEFORE = 5000;
const wonOf = (tl: CourtTimeline, flights: Flight[]): Won | undefined => {
	const over = tl.beats.findLast((b) => b.type === "gameOver")?.actionStart;
	const cheer =
		over !== undefined &&
		tl.fx.find(
			(f) => f.kind === "cheer" && f.t >= over && f.team !== undefined,
		);
	if (over === undefined || !cheer) {
		return undefined;
	}
	const horn = tl.beats.findLast((b) => b.type === "endOfPeriod")?.actionStart;
	let t =
		horn !== undefined && horn < over && over - horn < HORN_BEFORE
			? horn
			: over;
	for (const f of flights) {
		if (f.t0 < t && f.t1 > t && f.t1 < over) {
			t = f.t1;
		}
	}
	return { t, home: cheer.team === HOME };
};

// A CALL, AS THE FANS TAKE IT: one against their own side (the ball to the
// road team) they let the officials hear about - a foul most; one the road
// team brought on itself, the ball to them, they like - the shot clock run
// out on the road team, their defense held all of it, the most. How big
// (0 to 1), and so much bigger late in a close one.
const AGAINST_HOME: Partial<Record<Call, number>> = {
	foul: 0.3,
	shootingFoul: 0.3,
	andOne: 0.3,
	offensive: 0.3,
	travel: 0.25,
};
const FOR_HOME: Partial<Record<Call, number>> = {
	offensive: 0.5,
	travel: 0.35,
	clock: 0.6,
};
const CALL_LATE = 0.4;
const TOLD_TURNED = 0.65;
const TOLD_STANDS = 0.4;
// A STEAL: the building up as the ball goes the other way - theirs a
// roar, the road team's a groan.
const STEAL_HOME = 0.75;
const STEAL_ROAD = 0.3;
// (Who has the ball this long after a steal.)
const STEAL_AFTER = 400;
// A MISS AS THE FANS TAKE IT: a home three that doesn't go - the building
// let down after it went up with the shot; one that rattled round the iron
// and out, an "ooh"; late in a close one any home miss a groan, and a road
// team's a cheer of relief.
const MISS_THREE = 0.2;
const MISS_RATTLED = 0.4;
const RATTLES = 2;
// AT THE LINE: the home side's that goes, a hand; the road team's that
// doesn't, a cheer.
const LINE_MADE = 0.3;
const LINE_MISSED = 0.4;

// A FEW OF THE HOME FANS, heard over the rest: on so many of their baskets,
// and in so many possessions for no reason but the game.
const POCKET_BASKET = 0.35;
const POCKET_PLAY = 0.2;
const pocket = (t: number): Reaction => ({
	t,
	kind: "fans",
	home: true,
	size: 0.25 + 0.4 * hash01(t, 75),
});

// A MAN GOING DOWN HARD, as they see it: an "ooh" - so much the bigger the
// harder he lands, and more for one of theirs put down there on his own two
// feet. One gone in among them, those he lands on; and a hand for a man of
// theirs who went after it.
const DOWN_OOH = [0.2, 0.5] as const;
const DOWN_THEIRS = 0.2;
const SEATS_OOH = 0.6;
const HUSTLE = 0.45;
// (Nothing for it if they are at something already, this near it, ms.)
const TAKEN = [700, 500] as const;
// Slammed on by the road team, one of theirs under it: they can't help it.
const POSTER_OOH = 0.55;
// ASKED FOR MORE by one of theirs, his arms going up and down (or by one of
// the others: told what they think of him).
const ASKS = /crowdUp|raiseRoof/;
const ASKED = 0.4;
const ASKED_AFTER = 450;
// HURT: hushed while he is down, and a hand for him as he gets up, whosever.
const HURT_UP = 0.5;
// The play up on the big screen while the officials look at it: everybody has
// seen what it was, this far into it, before they are told.
const SHOWN = 0.45;
const SHOWN_SIZE = 0.3;
// THE TROPHY: given to them, and lifted.
const GIVEN = 0.7;
// The road fans who came to see it won, at it again this often (ms).
const ROAD_AGAIN = 3400;

const reactionsOf = (
	tl: CourtTimeline,
	flights: Flight[],
	won: Won | undefined,
): Reaction[] => {
	const out: Reaction[] = [];
	const over = won?.t;
	const tense = (t: number) => tensionAt(tl, t);
	for (const f of tl.fx) {
		const home = f.team === HOME;
		const late = tense(f.t);
		switch (f.kind) {
			case "cheer": {
				if (over !== undefined && f.t >= over) {
					break;
				}
				// A big one (a roar at the same moment) is the roar's.
				const big = tl.fx.some(
					(r) =>
						r.kind === "roar" && r.team === f.team && Math.abs(r.t - f.t) < 400,
				);
				if (big) {
					break;
				}
				out.push({
					t: f.t,
					kind: home ? "cheer" : "fans",
					home,
					size: basketSize(false, false, late),
				});
				if (home && hash01(f.t, 71) < POCKET_BASKET) {
					out.push(pocket(f.t + 300 + 900 * hash01(f.t, 72)));
				}
				break;
			}
			case "roar": {
				if (over !== undefined && f.t >= over) {
					// (The horn's is its own: below. The trophy lifted, theirs.)
					if (f.t > over + WON_FOR) {
						out.push({
							t: f.t,
							kind: home ? "roar" : "fans",
							home,
							size: 1,
						});
					}
					break;
				}
				// (The road fans' few, not the building's roar.)
				out.push({
					t: f.t,
					kind: home ? "roar" : "fans",
					home,
					size: basketSize(true, f.what === "dunk", late),
				});
				// A big one from the road team late: the home fans let out a
				// groan - then the building goes quiet (see levelAt).
				if (!home && late > 0) {
					out.push({
						t: f.t + 150,
						kind: "groan",
						home: true,
						size: 0.3 + 0.3 * late,
					});
				}
				break;
			}
			case "block":
				out.push({ t: f.t, kind: "ooh", home: true, size: home ? 0.7 : 0.45 });
				if (home) {
					out.push({
						t: f.t + 250,
						kind: "cheer",
						home: true,
						size: 0.5 + 0.3 * late,
					});
				}
				break;
			case "whistle": {
				if (!f.call || f.team === undefined) {
					break;
				}
				const size = (f.team === HOME ? FOR_HOME : AGAINST_HOME)[f.call];
				if (size !== undefined) {
					out.push({
						t: f.t + (f.team === HOME ? 200 : 300),
						kind: f.team === HOME ? "cheer" : "boo",
						home: true,
						size: Math.min(1, size + CALL_LATE * late),
					});
				}
				break;
			}
			case "dunk":
				if (f.on !== undefined && tl.tracks.get(f.on)?.team === HOME) {
					out.push({ t: f.t + 120, kind: "ooh", home: true, size: POSTER_OOH });
				}
				break;
			default:
				break;
		}
	}
	// THE FINAL HORN: the building up for a home win, the road fans for theirs
	// while the rest sit stunned.
	if (won?.home) {
		out.push(
			{ t: won.t + 100, kind: "roar", home: true, size: 1 },
			{ t: won.t + 1700, kind: "applause", home: true, size: 0.8 },
		);
	} else if (won) {
		out.push(
			{ t: won.t + 100, kind: "fans", home: false, size: 1 },
			{ t: won.t + 1500, kind: "fans", home: false, size: 0.8 },
			{ t: won.t + 100, kind: "groan", home: true, size: 0.5 },
		);
		// (A title: they don't stop.)
		for (
			let t = won.t + ROAD_AGAIN;
			tl.title && t < tl.title.t0 - 500;
			t += ROAD_AGAIN * (0.8 + 0.5 * hash01(t, 76))
		) {
			out.push({ t, kind: "fans", home: false, size: 0.7 });
		}
	}
	if (won && tl.title) {
		out.push({
			t: tl.title.t0 + TITLE_AT.give,
			kind: won.home ? "cheer" : "fans",
			home: won.home,
			size: GIVEN,
		});
	}
	// Somebody near a microphone on at them as they play.
	for (const [t] of tl.poss) {
		if (hash01(t, 73) < POCKET_PLAY && (over === undefined || t < over)) {
			out.push(pocket(t + 1500 + 6000 * hash01(t, 74)));
		}
	}
	// A call looked at again, as they are told: theirs, all the more if it
	// was the other way to begin with - or not.
	for (const r of tl.reviews ?? []) {
		if (inBreak(r) || r.team === undefined) {
			continue;
		}
		const late = tense(r.told);
		out.push({
			t: r.t0 + (r.told - r.t0) * SHOWN,
			kind: r.team === HOME ? "cheer" : "groan",
			home: true,
			size: SHOWN_SIZE + 0.3 * late,
		});
		const turned = r.first !== undefined && r.first !== r.team;
		out.push({
			t: r.told + 250,
			kind: r.team === HOME ? (turned ? "roar" : "cheer") : "boo",
			home: true,
			size: Math.min(1, (turned ? TOLD_TURNED : TOLD_STANDS) + 0.3 * late),
		});
	}
	// The ball stolen.
	for (const b of tl.beats) {
		if (b.type !== "stl") {
			continue;
		}
		const team = possAt(tl, b.actionStart + STEAL_AFTER);
		if (team === undefined || (over !== undefined && b.actionStart >= over)) {
			continue;
		}
		const late = tense(b.actionStart);
		out.push(
			team === HOME
				? {
						t: b.actionStart,
						kind: "roar",
						home: true,
						size: Math.min(1, STEAL_HOME + 0.25 * late),
					}
				: {
						t: b.actionStart,
						kind: "groan",
						home: true,
						size: STEAL_ROAD + 0.3 * late,
					},
		);
	}
	// A free throw, and a miss.
	for (const fl of flights) {
		const late = tense(fl.t1);
		if (fl.made) {
			if (fl.free && fl.team === HOME) {
				out.push({
					t: fl.t1,
					kind: late > 0 ? "cheer" : "applause",
					home: true,
					size: LINE_MADE + 0.35 * late,
				});
			}
			continue;
		}
		if (fl.team === HOME) {
			if (fl.touches >= RATTLES && (fl.three || late > 0)) {
				out.push({
					t: fl.t1,
					kind: "ooh",
					home: true,
					size: Math.min(1, MISS_RATTLED + 0.35 * late),
				});
			} else if (fl.three || late > 0) {
				out.push({
					t: fl.t1,
					kind: "groan",
					home: true,
					size: (fl.three ? MISS_THREE : 0.25) + 0.35 * late,
				});
			}
		} else if (late > 0 || fl.free) {
			// (All that noise at him, and it worked.)
			out.push({
				t: fl.t1,
				kind: "cheer",
				home: true,
				size: (fl.free ? LINE_MISSED : 0.3) + 0.35 * late,
			});
		}
	}
	// THE MEN THEMSELVES: down hard, in among them, hurt, asking for more.
	const busy = out.map((x) => x.t).sort((a, b) => a - b);
	const free = (t: number) =>
		(over === undefined || t < over) &&
		!busy.some((b) => b > t - TAKEN[0] && b < t + TAKEN[1]);
	for (const tr of tl.tracks.values()) {
		const theirs = tr.team === HOME;
		for (const a of tr.acts) {
			const down = downsOf(a).find((d) => d.on === "hips");
			if (down && free(a.t0 + down.at)) {
				out.push({
					t: a.t0 + down.at,
					kind: "ooh",
					home: true,
					size:
						DOWN_OOH[0] +
						(DOWN_OOH[1] - DOWN_OOH[0]) * down.hard +
						(theirs ? 0 : DOWN_THEIRS),
				});
			}
		}
		const asks = [
			...tr.arms.map((g) => ({ t0: g.t0, anim: g.anim })),
			...tr.acts,
		].filter((g) => g.anim && ASKS.test(g.anim));
		for (const g of asks) {
			const t = g.t0 + ASKED_AFTER;
			if (over === undefined || t < over) {
				out.push({
					t,
					kind: theirs ? "cheer" : "boo",
					home: true,
					size: ASKED,
				});
			}
		}
	}
	for (const c of tl.chases ?? []) {
		if (c.seats) {
			out.push({
				t: c.there,
				kind: "ooh",
				home: true,
				size: SEATS_OOH * intoSeatsHard(tl, c),
				at: c.at,
			});
		}
		if (tl.tracks.get(c.pid)?.team === HOME) {
			out.push({ t: c.t1, kind: "applause", home: true, size: HUSTLE });
		}
	}
	for (const h of tl.hurts ?? []) {
		out.push({ t: h.t1, kind: "applause", home: true, size: HURT_UP });
	}
	out.sort((a, b) => a.t - b.t);
	return out;
};

// THE HOME FANS' LEVEL over the night (0 to 1): what sets the crowd sound's
// layer, from a murmur to the building shaking (see engine.ts).
//
// From the footage: a big home basket brings the place up within a fifth
// of a second, keeps it up about two seconds, and it falls back over the
// next few.
const UP_MS = 200;
const HOLD_MS = 1800;
const DOWN_MS = 3500;
const envelope = (e: number): number =>
	e < 0
		? 0
		: e < UP_MS
			? e / UP_MS
			: e < HOLD_MS
				? 1
				: Math.exp(-(e - HOLD_MS) / DOWN_MS);
// (Long enough after that it no longer counts.)
const REACH_MS = HOLD_MS + DOWN_MS * 4;

// How much each kind lifts the building (a groan or a boo is noise too) -
// its crowd's level, evenly in loudness (see engine.ts bedMix): a home
// basket's cheer all of the building up on it, as the footage has a
// basket (some 5 to 11 dB over the murmur in a full arena, within a fifth
// of a second).
const LIFT: Record<ReactionKind, number> = {
	cheer: 0.55,
	roar: 0.65,
	groan: 0.1,
	ooh: 0.25,
	boo: 0.2,
	applause: 0.2,
	fans: 0,
};

export type Crowd = {
	reactions: Reaction[];
	flights: Flight[];
	// Over, and who has won it (see wonOf).
	won?: Won;
	// The home side's baskets in a row, by when each was.
	run: { t: number; n: number }[];
	// The road team's big ones late: the building goes quiet.
	hush: number[];
	// The breaks (timeouts, between periods): the crowd sits back.
	breaks: [number, number][];
	// The home side out ahead of the defense, from when it is to when the
	// shot goes up, or they are back.
	rushes: [number, number][];
	// A man at the line, from when he gets there to when he lets it go, and
	// whose: the building hushed for its own, loud behind the basket - arms
	// waving - for the road team's.
	lines: { a: number; b: number; home: boolean }[];
};

// (Worked out once a timeline.)
const made = new WeakMap<CourtTimeline, Crowd>();
export const crowdOf = (tl: CourtTimeline): Crowd => {
	let c = made.get(tl);
	if (!c) {
		const flights = flightsOf(tl);
		const won = wonOf(tl, flights);
		const run: { t: number; n: number }[] = [];
		let n = 0;
		const hush: number[] = [];
		for (const f of tl.fx) {
			if (f.kind !== "cheer" || f.team === undefined) {
				continue;
			}
			n = f.team === HOME ? n + 1 : 0;
			run.push({ t: f.t, n });
			if (f.team !== HOME && tensionAt(tl, f.t) > 0) {
				hush.push(f.t);
			}
		}
		const breaks: [number, number][] = (tl.huddles ?? []).map((h) => [
			h.called,
			h.t1,
		]);
		const lines = tl.beats
			.filter((b) => b.type === "ft" || b.type === "missFt")
			.map((b) => ({
				a: b.preStart,
				b: Math.max(b.preStart, b.actionStart - LINE_LET_GO),
				home: possAt(tl, b.actionStart) === HOME,
			}))
			.filter((l) => l.b > l.a);
		c = {
			reactions: reactionsOf(tl, flights, won),
			flights,
			won,
			run,
			hush,
			breaks,
			rushes: rushesOf(tl, flights),
			lines,
		};
		made.set(tl, c);
	}
	return c;
};

// The last of a sorted list at or before t.
const lastAt = <T>(list: T[], t: number, key: (x: T) => number): number => {
	let lo = 0;
	let hi = list.length - 1;
	let k = -1;
	while (lo <= hi) {
		const mid = (lo + hi) >> 1;
		if (key(list[mid]!) <= t) {
			k = mid;
			lo = mid + 1;
		} else {
			hi = mid - 1;
		}
	}
	return k;
};

// The home side's baskets in a row as of t (none since the road team's
// last).
export const runAt = (tl: CourtTimeline, t: number): number => {
	const c = crowdOf(tl);
	const r = lastAt(c.run, t, (x) => x.t);
	return r >= 0 ? c.run[r]!.n : 0;
};

// The last shot let go at or before t.
export const flightAt = (tl: CourtTimeline, t: number): Flight | undefined => {
	const c = crowdOf(tl);
	const k = lastAt(c.flights, t, (x) => x.t0);
	return k >= 0 ? c.flights[k] : undefined;
};

// AT THE LINE (see Crowd's lines): the building comes round to it over so
// long either side (ms).
const LINE_EASE = 700;
const LINE_HUSH = 0.14;
const LINE_NOISE = 0.18;

// A run of home baskets lifts the building a little more with each.
const RUN_STEP = 0.05;
const RUN_MOST = 0.2;
// The shot in the air: up as it goes, the same whether it goes in or not.
const FLIGHT_LIFT = 0.18;
// Out on the break: up over so long (ms), and as long to sit back.
const RUSH_LIFT = 0.22;
const RUSH_EASE = 900;

// The murmur in live play - and how much of it is gone, over so long (ms),
// with the ball dead.
const MURMUR = 0.27;
// A POSSESSION BUILDS: sat back as the ball is brought up, more and more into
// it the longer it goes - from so much of the murmur to so much, over so long
// into it (ms). The ball the other way, and they sit back again over so long.
const STIR: readonly [number, number] = [0.6, 1.35];
const STIR_MS: readonly [number, number] = [2500, 15_000];
const STIR_BACK_MS = 4000;
const stirred = (into: number) =>
	STIR[0] +
	(STIR[1] - STIR[0]) *
		Math.min(1, Math.max(0, (into - STIR_MS[0]) / (STIR_MS[1] - STIR_MS[0])));
const stirAt = (tl: CourtTimeline, t: number): number => {
	const k = lastAt(tl.poss, t, (x) => x[0]);
	if (k < 0) {
		return STIR[0];
	}
	const from = tl.poss[k]![0];
	const now = stirred(t - from);
	const back = (t - from) / STIR_BACK_MS;
	const was = k > 0 && back < 1 ? stirred(from - tl.poss[k - 1]![0]) : 0;
	return was > now ? was + (now - was) * back : now;
};
// (The crowd itself: most of the quiet between plays is the microphones'
// - see mics.ts - and it is at its loudest about a whistle just after it.)
const LULL = 0.3;
const LULL_MS = 8000;
// (A timeout called, they sit down for it over so long - a basket just before
// it still has them up.)
const SIT_MS = 4000;
// (The officials at the monitor: everybody talking about it.)
const REVIEW_BUZZ = 1.25;
// A man down hurt: hushed, this much of it left.
const HURT_HUSH = 0.45;
const HURT_EASE = 1500;
// WON: up on their feet and staying there - a win like any other (from so much
// to so much, over so long, ms), or a title, for all of it. Lost: as good as
// silent, and on their way out.
const WON_FOR = 3000;
const WON_LEVEL = [0.62, 0.36] as const;
const WON_MS = 25_000;
// (While the trophy is given, a little less of it: up again as it is lifted.)
const TITLE_LEVEL = [0.72, 0.5] as const;
const LOST_LEVEL = 0.26;
const LOST_MS = 2500;

export const levelAt = (
	tl: CourtTimeline,
	t: number,
	night: CrowdNight,
): number => {
	const c = crowdOf(tl);
	const late = tensionAt(tl, t);
	let base = MURMUR * stirAt(tl, t) + 0.25 * late + (night.playoffs ? 0.12 : 0);
	// Sat back over a break.
	for (const [a, b] of c.breaks) {
		if (t >= a && t <= b) {
			const sat = Math.min(base, 0.16 + 0.1 * late);
			base += (sat - base) * Math.min(1, (t - a) / SIT_MS);
			break;
		}
	}
	// Between plays, sat back down: quieter the longer nothing goes on.
	const live = base;
	const stop = stopAt(tl, t);
	if (stop && t < stop[1]) {
		base *= 1 - LULL * Math.min(1, (t - stop[0]) / LULL_MS);
	}
	if ((tl.reviews ?? []).some((r) => t > r.t0 && t < r.told && !inBreak(r))) {
		base *= REVIEW_BUZZ;
	}
	for (const h of tl.hurts ?? []) {
		const k = Math.min(1, (t - h.t0) / HURT_EASE, (h.t1 - t) / HURT_EASE);
		if (k > 0) {
			base *= 1 - (1 - HURT_HUSH) * k;
		}
	}
	if (c.won && t >= c.won.t) {
		const e = t - c.won.t;
		base = c.won.home
			? tl.title
				? TITLE_LEVEL[t < tl.title.t0 ? 0 : 1]
				: WON_LEVEL[0] + (WON_LEVEL[1] - WON_LEVEL[0]) * Math.min(1, e / WON_MS)
			: base + (LOST_LEVEL - base) * Math.min(1, e / LOST_MS);
	}
	// A man at the line.
	const ln = lastAt(c.lines, t + LINE_EASE, (x) => x.a);
	if (ln >= 0) {
		const l = c.lines[ln]!;
		const k = Math.min(
			1,
			Math.max(0, (t - l.a + LINE_EASE) / LINE_EASE),
			Math.max(0, (l.b + LINE_EASE - t) / LINE_EASE),
		);
		if (k > 0) {
			base = l.home
				? base * (1 - k) + Math.min(base, LINE_HUSH + 0.06 * late) * k
				: base + (live - base + LINE_NOISE + 0.2 * late) * k;
		}
	}
	// A run going.
	const r = lastAt(c.run, t, (x) => x.t);
	if (r >= 0) {
		base += Math.min(RUN_MOST, RUN_STEP * Math.max(0, c.run[r]!.n - 1));
	}
	// A home shot up late, or any home three, in the air.
	const fl = lastAt(c.flights, t, (x) => x.t0);
	if (fl >= 0) {
		const f = c.flights[fl]!;
		if (f.team === HOME && t <= f.t1 && f.t1 > f.t0) {
			const u = (t - f.t0) / (f.t1 - f.t0);
			base += FLIGHT_LIFT * (0.4 + 0.6 * late) * u;
		}
	}
	// Out on the break, nobody back.
	const ru = lastAt(c.rushes, t, (x) => x[0]);
	if (ru >= 0) {
		const [a, b] = c.rushes[ru]!;
		const k = Math.min((t - a) / RUSH_EASE, 1 - (t - b) / RUSH_EASE);
		if (k > 0) {
			base += RUSH_LIFT * Math.min(1, k);
		}
	}
	// The road team's big one late: quiet for a few seconds.
	const h = lastAt(c.hush, t, (x) => x);
	if (h >= 0 && !(c.won && t >= c.won.t)) {
		base -= 0.25 * envelope(t - c.hush[h]! - 400);
	}
	// What just happened.
	let lift = 0;
	for (let k = lastAt(c.reactions, t, (x) => x.t); k >= 0; k--) {
		const x = c.reactions[k]!;
		if (t - x.t > REACH_MS) {
			break;
		}
		if (x.home && !x.at) {
			lift += LIFT[x.kind] * x.size * envelope(t - x.t);
		}
	}
	// Fewer in the seats: thinner.
	const there = Math.min(seatsAt(tl, t), Math.max(0.2, night.full));
	const level = (base + lift) * (0.45 + 0.55 * there);
	return Math.min(1, Math.max(0, level));
};
