import { between, FIELD_W } from "./geometry.ts";
import type { Align, Offset, OffenseSetName } from "./formations.ts";
import type { Move } from "./poses.ts";

// WHERE THEY LINE UP ON SUNDAYS: formations.ts draws a set the way a coach
// does, every man on the one spot every time. The NFL's tracking (1,860 plays
// as the ball is snapped: see tools/field3d-tape/nflCompare.py) has the same
// sets split wide one play and tight to the line the next, corners up on their
// men or eight yards off, safeties anywhere from ten feet deep to fifty. So the
// drawn spots are moved to where the NFL's are, by the share of plays (AT) that
// have a man there, seeded by the play.
//
// The new 3D only (see FieldInput.nfl).

const AT = [0, 0.1, 0.25, 0.5, 0.75, 0.9, 1] as const;

// THE SET. How often each is lined up in (percent of 15,936 plays of the 2022
// season, theirs told apart by situation): in close, a yard to go, two, third
// and long, third and less, and the rest of them.
type Situation = "close" | "one" | "two" | "long" | "third" | "early";
type Sets = Partial<Record<OffenseSetName, number>>;
const RUN_SETS: Record<Situation, Sets> = {
	close: {
		shotgun: 14,
		trips: 11,
		gunAce: 7,
		gunSplit: 3,
		pistol: 3,
		ace: 33,
		heavy: 18,
		iForm: 9,
	},
	one: {
		shotgun: 11,
		trips: 8,
		gunAce: 6,
		gunSplit: 2,
		pistol: 6,
		singleback: 8,
		ace: 36,
		heavy: 4,
		iForm: 19,
	},
	two: {
		shotgun: 21,
		trips: 18,
		gunAce: 9,
		gunSplit: 4,
		pistol: 7,
		singleback: 12,
		ace: 18,
		iForm: 8,
		empty: 2,
	},
	long: {
		shotgun: 34,
		trips: 28,
		gunAce: 5,
		gunSplit: 4,
		pistol: 2,
		singleback: 13,
		ace: 4,
		iForm: 6,
		empty: 4,
	},
	third: {
		shotgun: 34,
		trips: 26,
		gunAce: 6,
		gunSplit: 4,
		pistol: 5,
		singleback: 14,
		ace: 6,
		iForm: 2,
		empty: 3,
	},
	early: {
		shotgun: 15,
		trips: 11,
		gunAce: 6,
		gunSplit: 4,
		pistol: 7,
		singleback: 26,
		ace: 18,
		iForm: 12,
		empty: 1,
	},
};
const PASS_SETS: Record<Situation, Sets> = {
	close: {
		shotgun: 24,
		trips: 24,
		gunAce: 8,
		gunSplit: 3,
		ace: 21,
		heavy: 8,
		iForm: 8,
		empty: 5,
	},
	one: {
		shotgun: 22,
		trips: 22,
		gunAce: 9,
		gunSplit: 4,
		singleback: 14,
		ace: 15,
		iForm: 7,
		empty: 7,
	},
	two: {
		shotgun: 28,
		trips: 30,
		gunAce: 9,
		gunSplit: 5,
		pistol: 2,
		singleback: 4,
		ace: 4,
		iForm: 3,
		empty: 15,
	},
	long: {
		shotgun: 34,
		trips: 38,
		gunAce: 4,
		gunSplit: 3,
		singleback: 1,
		empty: 20,
	},
	third: {
		shotgun: 34,
		trips: 38,
		gunAce: 5,
		gunSplit: 3,
		singleback: 1,
		iForm: 1,
		empty: 18,
	},
	early: {
		shotgun: 25,
		trips: 26,
		gunAce: 8,
		gunSplit: 4,
		pistol: 3,
		singleback: 10,
		ace: 8,
		iForm: 4,
		empty: 12,
	},
};

// The set the offense comes out in: one of those that `fits` the men the play
// names, if any does.
export const nflSet = (
	{
		running,
		down,
		toGo,
		scrimmage,
	}: { running: boolean; down: number; toGo: number; scrimmage: number },
	u: number,
	fits: (name: OffenseSetName) => boolean,
): OffenseSetName | undefined => {
	const situation: Situation =
		scrimmage >= 97
			? "close"
			: toGo <= 1
				? "one"
				: toGo <= 2
					? "two"
					: down >= 3
						? toGo >= 7
							? "long"
							: "third"
						: "early";
	const sets = Object.entries((running ? RUN_SETS : PASS_SETS)[situation]) as [
		OffenseSetName,
		number,
	][];
	const may = sets.filter(([name]) => fits(name));
	let x = u * may.reduce((t, [, w]) => t + w, 0);
	return may.find(([, w]) => (x -= w) < 0)?.[0] ?? may.at(-1)?.[0];
};

// THE OFFENSE. How far from the ball its widest man is, on a run and a pass
// (feet); each side of it wider or tighter than that by up to so much, and no
// nearer the sideline than ROOM_FT; no man of it nearer the next one in than
// GAP_FT; now and then two of them right by each other.
const WIDEST = {
	run: [23, 25, 29, 43, 57, 61, 63],
	pass: [28, 32, 39, 53, 61, 64, 66],
} as const;
const SIDE_MORE = [0.85, 1.12] as const;
const ROOM_FT = 9;
const GAP_FT = 5;
const PAIRED = 0.18;
// A tight end: over from where he is drawn, or off the line, a step back.
// - or, on a pass, out from the line on his own.
const TE_OVER = {
	run: [-0.4, 0, 0, 0.3, 1.5, 3, 4],
	pass: [-0.4, 0, 0.3, 2, 7, 14, 18],
} as const;
const TE_SPLIT_FT = 18;
const TE_IN_FT = 14;
const TE_OFF = 0.22;
const TE_OFF_DEPTH = [5.6, 7.2] as const;
// The quarterback in the gun; the back beside him; the back behind him.
const GUN_LESS = [0, 0.3, 0.8, 1.5, 2.5, 3.5, 4] as const;
const BESIDE_FT = [5.4, 5.8, 6.3, 7, 7.8, 8.6, 9.5] as const;
const BESIDE_DEEPER = [-2, -1.5, -0.6, 0.6, 1.8, 3, 4] as const;
const BEHIND_DEEPER = [-5, -3.5, -2, 0, 1.4, 2.4, 3] as const;
const GUN_FROM = 9;
const GUN_LEAST = 11.5;
const IN_LINE = 6;
export const SPLIT_FT = 17;

// THE DEFENSE. A corner off his man and to the outside of him; the nickel;
// linebackers up on the edge, and off the ball; two safeties deep, each so far
// out past his hash; or one, and the other down by the line.
const CORNER_DEPTH = [3, 3.9, 6.5, 15, 22, 26, 28] as const;
const CORNER_OUT = [-4, -2, -0.4, 1.2, 3.5, 5.7, 7] as const;
const PRESS_FT = 8;
const PRESS_IN_FT = 1.2;
const NICKEL_DEPTH = [3.5, 4.5, 7, 11, 15, 18, 20] as const;
// (An end, out wider of the last man on the line than he is drawn.)
const END_OUT = {
	run: [-0.5, 0, 0.8, 2.2, 4, 5.5, 7],
	pass: [-0.5, 0.8, 2.2, 4, 5.8, 7.5, 9],
} as const;
const EDGE_DEPTH = [2.9, 3, 3.2, 3.6, 4.2, 5.2, 6] as const;
const BACKER_DEPTH = [9, 10.3, 11.9, 13.5, 15.2, 17, 19] as const;
const BACKER_OUT = {
	run: [-3, -2, -0.5, 1, 3.5, 6.5, 9],
	pass: [-3, -2, -0.5, 2, 5.5, 10, 13],
} as const;
const HIGH_DEPTH = [32, 35, 38, 42, 46, 50, 54] as const;
const HIGH_LESS = [0, 1, 3, 6, 9.5, 13, 16] as const;
const HIGH_OUT = [-1, 2, 4.5, 7.5, 11, 14, 17] as const;
const ALONE_DEPTH = [30, 32, 35, 40, 46.5, 51, 54] as const;
const ALONE_OVER = [0, 2, 4.4, 9.8, 15, 20.6, 24] as const;
const DOWN_DEPTH = [5, 6, 10, 14, 20.4, 24.7, 27] as const;
const DOWN_OUT = [11, 12, 14.5, 18, 22, 27, 30] as const;
const DEEP_FT = 28;
const EDGE_FT = 7;
const END_FROM_FT = 10;
// (No two of them nearer than this, feet: the one of them off the line back
// till they are not, so much at a time.)
const CLEAR_FT = 4.5;
const CLEAR_STEP = 1;

type Spot = { across: number; depth: number; move?: Move };

export const nflOffense = (
	drawn: Offset[],
	running: boolean,
	// (Feet from the ball to each sideline, the offense's left and right.)
	room: [number, number],
	r: () => number,
): Spot[] => {
	const spots: Spot[] = drawn.map(({ across, depth }) => ({ across, depth }));
	const gun = drawn.some((o) => o.role === "QB" && o.depth > GUN_FROM);
	const split = drawn.map(
		(o) => o.depth < IN_LINE && Math.abs(o.across) > SPLIT_FT,
	);
	const less = gun ? between(r(), AT, GUN_LESS) : 0;
	const widest = Math.max(
		...drawn.map((o, k) => (split[k] ? Math.abs(o.across) : 0)),
	);
	const wide = between(r(), AT, running ? WIDEST.run : WIDEST.pass);
	for (const [k, o] of drawn.entries()) {
		const s = spots[k]!;
		if (o.role === "TE" || o.role === "TE2") {
			s.across +=
				Math.sign(s.across) *
				between(r(), AT, running ? TE_OVER.run : TE_OVER.pass);
			if (r() < TE_OFF) {
				s.depth = TE_OFF_DEPTH[0] + (TE_OFF_DEPTH[1] - TE_OFF_DEPTH[0]) * r();
			}
		} else if (o.role === "QB") {
			s.depth = Math.min(s.depth, Math.max(GUN_LEAST, s.depth - less));
		} else if (o.role === "RB") {
			if (gun && Math.abs(o.across) > 1) {
				s.across = Math.sign(o.across) * between(r(), AT, BESIDE_FT);
				s.depth += between(r(), AT, BESIDE_DEEPER) - less;
			} else if (!split[k]) {
				s.depth += between(r(), AT, BEHIND_DEEPER);
			}
		}
	}
	for (const side of [-1, 1] as const) {
		const out = drawn
			.map((o, k) => ({ o, k, far: Math.abs(o.across) }))
			.filter((q) => split[q.k] && Math.sign(q.o.across) === side)
			.sort((a, b) => a.far - b.far);
		const last = out.at(-1);
		if (!last || widest <= 0) {
			continue;
		}
		const most = (side < 0 ? room[0] : room[1]) - ROOM_FT;
		const more = SIDE_MORE[0] + (SIDE_MORE[1] - SIDE_MORE[0]) * r();
		const goes = Math.min(most, ((last.far * wide) / widest) * more);
		// (A tight end out on his own inside of them, not in among them.)
		for (const [k, o] of drawn.entries()) {
			if (o.pos === "TE" && !split[k] && Math.sign(o.across) === side) {
				spots[k]!.across =
					side *
					Math.min(
						Math.abs(spots[k]!.across),
						Math.max(TE_IN_FT, goes - GAP_FT * out.length * 1.5),
					);
			}
		}
		const edge = Math.max(
			...drawn.map((o, k) =>
				!split[k] && o.depth < IN_LINE && Math.sign(o.across) === side
					? Math.abs(spots[k]!.across)
					: 0,
			),
		);
		const to = Math.min(most, Math.max(edge + GAP_FT * out.length, goes));
		const paired = r() < PAIRED;
		let past = edge;
		for (const [i, q] of out.entries()) {
			const share = clamp01((q.far - edge) / Math.max(1, last.far - edge));
			const left = to - GAP_FT * (out.length - 1 - i);
			const at =
				q === last
					? to
					: paired && i === out.length - 2
						? left
						: edge + share * (to - edge) * (0.85 + 0.3 * r());
			past = Math.max(past + GAP_FT, Math.min(left, at));
			spots[q.k]!.across = side * past;
		}
	}
	for (const [k, o] of drawn.entries()) {
		const s = spots[k]!;
		if (o.pos === "TE" && !split[k] && Math.abs(s.across) > TE_SPLIT_FT) {
			s.move = "receiverStance";
		}
	}
	return spots;
};

export const nflDefense = (
	drawn: Align[],
	offense: Offset[],
	running: boolean,
	r: () => number,
): Align[] => {
	const out = drawn.map((a) => ({ ...a, across: a.across ?? 0 }));
	const backs = out.filter((a) => a.pos === "S");
	const high = backs.length === 2 && backs.every((a) => a.depth > DEEP_FT);
	// (The two corners off much as far as each other; one safety on his own.)
	const loose = r();
	const deep = between(r(), AT, HIGH_DEPTH);
	const alone = backs.length === 2 && !high;
	const about = (u: number, by: number) => {
		const x = u + (r() - 0.5) * by;
		return x < 0 ? -x : x > 1 ? 2 - x : x;
	};
	for (const a of out) {
		if (a.role === "CB") {
			const side = Math.sign(a.across) || 1;
			const him = offense
				.filter((o) => o.pos !== "OL" && Math.sign(o.across) === side)
				.sort((x, y) => Math.abs(y.across) - Math.abs(x.across))[0];
			a.depth = between(about(loose, 0.5), AT, CORNER_DEPTH);
			if (him && Math.abs(him.across) > SPLIT_FT) {
				a.across =
					him.across +
					side *
						(a.depth < PRESS_FT ? -PRESS_IN_FT : between(r(), AT, CORNER_OUT));
			}
		} else if (a.role === "DE" && Math.abs(a.across) > END_FROM_FT) {
			a.across +=
				Math.sign(a.across) *
				between(r(), AT, running ? END_OUT.run : END_OUT.pass);
		} else if (a.role === "NB") {
			a.depth = between(r(), AT, NICKEL_DEPTH);
		} else if (a.pos === "LB") {
			if (a.depth < EDGE_FT) {
				a.depth = between(r(), AT, EDGE_DEPTH);
			} else {
				a.depth = between(r(), AT, BACKER_DEPTH);
				a.across +=
					(Math.sign(a.across) || (r() < 0.5 ? -1 : 1)) *
					between(r(), AT, running ? BACKER_OUT.run : BACKER_OUT.pass);
			}
		} else if (a.pos === "S" && high) {
			a.depth = deep - (a.role === "SS" ? between(r(), AT, HIGH_LESS) : 0);
			const other = backs.find((b) => b.role !== a.role)!;
			a.across +=
				Math.sign(a.across - (other.across ?? 0)) * between(r(), AT, HIGH_OUT);
		} else if (a.pos === "S" && alone) {
			if (a.role === "FS") {
				a.depth = between(r(), AT, ALONE_DEPTH);
				a.across = (r() < 0.5 ? -1 : 1) * between(r(), AT, ALONE_OVER);
			} else {
				a.depth = between(r(), AT, DOWN_DEPTH);
				a.across = (Math.sign(a.across) || 1) * between(r(), AT, DOWN_OUT);
			}
		}
	}
	// (Clear of each other: the front first, then whoever is nearest it.)
	const set: Spot[] = [];
	for (const a of [...out].sort((x, y) => x.depth - y.depth)) {
		if (a.pos !== "DL") {
			while (
				set.some(
					(q) => Math.hypot(q.across - a.across, q.depth - a.depth) < CLEAR_FT,
				)
			) {
				a.depth += CLEAR_STEP;
			}
		}
		set.push(a);
	}
	return out;
};

const clamp01 = (x: number) => Math.min(1, Math.max(0, x));
export const roomOf = (ballY: number, dir: 1 | -1): [number, number] =>
	dir === 1 ? [ballY, FIELD_W - ballY] : [FIELD_W - ballY, ballY];
