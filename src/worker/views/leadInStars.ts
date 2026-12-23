import { isSchoolTid } from "../../common/college.ts";
import type { StarLine, StarRow } from "../../common/leadInCards.ts";
import type { Game, Player } from "../../common/types.ts";
import { idb } from "../db/index.ts";
import { helpers } from "../util/index.ts";
import { before } from "./liveGameInfo.ts";

// EACH SIDE'S STAR, for the lead-in's look in close on him and his own card
// (see LeadInFeature.tsx): the best man of its starting five, and what he
// has done going in - his averages this season and where they stand among
// everybody's (the playoffs', once he has played there), last season's
// before his first game of this one, and with neither, who he is.

type Played = Pick<Game, "gid" | "day" | "playoffs" | "teams">;
type Known = Pick<
	Player,
	"value" | "stats" | "hgt" | "born" | "college" | "draft"
>;

// (How many games' worth of each figure he has, over how many games.)
type Sum = {
	gp: number;
	pts: number;
	trb: number;
	ast: number;
	stl: number;
	blk: number;
	fg: number;
	fga: number;
	tp: number;
	tpa: number;
};
const none = (): Sum => ({
	gp: 0,
	pts: 0,
	trb: 0,
	ast: 0,
	stl: 0,
	blk: 0,
	fg: 0,
	fga: 0,
	tp: 0,
	tpa: 0,
});
const add = (s: Sum, p: any, gp: number) => {
	s.gp += gp;
	s.pts += p.pts ?? 0;
	s.trb += (p.orb ?? 0) + (p.drb ?? 0);
	s.ast += p.ast ?? 0;
	s.stl += p.stl ?? 0;
	s.blk += p.blk ?? 0;
	s.fg += p.fg ?? 0;
	s.fga += p.fga ?? 0;
	s.tp += p.tp ?? 0;
	s.tpa += p.tpa ?? 0;
};

// The figures a card can have, and what counts for a place in it (a share
// made of so few shots doesn't): the first three always on it, the fourth
// whichever of the rest he stands highest in.
type Figure = {
	label: string;
	of: (s: Sum) => number;
	fit?: (s: Sum) => boolean;
	pct?: true;
};
const MAIN: Figure[] = [
	{ label: "Points", of: (s) => s.pts / s.gp },
	{ label: "Rebounds", of: (s) => s.trb / s.gp },
	{ label: "Assists", of: (s) => s.ast / s.gp },
];
const FG: Figure = {
	label: "Field goal %",
	of: (s) => (s.fga > 0 ? s.fg / s.fga : 0),
	fit: (s) => s.fg / s.gp >= 300 / 82,
	pct: true,
};
const REST: Figure[] = [
	FG,
	{
		label: "Three-point %",
		of: (s) => (s.tpa > 0 ? s.tp / s.tpa : 0),
		fit: (s) => s.tp / s.gp >= 1,
		pct: true,
	},
	{ label: "Steals", of: (s) => s.stl / s.gp },
	{ label: "Blocks", of: (s) => s.blk / s.gp },
];
// (Said only so far down.)
const RANK_LAST = 50;

const write = (f: Figure, s: Sum) =>
	f.pct ? (100 * f.of(s)).toFixed(1) : f.of(s).toFixed(1);

export const averagesOf = (
	s: Sum,
	// Everybody's, his own among them, to place his in.
	all?: readonly Sum[],
): StarRow[] => {
	const most = Math.max(0, ...(all ?? []).map((o) => o.gp));
	const fits = (f: Figure, o: Sum) => o.gp * 2 >= most && (!f.fit || f.fit(o));
	const rankIn = (f: Figure): number | undefined => {
		if (!all || !fits(f, s)) {
			return undefined;
		}
		const mine = f.of(s) + 1e-9;
		return 1 + all.filter((o) => fits(f, o) && f.of(o) > mine).length;
	};
	const row = (f: Figure): StarRow => {
		const rank = rankIn(f);
		return {
			label: f.label,
			v: write(f, s),
			...(rank !== undefined && rank <= RANK_LAST ? { rank } : {}),
		};
	};
	let fourth = FG;
	let best = rankIn(FG) ?? Infinity;
	for (const f of REST) {
		const rank = rankIn(f) ?? Infinity;
		if (rank < best) {
			fourth = f;
			best = rank;
		}
	}
	return [...MAIN, fourth].map(row);
};

const bioOf = (p: Known, season: number, school: boolean): StarRow[] => {
	const inches = Math.round(p.hgt);
	const { round, pick, year } = p.draft;
	return [
		{ label: "Height", v: `${Math.floor(inches / 12)}'${inches % 12}"` },
		{ label: "Age", v: String(season - p.born.year) },
		...(!school && p.college ? [{ label: "College", v: p.college }] : []),
		...(p.born.loc ? [{ label: "From", v: p.born.loc }] : []),
		...(!school && round > 0 && pick > 0
			? [
					{
						label: `${year} draft`,
						v:
							round === 1
								? `${helpers.ordinal(pick)} pick`
								: `Round ${round}, pick ${pick}`,
					},
				]
			: []),
	].slice(0, 4);
};

export const starsOf = (
	game: Played & Pick<Game, "season">,
	played: readonly Played[],
	// What the league knows of a man.
	known: (pid: number) => Known | undefined,
	// Everybody's games are among `played`, to place him among them.
	ranked: boolean,
): [StarLine | undefined, StarLine | undefined] => {
	const sums = [new Map<number, Sum>(), new Map<number, Sum>()] as const;
	// (Among the men of his level: the pros, or the schools.)
	const school = isSchoolTid(game.teams[0].tid);
	for (const gm of played) {
		if (gm.gid === game.gid || !before(gm, game)) {
			continue;
		}
		const into = sums[gm.playoffs ? 1 : 0];
		for (const t of gm.teams) {
			if (isSchoolTid(t.tid) !== school) {
				continue;
			}
			for (const p of t.players ?? []) {
				if ((p.min ?? 0) > 0) {
					let s = into.get(p.pid);
					if (!s) {
						s = none();
						into.set(p.pid, s);
					}
					add(s, p, 1);
				}
			}
		}
	}
	const one = (t: Played["teams"][number]): StarLine | undefined => {
		const men = t.players ?? [];
		const five = men.filter((p) => p.gs > 0);
		let star: (typeof men)[number] | undefined;
		let most = -Infinity;
		for (const p of five.length > 0 ? five : men) {
			const s = sums[0].get(p.pid);
			// (Nothing known of any of them - men of another league's -: the
			// one scoring the most.)
			const worth =
				known(p.pid)?.value ?? (s ? s.pts / s.gp - 1000 : -Infinity);
			if (worth > most) {
				most = worth;
				star = p;
			}
		}
		if (!star) {
			return undefined;
		}
		const { pid } = star;
		const line = (label: string | undefined, rows: StarRow[]): StarLine => ({
			tid: t.tid,
			pid,
			name: star.name ?? "",
			...(label ? { label } : {}),
			rows,
		});
		for (const k of game.playoffs ? ([1, 0] as const) : ([0] as const)) {
			const s = sums[k].get(pid);
			if (s) {
				return line(
					k === 1 ? "Playoffs" : "This season",
					averagesOf(s, ranked ? [...sums[k].values()] : undefined),
				);
			}
		}
		const p = known(pid);
		if (!p) {
			return undefined;
		}
		const last = none();
		for (const row of p.stats) {
			if (
				row.season === game.season - 1 &&
				!row.playoffs &&
				(row.gp ?? 0) > 0 &&
				isSchoolTid(row.tid) === school
			) {
				add(last, row, row.gp ?? 0);
			}
		}
		return last.gp > 0
			? line("Last season", averagesOf(last))
			: line(undefined, bioOf(p, game.season, school));
	};
	return [one(game.teams[0]), one(game.teams[1])];
};

export const starsGoingIn = async (
	game: Game,
	played: readonly Played[],
	ranked: boolean,
) => {
	const known = new Map<number, Known>();
	for (const t of game.teams) {
		for (const { pid } of t.players ?? []) {
			const p = await idb.cache.players.get(pid);
			if (p) {
				known.set(pid, p);
			}
		}
	}
	return starsOf(game, played, (pid) => known.get(pid), ranked);
};
