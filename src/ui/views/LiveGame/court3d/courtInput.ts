import type { ReplayLooks } from "../../../../common/types.ts";
import type { CourtPlayer, Stakes } from "./director.ts";
import { outHurt } from "./outHurt.ts";
import { ON_FLOOR_SINCE } from "./titleTimes.ts";

// WHAT THE 3D COURT STAGES A GAME FROM, read off its box score - the roster,
// a playoff game's stakes, the lineups' introduction. Court3D reads them
// here, and so does the staging started ahead of it while a league-mate's
// game is offered (see prestage.ts): the two have to come out the same, to
// the bit, for that staging to be the one the court uses.

// The starting lineups called out before the opening tip (see intro.ts):
// off for now, kept to come back to.
export const LINEUP_INTROS = false;

export const introKindOf = (
	playoffs: unknown,
): "playoffs" | "regular" | undefined =>
	LINEUP_INTROS ? (playoffs ? "playoffs" : "regular") : undefined;

// The box score's two teams, with how they looked that night laid over them
// on a saved replay that kept it.
export const courtTeamsOf = (
	teamsNow: unknown,
	looksThen: ReplayLooks | undefined,
): any[] => {
	const teams: any[] = Array.isArray(teamsNow) ? teamsNow : [];
	return teams.map((t) => {
		const then = looksThen?.teams[t?.tid];
		// (Its gear as it was that night too: none, if the replay kept none.)
		return then ? { ...t, ...then, court: then.court, gear: then.gear } : t;
	});
};

export type RosterPlayer = CourtPlayer & {
	name: string;
	jerseyNumber?: string;
};

// Everyone dressed, in display order: [away (attacks left), home].
export const courtRosterOf = (away: any, home: any): RosterPlayer[] => {
	const out: RosterPlayer[] = [];
	const teams: [any, any] = [away, home];
	for (const t of [0, 1] as const) {
		for (const p of teams[t]?.players ?? []) {
			if (typeof p.pid === "number") {
				out.push({
					pid: p.pid,
					team: t,
					pos: p.pos,
					skills: Array.isArray(p.skills) ? p.skills : undefined,
					ratings:
						p.courtRatings && typeof p.courtRatings === "object"
							? p.courtRatings
							: undefined,
					injury:
						p.injury?.newThisGame && typeof p.injury.type === "string"
							? {
									type: p.injury.type,
									games: p.injury.gamesRemaining ?? 0,
								}
							: undefined,
					...(outHurt(p) ? { out: true } : {}),
					...(p.hand === "L" || p.hand === "R" ? { hand: p.hand } : {}),
					...(typeof teams[t]?.tid === "number" ? { tid: teams[t].tid } : {}),
					name: p.name,
					jerseyNumber: p.jerseyNumber,
				});
			}
		}
	}
	return out;
};

// A playoff game's stakes, as they stood going into it - the box score's
// series records take this game in once it is over, so one won by now is
// taken back out. (Only what it reads of the box score.)
export type SeriesBox = {
	playoffs?: boolean;
	finals?: boolean;
	numGamesToWinSeries?: number;
	gameOver?: boolean;
	won?: { tid?: number };
	teams?: { tid?: number; playoffs?: { won?: number } }[];
	season?: number;
	// The national title game, one game for all of it: schools play no series
	// (see worker/views/liveGame.ts).
	nationalTitle?: boolean;
};

export const stakesOf = (bs: SeriesBox): Stakes | undefined => {
	const onFloor =
		(bs.season ?? Infinity) >= ON_FLOOR_SINCE ? { onFloor: true } : {};
	if (bs.nationalTitle) {
		return { won: [0, 0], toWin: 1, finals: true, ...onFloor };
	}
	if (!bs.playoffs || typeof bs.numGamesToWinSeries !== "number") {
		return undefined;
	}
	const won = (raw: 0 | 1) => {
		const t = bs.teams?.[raw];
		const w = Number(t?.playoffs?.won ?? 0);
		return bs.gameOver && bs.won?.tid === t?.tid ? w - 1 : w;
	};
	// (Raw team 0 is home, side 1.)
	return {
		won: [won(1), won(0)] as [number, number],
		toWin: bs.numGamesToWinSeries,
		finals: !!bs.finals,
		...(bs.finals ? onFloor : {}),
	};
};

// The season it is played in, the year it ends - an exhibition between teams
// of two of them, the later one's.
export const seasonOf = (bs: unknown): number | undefined => {
	const of = bs as
		| { season?: unknown; teams?: { season?: unknown }[] }
		| undefined;
	const years = [of?.season, ...(of?.teams ?? []).map((t) => t?.season)].filter(
		(y): y is number => typeof y === "number",
	);
	return years.length > 0 ? Math.max(...years) : undefined;
};

// A box score team's starters (pids), for the college lead-in's starters
// bar (see LeadIn.tsx): those who started - or, not known, the first five
// dressed - in the order a broadcast lists them, guards first, the center
// last (the box score's own, where that doesn't say).
const LISTED = ["PG", "G", "SG", "GF", "SF", "F", "PF", "FC", "C"];
const listedAt = (p: any) => {
	const i = LISTED.indexOf(p?.pos);
	return i < 0 ? LISTED.length : i;
};
export const startersOf = (t: any): number[] => {
	const ps: any[] = (t?.players ?? []).filter(
		(p: any) => typeof p?.pid === "number",
	);
	const started = ps.filter((p) => p.gs > 0);
	return (started.length > 0 ? started : ps.filter((p) => !outHurt(p)))
		.slice(0, 5)
		.sort((a, b) => listedAt(a) - listedAt(b))
		.map((p) => p.pid);
};
