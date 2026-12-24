import {
	collegeTourneyPageOfRow,
	type CollegePlayoffSeries,
} from "../../common/collegePlayoffSeries.ts";
import {
	collegeMvpAwardName,
	collegeRoundName,
	type CollegeTourneyNames,
} from "../../common/collegeTourneyNames.ts";
import type { HubNews, NewsMan } from "./leagueNews.ts";
import type { Club } from "./newsStories.ts";

// THE COLLEGE TOURNAMENTS' NEWS, off their brackets: who won one, and who is
// still in the national one and shouldn't be. A title is as big as the school
// that won it: an early-season event the top schools play is news, one of
// schools nobody ranks isn't.

type Matchup = CollegePlayoffSeries["series"][number][number];
export type TourneyGame = {
	gid: number;
	// (The round of 64 is 1.)
	round: number;
	w: Matchup["home"];
	l: Matchup["home"];
};

export const matchupWon = (
	m: Matchup,
): Omit<TourneyGame, "round"> | undefined => {
	const { home, away } = m;
	const gid = m.gids?.[0];
	if (!away || gid === undefined || home.won === away.won) {
		return undefined;
	}
	const [w, l] = home.won > away.won ? [home, away] : [away, home];
	return { gid, w, l };
};

const linkOf = (row: CollegePlayoffSeries) => {
	const page = collegeTourneyPageOfRow(row);
	return { type: "playoffs" as const, ...(page === undefined ? {} : { page }) };
};

// The award its best man is given the night it's won: when the log has it,
// who won the tournament is the news.
export const titleOfAward = (
	rows: readonly CollegePlayoffSeries[],
	award: string,
) =>
	rows.find(
		(row) =>
			row.college.champion !== undefined &&
			collegeMvpAwardName(row.college) === award,
	);

const UNRANKED = 26;
export const titleNews = ({
	row,
	clubOf,
	mvp,
	rank = UNRANKED,
}: {
	row: CollegePlayoffSeries;
	clubOf: (tid: number) => Club;
	mvp?: NewsMan;
	// Where the winner was ranked.
	rank?: number;
}): HubNews | undefined => {
	const last = row.series.at(-1)?.[0];
	const final = last && matchupWon(last);
	if (!final) {
		return undefined;
	}
	const { kind, name, season } = row.college;
	const { w, l } = final;
	const score =
		w.pts !== undefined && l.pts !== undefined ? ` ${w.pts}-${l.pts}` : "";
	return {
		key: `tourney${season}-${row.season}`,
		kind: "playoffs",
		headline: `${rank < UNRANKED && kind !== "ncaa" ? `No. ${rank} ` : ""}${clubOf(w.tid).name} wins ${name}`,
		detail: `Beat ${clubOf(l.tid).name}${score}${mvp && kind !== "ncaa" ? `, ${mvp.name} MVP` : ""}`,
		weight:
			kind === "ncaa"
				? 94
				: kind === "nit"
					? 28
					: (kind === "confTourney" ? 21 : 12) + 0.9 * (UNRANKED - rank),
		tids: [w.tid, l.tid],
		...(mvp && kind !== "ncaa" ? { man: mvp } : {}),
		link: linkOf(row),
	};
};

// A win in the national tournament: into its last rounds, or one nobody saw
// coming.
const UPSET = 5;
export const runNews = ({
	row,
	game: { gid, round, w, l },
	clubOf,
	names,
}: {
	row: CollegePlayoffSeries;
	game: TourneyGame;
	clubOf: (tid: number) => Club;
	names: CollegeTourneyNames | undefined;
}): HubNews | undefined => {
	const numRounds = row.series.length;
	// The rounds after this one's.
	const left = numRounds - 1 - round;
	const by = w.seed - l.seed;
	const upset = by >= UPSET;
	if (round < 1 || left < 1 || (left > 3 && !upset)) {
		return undefined;
	}
	const next = collegeRoundName("ncaa", left - 1, numRounds, names);
	const winner = `${upset || w.seed >= 10 ? `No. ${w.seed} ` : ""}${clubOf(w.tid).name}`;
	const beat = `${winner} ${upset ? "upsets" : "beats"} ${upset ? `No. ${l.seed} ` : ""}${clubOf(l.tid).name}`;
	return {
		key: `run${row.season}-${gid}`,
		kind: "playoffs",
		topic: "series",
		headline: left > 4 ? beat : `${beat}, reaches ${next}`,
		weight: ([66, 50, 34, 24][left - 1] ?? 16) + (by > 0 ? 1.7 * by : 0),
		tids: [w.tid, l.tid],
		link: linkOf(row),
	};
};
