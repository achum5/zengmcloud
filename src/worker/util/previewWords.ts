import { weekdayName } from "../../common/calendarDates.ts";
import type { PreviewGame, PreviewMan, PreviewSide } from "./gamePreviews.ts";
import { surnamesOf, third } from "./previewVoice.ts";
import { cap, gbText, naturalList, numWord, placeName } from "./recapText.ts";

// The words the storylines share (previewStorylines.ts, previewMen.ts,
// previewSeries.ts): names as headlines have them, records, and how a team's
// last game went, in half a sentence.

// A way to open a story: its sentences, and what else it has told by the end
// (`uses`, topics), so nothing after it tells that again.
export type Opening = { s: string; uses?: string[] };

export type Storyline = {
	kind: string;
	// What it's about: a preview says one thing of each.
	topic: string;
	// What else it touches.
	uses?: string[];
	weight: number;
	// Whose it is, and which of his men: the one shown.
	side?: PreviewSide;
	man?: PreviewMan;
	// Whether it's good news for that side: what follows it knows whether it
	// goes the same way or the other.
	good?: boolean;
	// Ways to headline it. None: only ever said under another's.
	heads: string[];
	// Ways to open the preview with it, in whole sentences (previewVoice.ts
	// has what stands in braces).
	opens?: (string | Opening)[];
	// Ways to say it after something else: one sentence, without its period.
	says?: string[];
	// As true a night from now, whatever happens before it.
	keeps?: true;
	// Only who plays whom.
	plain?: true;
};

// Before this many games, a record or an average says little.
export const ENOUGH_GAMES = 5;
export const LONG_STREAK = 4;
// Ten games in, the league's bests are its bests.
export const SETTLED_GAMES = 10;
export const BIG_SCORER = 25;

export const gamesOf = (t: PreviewSide) => t.won + t.lost + (t.others ?? 0);
export const pct = (t: PreviewSide) =>
	gamesOf(t) > 0 ? t.won / gamesOf(t) : 0;
export const rec = (t: { won: number; lost: number; others?: number }) =>
	`${t.won}-${t.lost}${t.others ? `-${t.others}` : ""}`;
export const avg = (x: number) => x.toFixed(1);
export const allOf = (n: number) => (n === 2 ? "both" : `all ${numWord(n)}`);
export const gamesText = (gb: number) => (gb === 1 ? "a game" : gbText(gb));
export const count = (n: number, one: string) =>
	`${numWord(n)} ${one}${n === 1 ? "" : "s"}`;
export const scoreOf = (a: number, b: number) =>
	`${Math.max(a, b)}-${Math.min(a, b)}`;

// "the East" for "Eastern Conference", as anybody says it.
export const confShort = (name: string, college: boolean): string => {
	const m = /^(east|west|north|south)(?:ern)? conference$/i.exec(name.trim());
	return m
		? `the ${cap(m[1]!.toLowerCase())}`
		: college || !/conference|division|league/i.test(name)
			? `the ${name.replace(/^the /i, "")}`
			: `the ${name}`;
};

const MONTHS = [
	"Jan.",
	"Feb.",
	"March",
	"April",
	"May",
	"June",
	"July",
	"Aug.",
	"Sept.",
	"Oct.",
	"Nov.",
	"Dec.",
];
// "Nov. 3", as a newspaper has it.
export const dateText = (date: string) => {
	const [, month, day] = date.split("-");
	return `${MONTHS[Number(month) - 1]} ${Number(day)}`;
};
// "last night", "on Friday", "on Nov. 3" - or nothing sure.
export const whenOf = ({ days, date }: { days?: number; date?: string }) =>
	days === 1
		? "last night"
		: date === undefined
			? undefined
			: days !== undefined && days <= 6
				? `on ${weekdayName(date)}`
				: `on ${dateText(date)}`;

// A line of his worth a sentence: "31 points and 14 rebounds".
export const lineText = (p: { pts: number; reb: number; ast: number }) =>
	naturalList([
		`${p.pts} points`,
		...(p.reb >= 10 ? [`${p.reb} rebounds`] : []),
		...(p.ast >= 9 ? [`${p.ast} assists`] : []),
	]);

// Whether the last game of both was against each other.
export const playedLast = ({ home, away }: PreviewGame) =>
	home.prev?.opp === away.name && away.prev?.opp === home.name;

export const wordsOf = (game: PreviewGame) => {
	const { home, away } = game;
	const college = !!game.college;
	const { byPid, short } = surnamesOf(game);
	const across = (t: PreviewSide) => (t === home ? away : home);
	// As a headline names it: a school with its place in the Top 25.
	// (In the national tournament, its seed.)
	const nm = (t: PreviewSide) => {
		const number = game.tourney?.kind === "ncaa" ? t.seed : t.poll;
		return college && number !== undefined ? `No. ${number} ${t.name}` : t.name;
	};
	const city = college || game.neutral ? undefined : placeName(home.region);
	// Another team, by its bare name.
	const the = (name: string) => (college ? name : `the ${name}`);

	// How a team's last game went, from its verb on: "beat the Rockets 118-106
	// last night".
	const result = (t: PreviewSide, when = true): string | undefined => {
		const p = t.prev;
		if (!p?.opp || p.pts === p.oppPts) {
			return undefined;
		}
		const by = p.pts - p.oppPts;
		const opp = the(p.opp);
		const score = scoreOf(p.pts, p.oppPts);
		const on = when ? ` ${whenOf(p) ?? "last time out"}` : "";
		return (
			by > 0
				? p.ot
					? `needed overtime to beat ${opp} ${score}`
					: by >= 20
						? `routed ${opp} ${score}`
						: by <= 3
							? `edged ${opp} ${score}`
							: `beat ${opp} ${score}`
				: p.ot
					? `lost to ${opp} ${score} in overtime`
					: by <= -20
						? `got routed by ${opp} ${score}`
						: by >= -3
							? `lost a close one to ${opp}, ${score}`
							: `lost to ${opp} ${score}`
		).concat(on);
	};
	// The same as a thing: "a 118-106 win over the Rockets".
	const resultNoun = (t: PreviewSide): string | undefined => {
		const p = t.prev;
		if (!p?.opp || p.pts === p.oppPts) {
			return undefined;
		}
		const score = scoreOf(p.pts, p.oppPts);
		return p.pts > p.oppPts
			? `a ${score} ${p.ot ? "overtime " : ""}win over ${the(p.opp)}`
			: `a ${score} ${p.ot ? "overtime " : ""}loss to ${the(p.opp)}`;
	};

	return {
		college,
		city,
		inCity: city ? ` in ${city}` : "",
		league: college ? "country" : "league",
		across,
		nm,
		the,
		result,
		resultNoun,
		// A man in a headline: by his surname, unless there's another here.
		last: (m: { pid?: number; name: string }) =>
			short.get(m.name.trim()) ?? m.name,
		knows: (pid: number) => byPid.has(pid),
		// "goes" of a school, "go" of a club: a school is one, a club's nickname
		// many.
		v: (verb: string) => (college ? third(verb) : verb),
		vs: (t: PreviewSide) =>
			`${t === away && !game.neutral ? "at" : "against"} ${nm(across(t))}`,
		// Its place in a sentence, whoever the sentence is about.
		at: (t: PreviewSide) => (t === home ? "h" : "a"),
	};
};
export type Words = ReturnType<typeof wordsOf>;
