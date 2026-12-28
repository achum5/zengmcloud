import type { Storyline } from "./previewWords.ts";

// WHAT MAY FOLLOW WHAT in a preview (gamePreviews.ts). A preview makes one
// point: its headline asks something of tonight's game, and every sentence
// after the first has to bear on that, for it or against it. A true and
// weighty fact about something else (a career milestone, under a winning
// streak) is left out, whatever it weighs.

// Reasons to think tonight goes one way: they bear on any game's result.
const RESULT = [
	// How they are playing.
	"winStreak",
	"skid",
	"hot",
	"cold",
	"unbeaten",
	"winless",
	// How good they are.
	"strong",
	"weak",
	"bestRecord",
	"bestNet",
	"worstNet",
	"topOffense",
	"topDefense",
	// Where, how rested, and with whom.
	"fortress",
	"roadWoes",
	"roadMen",
	"backToBack",
	"missing",
	"back",
	// What happened when they met.
	"payback",
	"sweep",
	"thriller",
	"rubber",
	"met",
	"regularSeries",
	"seriesClose",
	"seriesMen",
	"rematch",
	// A man playing over or under himself.
	"heating",
	"slump",
	"thirties",
	"versus",
];
const RECORDS = ["winStreak", "skid", "hot", "cold", "strong", "weak"];
const MEETINGS = ["payback", "sweep", "thriller", "rubber", "rematch"];
// Who a man is: it bears on another man's story, and on how teams score.
const STARS = ["lead-pts", "lead-reb", "lead-ast", "topScorer", "mvp"];
// How the other side's last game went, against how this one's did.
const LAST_GAME = [
	"afterWin",
	"afterLoss",
	"afterRout",
	"bigScore",
	"bounceBack",
	"collapse",
	"comeback",
];

// The stories that are about something other than who wins, and what bears on
// them: `own` of the same team, `other` of the one across.
const APART: Record<string, { own: string[]; other: string[] }> = {
	mark: { own: RECORDS, other: [] },
	former: { own: [], other: [...RECORDS, "missing", ...MEETINGS] },
	debut: {
		own: [...RECORDS, "opener", "missing"],
		other: [...RECORDS, "opener", "missing"],
	},
	opener: { own: ["debut", "back"], other: ["opener", "rematch"] },
	rookies: { own: MEETINGS, other: MEETINGS },
};

// What else goes under a story of one kind.
// (`against`: only the other side's, and only where it went the other way.)
const MORE: { tops: string[]; next: string[]; against?: true }[] = [
	{
		tops: [
			"duel",
			"heating",
			"slump",
			"thirties",
			"doubles",
			"bigNight",
			"tripleDouble",
			"starLast",
			"versus",
			"missing",
			"plain",
			"clash",
			"shootout",
			"slugfest",
			"topDefense",
			...STARS,
		],
		next: STARS,
	},
	{ tops: [...LAST_GAME, "starLast"], next: LAST_GAME, against: true },
	{
		tops: [
			"firstPlace",
			"cutLine",
			"closeRace",
			"leadersMeet",
			"goodTeams",
			"duel",
			"clash",
			"shootout",
			"slugfest",
			"plain",
			"ranked",
		],
		next: ["firstMeeting"],
	},
	{ tops: ["fortress", "roadWoes", "roadMen"], next: ["trip"] },
	{ tops: ["ranked", "plain", "tourney", "series"], next: ["clash"] },
];

export const follows = (top: Storyline, s: Storyline): boolean => {
	const same = !!s.side && s.side === top.side;
	const apart = APART[top.kind];
	// More of the man it's about: how he's playing, or who he is.
	if (top.man && s.man && top.man.pid === s.man.pid) {
		return top.kind !== "debut" && s.kind !== "debut";
	}
	if (apart) {
		return (same ? apart.own : apart.other).includes(s.kind);
	}
	return (
		RESULT.includes(s.kind) ||
		MORE.some(
			(x) =>
				x.tops.includes(top.kind) &&
				x.next.includes(s.kind) &&
				!(x.against && (same || s.good === top.good)),
		)
	);
};
