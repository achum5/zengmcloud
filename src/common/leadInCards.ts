// THE LEAD-IN'S STORY CARDS: what a broadcast's pregame puts up about the
// game that's coming - how the two come in, this season's meetings and all the
// ones before, where they stand, who is out, who leads them - whichever there
// is most to say about first. All of it the league's own numbers as they stood at the
// tip (the worker's leadInStories.ts - a live game is watched after it was
// played, so nothing of it, or of its day, gets in), and every word on them
// a fixed label or a number: no writing about the game.
//
// One set of cards, every broadcast's: each draws them in its own look (see
// LeadInCardSkin, LeadInCard.tsx), the game's own where it has none.

// WHAT THE WORKER SENDS (box score's gamecast.stories): each side's
// numbers, road side first.
export type StorySide = {
	tid: number;
	// Its record at home (the home side) or on the road (the road side), the
	// regular season's.
	place?: [number, number];
	// Games won (+) or lost (-) in a row.
	streak?: number;
	// Its last few games, latest first: whom (abbreviation), home or away, the
	// score (its own first).
	recent?: { opp: string; home: boolean; pts: [number, number] }[];
	// Its leaders going in: points, rebounds, assists a game.
	leaders?: {
		cat: "pts" | "trb" | "ast";
		pid: number;
		name: string;
		v: number;
	}[];
	// Its men out at the tip: the injury, and the games it's had him miss
	// still to come.
	out?: { pid: number; name: string; type: string; games: number }[];
};

export type StoryMeeting = {
	// Where: the home side of it ("away"/"home" as in this game).
	at: "away" | "home";
	// Road side's score first, as this game's sides.
	pts: [number, number];
};

// A SIDE'S STAR, on his own card (see worker/views/leadInStars.ts): his
// figures going in and what they are of ("This season" - none: who he is),
// each with its place among everybody's.
export type StarRow = { label: string; v: string; rank?: number };
// WHAT HE HAS DONE LATELY, under his name as he warms up: whatever of his is
// worth the most saying - back from injury, his last game, his last few,
// his others against these - `label` what it is, a figure each of it, and one
// more thing about him.
export type StarLately = {
	label: string;
	figs: { v: string; label: string }[];
	note?: string;
};
export type StarLine = {
	tid: number;
	pid: number;
	name: string;
	label?: string;
	rows: StarRow[];
	lately?: StarLately;
};

export type LeadInStoryData = {
	// This game's sides, road first.
	sides: [StorySide, StorySide];
	// Their meetings before this one this season (the playoffs' in the
	// playoffs), earliest first.
	meetings: StoryMeeting[];
	// The regular season, every season before this one: the road side's
	// wins, losses, ties.
	allTime?: [number, number, number];
	// Every playoff series they've played before this season: the road
	// side's won, lost.
	playoffSeries?: [number, number];
	playoffs?: boolean;
};

// A CONFERENCE AS IT STOOD (the worker's gamecast.standings), best first.
export type StoryStandings = {
	name: string;
	teams: {
		tid: number;
		rank: number;
		region: string;
		name: string;
		won: number;
		lost: number;
		tied: number;
		gb: number;
	}[];
};

// WHAT A CARD SHOWS, in one of the shapes every skin draws: side by side,
// a row at a time (`compare`: a figure each side, a label between, the one
// ahead lit, a bar under them sharing it out); each side's own list
// (`lists`); a line a side along the foot of the picture (`facts`); or the
// table (`table`), the two of them in it lit.
export type CardRow = {
	label: string;
	v: [string, string];
	// Small after it (whose building: "Home").
	note?: [string | undefined, string | undefined];
	// Ahead in it.
	edge?: 0 | 1;
	// Each side's share, for the bar under it.
	share?: [number, number];
};
export type CardLine = {
	main: string;
	sub?: string;
	value?: string;
	// A mark before it: "W" or "L".
	mark?: "W" | "L";
	pid?: number;
};
export type CardPlace = {
	rank: number;
	name: string;
	wl: string;
	gb: string;
	side?: 0 | 1;
};
export type LeadInCardId =
	| "facts"
	| "series"
	| "standings"
	| "injuries"
	| "leaders"
	| "form";
export type LeadInCard = {
	id: LeadInCardId;
	title: string;
	// Under the title, small.
	sub?: string;
	// Each side's line under its name.
	heads?: [string | undefined, string | undefined];
	// Last, across the card.
	foot?: string[];
} & (
	| { shape: "compare"; rows: CardRow[] }
	| { shape: "lists"; lists: [CardLine[], CardLine[]]; empty?: string }
	| { shape: "facts"; facts: [string[], string[]] }
	| { shape: "table"; places: CardPlace[] }
);
// A card and how much there is to say with it: the most goes up first.
type Made = { card: LeadInCard; worth: number } | undefined;

const one = (n: number) => n.toFixed(1);
const wl = (w: number, l: number, t = 0) =>
	t > 0 ? `${w}-${l}-${t}` : `${w}-${l}`;
const share = (a: number, b: number): [number, number] =>
	a + b > 0 ? [a / (a + b), b / (a + b)] : [0.5, 0.5];

// Who leads, in words: "Celtics lead 2-1", "Tied 1-1".
export const leadLine = (
	names: readonly [string, string],
	w: number,
	l: number,
	t = 0,
) =>
	w === l
		? `Tied ${wl(w, l, t)}`
		: w > l
			? `${names[0]} lead ${wl(w, l, t)}`
			: `${names[1]} lead ${wl(l, w, t)}`;

const seriesCard = (
	data: LeadInStoryData,
	names: readonly [string, string],
): Made => {
	const met = data.meetings;
	const w = met.filter((m) => m.pts[0] > m.pts[1]).length;
	const l = met.filter((m) => m.pts[1] > m.pts[0]).length;
	const t = met.length - w - l;
	const foot: string[] = [];
	const all = data.allTime;
	if (all) {
		// (This season's in it too.)
		const [aw, al, at] = [all[0] + w, all[1] + l, all[2] + t];
		if (aw + al + at > 0) {
			foot.push(`All-time: ${leadLine(names, aw, al, at)}`);
		}
	}
	const ps = data.playoffSeries;
	if (ps && ps[0] + ps[1] > 0) {
		foot.push(
			ps[0] === ps[1]
				? `Playoff series: ${wl(ps[0], ps[1])}`
				: ps[0] > ps[1]
					? `Playoff series: ${names[0]} ${wl(ps[0], ps[1])}`
					: `Playoff series: ${names[1]} ${wl(ps[1], ps[0])}`,
		);
	}
	if (met.length === 0 && foot.length === 0) {
		return undefined;
	}
	const card: LeadInCard = {
		id: "series",
		shape: "compare",
		title: data.playoffs ? "The Series" : "Season Series",
		sub:
			met.length === 0
				? data.playoffs
					? "Game 1"
					: "First meeting this season"
				: leadLine(names, w, l, t),
		rows: met.map((m, k) => ({
			label: `Game ${k + 1}`,
			v: [String(m.pts[0]), String(m.pts[1])],
			note: m.at === "home" ? [undefined, "Home"] : ["Home", undefined],
			...(m.pts[0] !== m.pts[1]
				? { edge: m.pts[0] > m.pts[1] ? (0 as const) : (1 as const) }
				: {}),
			share: share(m.pts[0], m.pts[1]),
		})),
		...(foot.length > 0 ? { foot } : {}),
	};
	return {
		card,
		worth: data.playoffs ? 100 : met.length > 0 ? 50 + 4 * met.length : 25,
	};
};

// (A long list cut to what a card has room for.)
const MAX_LINES = 5;

const injuriesCard = (sides: readonly [StorySide, StorySide]): Made => {
	const lists = sides.map((s) =>
		(s.out ?? []).slice(0, MAX_LINES).map((o): CardLine => ({
			main: o.name,
			sub:
				o.games > 0
					? `${o.type} · ${o.games} ${o.games === 1 ? "game" : "games"}`
					: o.type,
			value: "Out",
			pid: o.pid,
		})),
	) as [CardLine[], CardLine[]];
	if (lists[0].length + lists[1].length === 0) {
		return undefined;
	}
	// (One of a side's leaders out is the first thing said of the game.)
	const led = sides.some((s) =>
		s.out?.some((o) => s.leaders?.some((l) => l.pid === o.pid)),
	);
	return {
		card: {
			id: "injuries",
			shape: "lists",
			title: "Injury Report",
			lists,
			empty: "No injuries",
		},
		worth: led ? 85 : 30 + 4 * (lists[0].length + lists[1].length),
	};
};

const CATS = { pts: "Points", trb: "Rebounds", ast: "Assists" } as const;
const leadersCard = (
	sides: readonly [StorySide, StorySide],
	playoffs: boolean,
): Made => {
	const lists = sides.map((s) =>
		(s.leaders ?? []).map((l): CardLine => ({
			main: l.name,
			sub: CATS[l.cat],
			value: one(l.v),
			pid: l.pid,
		})),
	) as [CardLine[], CardLine[]];
	if (lists[0].length === 0 || lists[1].length === 0) {
		return undefined;
	}
	return {
		card: {
			id: "leaders",
			shape: "lists",
			title: "Team Leaders",
			sub: playoffs ? "Playoffs, per game" : "Per game",
			lists,
		},
		worth: 28,
	};
};

const streakWords = (n: number | undefined) =>
	!n ? undefined : n > 0 ? `Won ${n}` : `Lost ${-n}`;

const formCard = (sides: readonly [StorySide, StorySide]): Made => {
	const lists = sides.map((s) =>
		(s.recent ?? []).slice(0, MAX_LINES).map((g): CardLine => ({
			main: `${g.home ? "vs" : "at"} ${g.opp}`,
			value: `${g.pts[0]}-${g.pts[1]}`,
			...(g.pts[0] !== g.pts[1]
				? { mark: g.pts[0] > g.pts[1] ? ("W" as const) : ("L" as const) }
				: {}),
		})),
	) as [CardLine[], CardLine[]];
	if (lists[0].length === 0 || lists[1].length === 0) {
		return undefined;
	}
	const head = (s: StorySide, where: string) =>
		[
			streakWords(s.streak),
			s.place && s.place[0] + s.place[1] > 0
				? `${wl(s.place[0], s.place[1])} ${where}`
				: undefined,
		]
			.filter(Boolean)
			.join(" · ") || undefined;
	return {
		card: {
			id: "form",
			shape: "lists",
			title: "Last 5 Games",
			heads: [head(sides[0], "on the road"), head(sides[1], "at home")],
			lists,
		},
		worth: 27,
	};
};

// HOW THEY COME IN, a line a side: a streak, a record at home or on the road
// far from even, the last game it played.
const STREAK_LEAST = 3;
const PLACE_LEAST = 6;
const PLACE_FAR = 0.25;
const factsCard = (sides: readonly [StorySide, StorySide]): Made => {
	let worth = 0;
	const facts = sides.map((s, side) => {
		const out: string[] = [];
		const n = Math.abs(s.streak ?? 0);
		if (n >= STREAK_LEAST) {
			out.push(`${s.streak! > 0 ? "Won" : "Lost"} ${n} straight`);
			worth = Math.max(worth, 34 + 6 * n);
		}
		const [w, l] = s.place ?? [0, 0];
		if (w + l >= PLACE_LEAST && Math.abs(w / (w + l) - 0.5) >= PLACE_FAR) {
			out.push(`${wl(w, l)} ${side === 1 ? "at home" : "on the road"}`);
			worth = Math.max(worth, 48);
		}
		const last = s.recent?.[0];
		if (out.length < 2 && last && last.pts[0] !== last.pts[1]) {
			out.push(
				`Last game: ${last.pts[0] > last.pts[1] ? "beat" : "lost to"} ${last.opp} ${Math.max(...last.pts)}-${Math.min(...last.pts)}`,
			);
		}
		return out;
	}) as [string[], string[]];
	return worth > 0
		? {
				card: { id: "facts", shape: "facts", title: "Coming In", facts },
				worth,
			}
		: undefined;
};

// WHERE THEY STAND: the two of them in one conference, and those round them.
const TABLE_ROWS = 6;
const TABLE_LEAST = 10;
const standingsCard = (
	sides: readonly [StorySide, StorySide],
	standings: readonly StoryStandings[] | undefined,
): Made => {
	const both = standings?.find((c) =>
		sides.every((s) => c.teams.some((t) => t.tid === s.tid)),
	);
	if (!both) {
		return undefined;
	}
	const { teams } = both;
	const at = sides.map((s) => teams.findIndex((t) => t.tid === s.tid));
	const [top, low] = [Math.min(...at), Math.max(...at)];
	const gp = (k: number) => teams[k]!.won + teams[k]!.lost + teams[k]!.tied;
	if (gp(top) < TABLE_LEAST || low - top >= TABLE_ROWS) {
		return undefined;
	}
	// (From the top, if the lower of them is that high up; else down to it,
	// one more under it.)
	const from =
		low < TABLE_ROWS
			? 0
			: Math.max(
					0,
					Math.min(top, low + 2 - TABLE_ROWS, teams.length - TABLE_ROWS),
				);
	return {
		card: {
			id: "standings",
			shape: "table",
			title: `${both.name} Standings`,
			places: teams.slice(from, from + TABLE_ROWS).map((t) => {
				const side = sides.findIndex((s) => s.tid === t.tid);
				return {
					rank: t.rank,
					name: t.region || t.name,
					wl: wl(t.won, t.lost, t.tied),
					gb: t.gb === 0 ? "-" : String(t.gb),
					...(side >= 0 ? { side: side as 0 | 1 } : {}),
				};
			}),
		},
		worth: (low - top <= 2 ? 62 : 44) - (top < 4 ? 0 : 12),
	};
};

// THE CARDS there's something to show on, those with the most to say first.
// `names`: each side's name as the cards write it ("Celtics", "Duke").
// (`standings`: a pro game's. In the playoffs neither those nor how the two
// came in over the regular season.)
export const leadInCardsOf = (
	data: LeadInStoryData | undefined,
	names: readonly [string, string],
	standings?: readonly StoryStandings[],
): LeadInCard[] => {
	if (!data) {
		return [];
	}
	const { sides, playoffs } = data;
	return [
		seriesCard(data, names),
		playoffs ? undefined : factsCard(sides),
		playoffs ? undefined : standingsCard(sides, standings),
		injuriesCard(sides),
		leadersCard(sides, !!playoffs),
		formCard(sides),
	]
		.flatMap((m) => (m ? [m] : []))
		.sort((a, b) => b.worth - a.worth)
		.map((m) => m.card);
};
