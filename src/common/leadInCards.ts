import { helpers } from "./helpers.ts";

// THE LEAD-IN'S STORY CARDS: what a broadcast's pregame puts up about the
// game between its looks at the building - the two teams side by side, this
// season's meetings and all the ones before, who is out, who leads them,
// how they come in. All of it the league's own numbers as they stood at the
// tip (the worker's leadInStories.ts - a live game is watched after it was
// played, so nothing of it, or of its day, gets in), and every word on them
// a fixed label or a number: no writing about the game.
//
// One set of cards, every broadcast's: each draws them in its own look (see
// LeadInCardSkin, LeadInCard.tsx), the game's own where it has none.

// WHAT THE WORKER SENDS (box score's gamecast.stories): each side's
// numbers, road side first.
export type StoryTape = {
	gp: number;
	pts: number;
	opp: number;
	trb: number;
	ast: number;
	fgPct?: number;
	tpPct?: number;
	// Its place among the level's teams in each (1 the best: fewest allowed),
	// the regular season's only.
	ranks?: Partial<Record<TapeStat, number>>;
	// Its playoff games', not its season's.
	playoffs?: boolean;
};
export type TapeStat = "pts" | "opp" | "trb" | "ast" | "fgPct" | "tpPct";

export type StorySide = {
	tid: number;
	tape?: StoryTape;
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
export type StarLine = {
	tid: number;
	pid: number;
	name: string;
	label?: string;
	rows: StarRow[];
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

// WHAT A CARD SHOWS, in one of two shapes every skin draws: side by side,
// a row at a time (`compare`: a figure each side, a label between, the one
// ahead lit, a bar under them sharing it out); or each side's own list
// (`lists`).
export type CardRow = {
	label: string;
	v: [string, string];
	// Its place (a rank, "3rd"), small after it.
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
export type LeadInCardId = "tape" | "series" | "injuries" | "leaders" | "form";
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
);

// The order they're put up in (and the first, the one the lead-in over the
// 3D has room for - see leadIn.ts).
const ORDER: LeadInCardId[] = ["tape", "series", "injuries", "leaders", "form"];

const one = (n: number) => n.toFixed(1);
const pct = (n: number) => n.toFixed(1);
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

const tapeCard = (
	sides: readonly [StorySide, StorySide],
	college: boolean,
): LeadInCard | undefined => {
	const [a, b] = [sides[0].tape, sides[1].tape];
	if (!a || !b) {
		return undefined;
	}
	const rows: CardRow[] = [];
	const rank = (t: StoryTape, s: TapeStat) =>
		t.ranks?.[s] !== undefined ? helpers.ordinal(t.ranks[s]) : undefined;
	const row = (
		label: string,
		s: TapeStat,
		show: (n: number) => string,
		// Fewer is better.
		low = false,
	) => {
		const x = a[s];
		const y = b[s];
		if (x === undefined || y === undefined) {
			return;
		}
		const ra = rank(a, s);
		const rb = rank(b, s);
		rows.push({
			label,
			v: [show(x), show(y)],
			...(ra || rb ? { note: [ra, rb] as CardRow["note"] } : {}),
			...(show(x) !== show(y)
				? { edge: (low ? x < y : x > y) ? (0 as const) : (1 as const) }
				: {}),
			// (Fewer allowed: the bigger share.)
			share: low ? share(y, x) : share(x, y),
		});
	};
	row("Points", "pts", one);
	row("Allowed", "opp", one, true);
	row("Rebounds", "trb", one);
	row("Assists", "ast", one);
	row("FG%", "fgPct", pct);
	row("3PT%", "tpPct", pct);
	const playoffs = !!(a.playoffs && b.playoffs);
	return {
		id: "tape",
		shape: "compare",
		title: "Tale of the Tape",
		sub: playoffs
			? "Playoff averages"
			: college
				? "Season averages · national rank"
				: "Season averages · league rank",
		rows,
	};
};

const seriesCard = (
	data: LeadInStoryData,
	names: readonly [string, string],
): LeadInCard | undefined => {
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
	return {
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
};

// (A long list cut to what a card has room for.)
const MAX_LINES = 5;

const injuriesCard = (
	sides: readonly [StorySide, StorySide],
): LeadInCard | undefined => {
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
	return {
		id: "injuries",
		shape: "lists",
		title: "Injury Report",
		lists,
		empty: "No injuries",
	};
};

const CATS = { pts: "Points", trb: "Rebounds", ast: "Assists" } as const;
const leadersCard = (
	sides: readonly [StorySide, StorySide],
	playoffs: boolean,
): LeadInCard | undefined => {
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
		id: "leaders",
		shape: "lists",
		title: "Team Leaders",
		sub: playoffs ? "Playoffs, per game" : "Per game",
		lists,
	};
};

const streakWords = (n: number | undefined) =>
	!n ? undefined : n > 0 ? `Won ${n}` : `Lost ${-n}`;

const formCard = (
	sides: readonly [StorySide, StorySide],
): LeadInCard | undefined => {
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
		id: "form",
		shape: "lists",
		title: "Last 5 Games",
		heads: [head(sides[0], "on the road"), head(sides[1], "at home")],
		lists,
	};
};

// THE CARDS, in the order they go up: those there's something to show on.
// `names`: each side's name as the cards write it ("Celtics", "Duke").
export const leadInCardsOf = (
	data: LeadInStoryData | undefined,
	names: readonly [string, string],
	college = false,
): LeadInCard[] => {
	if (!data) {
		return [];
	}
	const made: Record<LeadInCardId, LeadInCard | undefined> = {
		tape: tapeCard(data.sides, college),
		series: seriesCard(data, names),
		injuries: injuriesCard(data.sides),
		leaders: leadersCard(data.sides, !!data.playoffs),
		form: formCard(data.sides),
	};
	return ORDER.flatMap((id) => (made[id] ? [made[id]] : []));
};
