import type { RecapGame, RecapTeam } from "./getDayGamesForRecap.ts";
import type { RecapCollegeTourney } from "./recapCollege.ts";
import {
	cap,
	nick,
	numWord,
	ordinal,
	poss,
	seeded,
	theNick,
} from "./recapText.ts";

// A COLLEGE GAME IN COLLEGE WORDS. The recap engine writes a college game as
// it writes a pro one (a school's nickname is a club's), and these say what
// only a college game has: a school's Top 25 rank ("the No. 12 Blue
// Herons"), its conference record beside its overall one ("(14-3, 5-1
// CPC)"), the tournament a game is in and what it meant ("to reach the
// Regional Semifinals", "The Seahawks' season ended at 22-11"), a ranked
// school beaten, a conference race. Rank and seed come from the game
// (recapCollege.ts); names of tournaments and rounds from the league's own
// or its School Info file, never written in here.

type Shape = { winner: RecapTeam; loser: RecapTeam };

export const isCollegeGame = (game: RecapGame): boolean =>
	game.college !== undefined;

// The national tournament and the second one show seeds where the season
// shows ranks.
const seededGame = (game: RecapGame) => {
	const kind = game.college?.tourney?.kind;
	return (kind === "ncaa" || kind === "nit") && !game.college?.tourney?.placing;
};

// "No. 12" before a school, or "No. 3 seed" in a seeded tournament: a
// headline's tag.
export const headTag = (t: RecapTeam, game: RecapGame): string | undefined => {
	const c = t.college;
	if (!c) {
		return undefined;
	}
	if (seededGame(game)) {
		return c.seed !== undefined ? `No. ${c.seed} seed` : undefined;
	}
	return c.rank !== undefined ? `No. ${c.rank}` : undefined;
};

// The same in a sentence: "No. 12", "third-seeded".
export const bodyTag = (t: RecapTeam, game: RecapGame): string | undefined => {
	const c = t.college;
	if (!c) {
		return undefined;
	}
	if (seededGame(game)) {
		return c.seed !== undefined ? seeded(c.seed) : undefined;
	}
	return c.rank !== undefined ? `No. ${c.rank}` : undefined;
};

// A school as a headline names it: "No. 12 Blue Herons".
export const headName = (t: RecapTeam, game: RecapGame): string => {
	const tag = headTag(t, game);
	return tag ? `${tag} ${nick(t)}` : nick(t);
};

// "14-3, 5-1 CPC": the overall record, and the conference one once it has
// played a conference game.
export const collegeRecord = (t: RecapTeam): string | undefined => {
	const rec = t.record;
	if (!rec || rec.won + rec.lost === 0) {
		return undefined;
	}
	const c = t.college;
	const conf =
		c?.confRecord && c.conf
			? `, ${c.confRecord.won}-${c.confRecord.lost} ${c.conf}`
			: "";
	return `${rec.won}-${rec.lost}${conf}`;
};

// THE RANK AND THE RECORD on each school's first plain mention in the
// lede: "The No. 12 Blue Herons (14-3, 5-1 CPC) rolled past the Seahawks
// (9-8, 2-4 CPC)". The record only where the body has not said it ("improved
// to 14-3").
export const withCollegeTags = (
	paragraphs: string[],
	game: RecapGame,
	shape: Shape,
): string[] => {
	const out = [...paragraphs];
	// Two 16 seeds: the winner's seed says it.
	const sameSeed =
		seededGame(game) &&
		shape.winner.college?.seed !== undefined &&
		shape.winner.college.seed === shape.loser.college?.seed;
	for (const t of [shape.winner, shape.loser]) {
		const rec = collegeRecord(t);
		const overall = t.record ? `${t.record.won}-${t.record.lost}` : "";
		const stated =
			overall !== "" &&
			new RegExp(String.raw`(?<![\d-])${overall}(?![\d-])`).test(
				paragraphs.join(" "),
			);
		const tag = sameSeed && t === shape.loser ? undefined : bodyTag(t, game);
		const re = new RegExp(
			String.raw`\b([Tt]he (?:visiting )?)${nick(t)}(?=[ ,.;:])(?!')`,
		);
		const m = re.exec(out[0] ?? "");
		if (!m) {
			continue;
		}
		const named = `${m[1]}${tag ? `${tag} ` : ""}${nick(t)}${
			rec && !stated ? ` (${rec})` : ""
		}`;
		out[0] = `${out[0]!.slice(0, m.index)}${named}${out[0]!.slice(m.index + m[0].length)}`;
	}
	return out;
};

// "Semifinal" -> "Semifinals", as a round reads after "the".
export const roundWord = (round: string) =>
	/(?:semi|quarter)final$/i.test(round) ? `${round}s` : round;

const isTitle = (t: RecapCollegeTourney | undefined) =>
	!!t && !t.placing && t.fromLast === 0;

// WHERE THE GAME WAS, after the score in the lede: " in the First Round of
// the National Tournament", " to reach the Regional Final", " to win the
// Coastal Piedmont Tournament", " in the Maui Invitational's 3rd Place
// game", " in the Mid-South Challenge".
export const collegeWhere = (game: RecapGame): string => {
	const c = game.college;
	const t = c?.tourney;
	if (!t) {
		return c?.label ? ` in the ${c.label}` : "";
	}
	if (t.placing) {
		return t.placing === "Consolation"
			? ` in a consolation game of the ${t.name}`
			: ` in the ${t.placing} game of the ${t.name}`;
	}
	if (t.fromLast === 0) {
		return t.kind === "ncaa"
			? ` to win the ${t.round}`
			: ` to win the ${t.name}`;
	}
	if (t.kind === "ncaa" && t.fromLast <= 3 && t.nextRound) {
		return ` to reach the ${roundWord(t.nextRound)}`;
	}
	if (t.fromLast === 1 && t.kind !== "ncaa") {
		return ` to reach the ${t.name} championship game`;
	}
	return ` in the ${roundWord(t.round)} of the ${t.name}`;
};

// A headline's end for a tournament game that won something, or undefined.
export const collegeHeadTail = (game: RecapGame): string | undefined => {
	const t = game.college?.tourney;
	if (!t || t.placing) {
		return undefined;
	}
	if (t.fromLast === 0) {
		return t.kind === "ncaa"
			? `win ${t.round.replace(/^the /i, "")}`
			: `win ${t.name}`;
	}
	if (t.kind === "ncaa" && t.fromLast <= 3 && t.nextRound) {
		return `reach ${roundWord(t.nextRound)}`;
	}
	return undefined;
};

// A ranked school beaten by one that isn't, or by one ranked well below it.
export const rankUpset = (game: RecapGame, shape: Shape): boolean => {
	if (!game.college || seededGame(game)) {
		return false;
	}
	const l = shape.loser.college?.rank;
	const w = shape.winner.college?.rank;
	return l !== undefined && (w === undefined || w >= l + 10);
};

// A seed beating one four or more lines better in a seeded tournament.
export const seedUpset = (game: RecapGame, shape: Shape): boolean => {
	if (!seededGame(game)) {
		return false;
	}
	const w = shape.winner.college?.seed;
	const l = shape.loser.college?.seed;
	return w !== undefined && l !== undefined && w >= l + 4;
};

// WHAT IT MEANT, after the lede: a title's automatic bid, a season over, a
// ranked school beaten, a conference race. (Who the winner plays next is
// the Up next part's.) Each sentence is checked against what the
// piece has already said.
export const collegeStakes = (
	game: RecapGame,
	shape: Shape,
	written: string,
): string[] => {
	const c = game.college;
	if (!c) {
		return [];
	}
	const out: string[] = [];
	const W = theNick(shape.winner);
	const L = theNick(shape.loser);
	const t = c.tourney;
	if (t && !t.placing) {
		if (isTitle(t)) {
			if (t.kind === "confTourney" && t.bidTo) {
				out.push(
					`${cap(W)} earned the ${shape.winner.college?.conf ?? "conference"}'s automatic bid to the ${t.bidTo}.`,
				);
			}
		}
		if (t.kind === "ncaa" || t.kind === "nit") {
			const rec = shape.loser.record;
			out.push(
				rec
					? `${cap(poss(L))} season ended at ${rec.won}-${rec.lost}.`
					: `${cap(poss(L))} season is over.`,
			);
		}
	}
	// A ranked school beaten.
	const lRank = shape.loser.college?.rank;
	if (lRank !== undefined && !seededGame(game)) {
		const wins = shape.winner.college?.rankedWins;
		if (wins !== undefined && shape.winner.college?.rank === undefined) {
			out.push(
				wins === 0
					? `It was ${poss(W)} first win over a ranked team this season.`
					: `It was ${poss(W)} ${ordinal(wins + 1)} win over a ranked team this season.`,
			);
		}
	}
	// The conference race.
	for (const [team, won] of [
		[shape.winner, true],
		[shape.loser, false],
	] as const) {
		const st = team.college?.standing;
		const conf = team.college?.conf;
		const rec = team.college?.confRecord;
		if (!st || !conf || !rec) {
			continue;
		}
		const S = cap(theNick(team));
		if (st.clinched === "title") {
			out.push(
				`${S} clinched the ${conf} regular-season title${won ? "" : " despite the loss"}.`,
			);
			continue;
		}
		if (st.clinched === "share") {
			out.push(
				`${S} clinched at least a share of the ${conf} regular-season title${won ? "" : " despite the loss"}.`,
			);
			continue;
		}
		// Early in league play, places mean little.
		if (rec.won + rec.lost < 4) {
			continue;
		}
		if (won && st.rank === 1 && !st.tied && (st.rankBefore ?? 1) > 1) {
			out.push(
				`${S} moved into sole possession of first place in the ${conf}.`,
			);
		} else if (!won && st.rankBefore === 1 && st.rank > 1) {
			out.push(`${S} fell out of first place in the ${conf}.`);
		} else if (won && st.rank === 1 && st.lead !== undefined && st.lead >= 2) {
			out.push(
				`${S} lead the ${conf} by ${st.lead === Math.floor(st.lead) ? numWord(st.lead) : st.lead} games.`,
			);
		} else if (won && st.rank === 1 && st.tied) {
			out.push(`${S} are tied for first in the ${conf}.`);
		}
	}
	return out.filter((s) => !written.includes(s));
};

// A college night's roundup: each ranked or seeded school's first mention in
// each paragraph and each item of the list carries its rank, as a Top 25
// roundup tells it ("No. 3 Bulldogs 72, Captains 60: ... and the No. 3
// Bulldogs pulled away").
export const withCollegeDayTags = (
	text: string,
	games: RecapGame[],
): string => {
	const tags: { name: string; tag: string; head?: string; rank?: string }[] =
		[];
	for (const game of games) {
		for (const t of game.teams) {
			const tag = bodyTag(t, game);
			if (tag && !tags.some((x) => x.name === nick(t))) {
				const rank = t.college?.rank;
				tags.push({
					name: nick(t),
					tag,
					head: headTag(t, game),
					...(rank !== undefined && !seededGame(game)
						? { rank: `No. ${rank}` }
						: {}),
				});
			}
		}
	}
	if (tags.length === 0) {
		return text;
	}
	const escape = (name: string) =>
		name.replaceAll(/[$()*+.?[\\\]^{|}]/g, String.raw`\$&`);
	return text
		.split("\n")
		.map((line, i) => {
			if (line.startsWith("#")) {
				return line;
			}
			// The headline (ranks and seeds) and the deck under it (ranks):
			// "Sequoias upset No. 9 Longleafs".
			if (/^\*/.test(line)) {
				const head = i === 0 && line.startsWith("**");
				let out = line;
				for (const x of tags) {
					const tag = head ? x.head : x.rank;
					if (!tag) {
						continue;
					}
					const re = new RegExp(
						String.raw`(?<![A-Z][\w'\u2019.-]* |No\. \d+ |seed |-seeded )\b${escape(x.name)}\b`,
					);
					out = out.replace(re, `${tag} ${x.name}`);
				}
				return out;
			}
			let out = line;
			for (const { name, tag } of tags) {
				const re = new RegExp(
					String.raw`\b([Tt]he )${escape(name)}(?=[ ,.;:])(?!')`,
				);
				out = out.replace(re, (_m, the: string) => `${the}${tag} ${name}`);
			}
			return out;
		})
		.join("\n");
};
