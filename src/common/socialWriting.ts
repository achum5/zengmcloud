// SAYING IT.
//
// The last stage: a cast slot (this account, this event) becomes a line of
// text. Everything that decides WHO speaks and WHAT ABOUT already happened, so
// this file only has to answer "how would this particular account put it".
//
// Three rules hold the quality line.
//
// NUMBERS COME FROM FACTS, FULL STOP. A template can only interpolate what the
// event handed it, and verifyPostNumbers reads the finished string back and
// checks every numeral in it against those facts. An account with a low
// accuracy dial gets to be wrong about what a result MEANS - it can call a
// two-point win a statement, or a career night a fluke - and never about what
// the result WAS. A feed that misreports a score is broken, not characterful.
//
// TEMPLATES ARE TAGGED, NOT DUPLICATED. Writing eight tone variants of twelve
// event types would be ninety-six banks nobody could keep consistent, and each
// would be thin. Instead every line declares which tones it suits and what has
// to be true for it to apply, and the pool for a post is whatever survives that
// filter. A tone with wide taste draws from a large bank; a narrow one draws
// from a small, well-chosen one.
//
// VOICE IS A SEPARATE PASS. Casing, emoji, shouting, swearing and catchphrases
// are applied AFTER a line is chosen, so one template serves five hundred
// accounts and reads differently in each. This is the only reason a league of
// this size is writable at all.

import type { PhrasePool } from "./phrasePool.ts";
import type { ResolvedSocialAccount } from "./socialAccounts.ts";
import type { SocialEvent } from "./socialEvents.ts";
import type { SocialPersonality, SocialTone } from "./socialPersonality.ts";
import { NO_QUIRKS, type SocialQuirks } from "./socialQuirks.ts";

// Where an account sits relative to what happened. Computed once so templates
// can be written from a point of view rather than re-deriving it - and so a
// homer for the losing team can never draw a celebration line.
export type Stance = "for" | "against" | "neutral";

// The subject of a league-log line: up to the first comma, parenthesis or
// "in game/the", and never more than eight words. "PF Zach Ackerman was
// injured" out of "PF Zach Ackerman was injured (Sprained Knee, out for 10
// games)"; "The Crabs defeated the Gangsters" out of the series update.
// A LEAD MUST BE A CLAUSE, NOT THE FIRST EIGHT WORDS. The cap above is there
// for the injury log's parenthetical, and on a transaction it cut mid-phrase:
// "The Chicago Bulls traded Herb Brooks to the", "The Denver Nuggets signed Obi
// Brooks for 4". Both went out on the timeline exactly like that.
//
// So a lead may not end on a word that is plainly waiting for another one, and
// a cap that lands on one is abandoned rather than patched - the clause the
// comma cut already found is a better sentence than eight words and a shrug.
const DANGLING = new Set([
	"a",
	"an",
	"the",
	"to",
	"for",
	"of",
	"in",
	"on",
	"at",
	"by",
	"with",
	"from",
	"and",
	"or",
	"but",
	"as",
	"into",
	"over",
	"after",
	"before",
	"his",
	"her",
	"their",
	"its",
	"this",
	"that",
	"than",
	"who",
	"was",
	"were",
	"is",
	"are",
	"has",
	"have",
	"had",
]);

const endsDangling = (text: string): boolean => {
	const last = text
		.split(" ")
		.at(-1)
		?.toLowerCase()
		.replace(/[^a-z0-9$]/g, "");
	return (
		last === undefined ||
		last === "" ||
		DANGLING.has(last) ||
		/^\d+$/.test(last)
	);
};

const trimDangling = (text: string): string => {
	let out = text;
	while (out.includes(" ") && endsDangling(out)) {
		out = out.slice(0, out.lastIndexOf(" "));
	}
	return out;
};

export const leadOf = (summary: string): string => {
	const cut = summary.search(/,| \(| in (?=game |the |a )/);
	const clause = (cut === -1 ? summary : summary.slice(0, cut)).replace(
		/[!.]+$/,
		"",
	);
	const words = clause.split(" ");
	if (words.length > 8) {
		const capped = words.slice(0, 8).join(" ");
		// Take the cap only when it leaves something that can end a sentence.
		if (!endsDangling(capped)) {
			return capped;
		}
	}
	return trimDangling(clause);
};

// Topics that are bad news for everybody involved, whatever the account's
// loyalty. Kept as a set rather than a flag on the event because it is a
// property of the SUBJECT, not of how it was reported.
const BAD_NEWS_TOPICS = new Set(["injury"]);

// NOT EVERY NON-INJURY IS A CELEBRATION. `bad` was read off the topic, and a
// topic is too blunt: "milestone" covers a fifty-point night and a man's
// retirement, so a club account answered "Reggie Carter of the 76ers retired"
// with "Let's go." The league's own event type is exact where the topic is
// not, so the handful that nobody cheers are named here.
//
// A release is on the list for the same reason: whichever side of it you are
// on, no account posts an exclamation about a player being cut.
const SOMBRE_LEAGUE_EVENTS = new Set([
	"retired",
	"release",
	"refuseToSign",
	"tragedy",
	"injured",
]);

export const stanceOf = (
	account: ResolvedSocialAccount,
	event: SocialEvent,
): Stance => {
	const side = account.personality.loyaltyTid ?? account.tid;
	if (side === undefined) {
		return "neutral";
	}
	const winner = event.facts.winnerTid;
	const loser = event.facts.loserTid;
	if (typeof winner === "number" && side === winner) {
		return "for";
	}
	if (typeof loser === "number" && side === loser) {
		return "against";
	}
	// A performance event names one team; being on it is being for it.
	if (typeof event.facts.tid === "number" && side === event.facts.tid) {
		return event.facts.won === false ? "against" : "for";
	}
	return "neutral";
};

// ---------------------------------------------------------------- FRAMES
//
// The shape of what happened, computed from facts once. Templates read these
// rather than doing arithmetic, so a line can be written about "a blowout"
// without every author re-deciding what counts as one.

export type GameFrame = {
	kind: "game";
	// The franchise itself, which changes what it will say about a loss.
	corporate: boolean;
	// A player on one of these teams speaks in the first person plural. The
	// same result said by a beat writer and by the guy who played in it are
	// different sentences, and nothing else in the pipeline can tell them
	// apart once the line is chosen.
	insider: boolean;
	winner: string;
	loser: string;
	// Nickname only ("Celtics"), for the voices that would never say the
	// whole thing. Falls back to the full name when the event predates it.
	winnerNick: string;
	loserNick: string;
	winnerAbbrev: string;
	loserAbbrev: string;
	winnerPts: number;
	loserPts: number;
	margin: number;
	// Both teams' points added up, which is a real fact on the event rather
	// than arithmetic done in a template - the number checker refuses any
	// numeral it cannot source, and it caught this exact shortcut once already.
	combined: number;
	ot: number;
	playoffs: boolean;
	// The game ended a series. For the loser it is the last game of a season.
	elimination: boolean;
	upset: boolean;
	blowout: boolean;
	nailbiter: boolean;
	streak?: number;
	skid?: number;
	stance: Stance;
};

export type PerformanceFrame = {
	kind: "performance";
	// Whose line this is, from the speaker's seat. The first sample day had
	// Chris Bosh's own account posting "chris bosh finished with 36", which is
	// the single most obviously generated thing a feed like this can do.
	viewer: "self" | "teammate" | "other";
	name: string;
	pts: number;
	reb: number;
	ast: number;
	stl: number;
	blk: number;
	tov: number;
	fga: number;
	fta: number;
	tsp?: number;
	tripleDouble: boolean;
	doubles: number;
	won: boolean;
	opponent: string;
	huge: boolean;
	// A stinker, not a star turn: heavy volume, dreadful efficiency. Gets its
	// own bank, because every existing performance template is a compliment.
	cold: boolean;
	stance: Stance;
};

export type SummaryFrame = {
	kind: "summary";
	summary: string;
	// Whether this account IS the person the league's line is about. The log
	// writes in the third person, so a player account passing it along says
	// "derek moore had 13 points" about himself - which is the same tell the
	// performance banks already had to fix.
	aboutMe: boolean;
	// A player account, which should REACT to the league's news rather than
	// read it out. Reciting a wire line is what a media account does.
	player: boolean;
	// News nobody celebrates. An injury or a firing still gets posted about,
	// and a doomer still gets to be a doomer about it, but "Let's go." under
	// somebody's torn ankle is the worst line this feed can print.
	bad: boolean;
	// THIS MAN IS HURT, which is a narrower question than "do not cheer this"
	// and used to be the same flag. Widening `bad` to cover a retirement then
	// answered somebody's career with "Speedy recovery." and "Rehab starts
	// now." Only the lines about a body go through here.
	injury: boolean;
	// The league's own event name ("retired", "release", "trade"), which is
	// exact where the topic is blunt - "milestone" carries both a fifty-point
	// night and a man's last game.
	leagueType: string;
	// What KIND of news. A trade, an award and a playoff berth all arrive here
	// as one line of the league's prose, and treating them identically is what
	// made every account sound like the same wire service reading the same
	// sentence. Templates specialise on this.
	topic: SocialEvent["topic"];
	// The subject of the news, clipped: "The Snipers defeated the Aztecs"
	// rather than the whole sentence with the score, the game number and the
	// series state. The wire voices quote the full line; everyone else
	// mentions the subject and reacts, because four fan accounts pasting the
	// same press release with different tails is still four copies of the
	// press release.
	lead: string;
	stance: Stance;
};

// THE STATE OF THE SEASON, as opposed to the state of one game. What an
// account says about a team's run, its record or the race it is in - the
// talk that fills a real timeline between the box scores.
export type StandingsFrame = {
	kind: "standings";
	team: string;
	nick: string;
	abbrev: string;
	won: number;
	lost: number;
	rank: number;
	gamesBack: number;
	streak: number;
	hot: boolean;
	cold: boolean;
	first: boolean;
	worst: boolean;
	race: boolean;
	// A playoff series, counted up to tonight.
	series: boolean;
	// This series ended tonight, and `lead` is the winner's game count.
	decided: boolean;
	sweep: boolean;
	lead: number;
	behind: number;
	clinching: boolean;
	tied: boolean;
	rival: string;
	rivalNick: string;
	rivalAbbrev: string;
	rivalWon: number;
	rivalLost: number;
	// Games between this team and the rival.
	gap: number;
	// The account's own team, which changes everything it will say. For a
	// series, `mine` is the side that LEADS it - so a fan of the team going
	// out needs its own flag, and had exactly one line without it.
	mine: boolean;
	involved: boolean;
	trailing: boolean;
	stance: Stance;
};

export type Frame =
	| GameFrame
	| PerformanceFrame
	| SummaryFrame
	| StandingsFrame;

const num = (facts: SocialEvent["facts"], key: string): number => {
	const value = facts[key];
	return typeof value === "number" ? value : 0;
};

const str = (facts: SocialEvent["facts"], key: string): string => {
	const value = facts[key];
	return typeof value === "string" ? value : "";
};

export const frameFor = (
	account: ResolvedSocialAccount,
	event: SocialEvent,
): Frame | undefined => {
	const stance = stanceOf(account, event);
	const f = event.facts;

	if (event.type === "gameResult") {
		const margin = num(f, "margin");
		const side = account.personality.loyaltyTid ?? account.tid;
		return {
			kind: "game",
			corporate: account.personality.tone === "corporate",
			insider:
				account.kind === "player" &&
				side !== undefined &&
				event.tids.includes(side),
			winner: str(f, "winnerName"),
			loser: str(f, "loserName"),
			winnerNick: str(f, "winnerNick") || str(f, "winnerName"),
			loserNick: str(f, "loserNick") || str(f, "loserName"),
			winnerAbbrev: str(f, "winnerAbbrev"),
			loserAbbrev: str(f, "loserAbbrev"),
			winnerPts: num(f, "winnerPts"),
			loserPts: num(f, "loserPts"),
			margin,
			combined: num(f, "combined"),
			ot: num(f, "overtimes"),
			playoffs: f.playoffs === true,
			// This game ended a playoff series, so for the losing side there is
			// no next one.
			elimination: f.elimination === true,
			upset: f.upset === true,
			blowout: margin >= 20,
			nailbiter: margin <= 3 || num(f, "overtimes") > 0,
			streak: typeof f.winnerStreak === "number" ? f.winnerStreak : undefined,
			skid: typeof f.loserSkid === "number" ? f.loserSkid : undefined,
			stance,
		};
	}

	if (event.type === "performance") {
		const pts = num(f, "pts");
		const side = account.personality.loyaltyTid ?? account.tid;
		const viewer =
			account.pid !== undefined && event.pids.includes(account.pid)
				? "self"
				: account.kind === "player" &&
					  side !== undefined &&
					  event.tids.includes(side)
					? "teammate"
					: "other";
		return {
			kind: "performance",
			viewer,
			name: str(f, "name"),
			pts,
			reb: num(f, "reb"),
			ast: num(f, "ast"),
			stl: num(f, "stl"),
			blk: num(f, "blk"),
			tov: num(f, "tov"),
			fga: num(f, "fga"),
			fta: num(f, "fta"),
			tsp: typeof f.tsp === "number" ? f.tsp : undefined,
			tripleDouble: f.tripleDouble === true,
			doubles: num(f, "doubles"),
			won: f.won === true,
			opponent: str(f, "opponentAbbrev"),
			huge: (pts >= 40 || f.tripleDouble === true) && f.cold !== true,
			cold: f.cold === true,
			stance,
		};
	}

	if (
		(event.type === "standings" || f.series === true) &&
		typeof f.tid === "number"
	) {
		const side = account.personality.loyaltyTid ?? account.tid;
		const mine = side === f.tid;
		return {
			kind: "standings",
			team: str(f, "teamName"),
			nick: str(f, "teamNick") || str(f, "teamName"),
			abbrev: str(f, "abbrev"),
			won: num(f, "won"),
			lost: num(f, "lost"),
			rank: num(f, "rank"),
			gamesBack: num(f, "gamesBack"),
			streak: num(f, "streak"),
			hot: f.hot === true,
			cold: f.cold === true,
			first: f.first === true,
			worst: f.worst === true,
			race: f.race === true,
			series: f.series === true,
			// The series is OVER, and this is the night it ended.
			decided: f.decided === true,
			sweep: f.sweep === true,
			lead: num(f, "lead"),
			behind: num(f, "behind"),
			clinching: f.clinching === true,
			tied: f.tied === true,
			rival: str(f, "rivalName"),
			rivalNick: str(f, "rivalNick") || str(f, "rivalName"),
			rivalAbbrev: str(f, "rivalAbbrev"),
			rivalWon: num(f, "rivalWon"),
			rivalLost: num(f, "rivalLost"),
			gap: num(f, "gap"),
			mine,
			involved: mine || (side !== undefined && side === num(f, "rivalTid")),
			trailing: !mine && side !== undefined && side === num(f, "rivalTid"),
			// A fan of the team in question is "for" it; a fan of the team it
			// is racing is "against". Everyone else is watching.
			stance: mine
				? f.cold === true || f.worst === true
					? "against"
					: "for"
				: side !== undefined && side === num(f, "rivalTid")
					? "against"
					: "neutral",
		};
	}

	const summary = str(f, "summary");
	if (summary === "") {
		// Nothing to say and no numbers to say it with. Better to post nothing
		// than to post a shape with a hole in it.
		return undefined;
	}
	return {
		kind: "summary",
		// A full stop, so a line that carries on after it reads as two
		// sentences. The league writes "was injured (Sprained ankle, out 3
		// weeks)" with none, and "...out 3 weeks) The rotation changes." ran
		// the two together.
		summary: /[!.?]$/.test(summary) ? summary : `${summary}.`,
		aboutMe: account.pid !== undefined && event.pids.includes(account.pid),
		player: account.kind === "player",
		// NOT THE SAME QUESTION. `bad` is "do not cheer this"; `injury` is "this
		// man is hurt". They were one flag, so widening `bad` to cover a
		// retirement answered a man's career with "Speedy recovery." and
		// "Rehab starts now."
		bad:
			BAD_NEWS_TOPICS.has(event.topic) ||
			SOMBRE_LEAGUE_EVENTS.has(str(f, "leagueType")),
		injury: event.topic === "injury" || str(f, "leagueType") === "injured",
		leagueType: str(f, "leagueType"),
		topic: event.topic,
		lead: leadOf(summary),
		stance,
	};
};

// ---------------------------------------------------------------- TEMPLATES

// "2nd", "23rd", "11th". The league table is ranked, and "2th" is the other
// tell a generated feed gives itself away with.
const nth = (n: number): string => {
	const teen = n % 100 >= 11 && n % 100 <= 13;
	const suffix = teen ? "th" : (["th", "st", "nd", "rd"][n % 10] ?? "th");
	return `${n}${suffix}`;
};

// "1 points" is the kind of thing that makes a whole feed look generated, and
// a margin of one is common. Every count that can legitimately be 1 goes
// through this.
const plural = (n: number, one: string, many = `${one}s`): string =>
	`${n} ${n === 1 ? one : many}`;

// AND THE SAME THING CENTRALLY, because a bank of three hundred templates
// cannot be audited by hand and the next one written will have the same bug.
// A corpus turned up "1 points to the Thunder" and "1 points on 1 turnovers"
// in templates whose guards made a value of one perfectly reachable.
//
// The \b before the 1 is what keeps this off "21 points": there is no word
// boundary between the 2 and the 1, so only a standalone 1 matches.
const SINGULARS: Record<string, string> = {
	points: "point",
	rebounds: "rebound",
	boards: "board",
	assists: "assist",
	turnovers: "turnover",
	blocks: "block",
	steals: "steal",
	shots: "shot",
	attempts: "attempt",
	trips: "trip",
	"free throws": "free throw",
	games: "game",
	nights: "night",
	wins: "win",
	losses: "loss",
	minutes: "minute",
	seasons: "season",
};
const ONE_OF = new RegExp(`\\b1 (${Object.keys(SINGULARS).join("|")})\\b`, "g");
const fixOnes = (text: string): string =>
	text.replace(ONE_OF, (_m, word: string) => `1 ${SINGULARS[word]!}`);

type Template<F extends Frame> = {
	// Stable across builds: the phrase ledger claims these so one line cannot
	// be used twice in a night, and an index would shift as banks grow.
	id: string;
	// Which tones this line suits. Omitted means any.
	tones?: SocialTone[];
	// What has to be true. Omitted means always.
	when?: (frame: F) => boolean;
	// No emoji, no shouting, whatever the account's dials say. A franchise
	// posting about a night it LOST is the one place the enthusiasm machinery
	// has to be switched off entirely.
	quiet?: boolean;
	// Which way THIS LINE leans, when that differs from which way the night
	// went. A fan account answering a defeat with "we are still the best thing
	// going" is defiant, not miserable, and pairing it with a skull - which is
	// what picking the emoji off the result alone did - reads as sarcasm
	// nobody wrote.
	mood?: "up" | "down";
	// THIS LINE SAYS SOMETHING. A template that quotes a number off the frame -
	// the margin, the rebounds, the turnovers - rather than one that would fit
	// under any post on any night. Replies prefer these; see writeFirstAcceptable.
	specific?: boolean;
	// THIS REPLY PUSHES BACK: it disagrees, corrects, needles or doubts. Only
	// a reply like that draws the original poster back into the thread - an
	// answer to "Exactly this." with "Keep scrolling" is a feud with a friend.
	push?: boolean;
	text: (frame: F) => string;
};

const ALL_TONES: SocialTone[] = [
	"wire",
	"beat",
	"hype",
	"snark",
	"doom",
	"wonk",
	"corporate",
	"unhinged",
];

const GAME_TEMPLATES: Template<GameFrame>[] = [
	// Wire and beat: what happened, no adjectives.
	{
		id: "game.final",
		tones: ["wire", "beat", "wonk"],
		text: (f) =>
			`FINAL: ${f.winnerAbbrev} ${f.winnerPts}, ${f.loserAbbrev} ${f.loserPts}.`,
	},
	{
		id: "game.beat.margin",
		tones: ["wire", "beat"],
		when: (f) => !f.nailbiter,
		text: (f) => `${f.winner} beat the ${f.loser} by ${f.margin}.`,
	},
	{
		id: "game.beat.close",
		tones: ["wire", "beat"],
		when: (f) => f.nailbiter && f.ot === 0,
		text: (f) =>
			`${f.winner} held on ${f.winnerPts}-${f.loserPts} over the ${f.loser}.`,
	},
	{
		id: "game.beat.ot",
		tones: ["wire", "beat", "hype"],
		when: (f) => f.ot > 0,
		text: (f) =>
			f.ot === 1
				? `${f.winner} needed overtime to get past the ${f.loser}, ${f.winnerPts}-${f.loserPts}.`
				: `${f.ot} overtimes. ${f.winner} ${f.winnerPts}, ${f.loser} ${f.loserPts}.`,
	},
	{
		id: "game.beat.blowout",
		tones: ["beat", "wonk", "snark"],
		when: (f) => f.blowout,
		text: (f) =>
			`Not close: ${f.winner} ${f.winnerPts}, ${f.loser} ${f.loserPts}.`,
	},
	// Stakes.
	{
		id: "game.playoffs",
		tones: ["wire", "beat", "hype"],
		when: (f) => f.playoffs,
		text: (f) => `Playoffs: ${f.winner} take it ${f.winnerPts}-${f.loserPts}.`,
	},
	{
		id: "game.upset",
		tones: ["beat", "snark", "hype"],
		when: (f) => f.upset,
		text: (f) => `So much for the line. ${f.winner} win by ${f.margin}.`,
	},
	{
		id: "game.streak",
		tones: ["beat", "hype", "wonk"],
		when: (f) => f.streak !== undefined && f.streak >= 4,
		text: (f) => `${f.streak} straight for the ${f.winner}.`,
	},
	{
		id: "game.skid",
		tones: ["beat", "snark", "doom"],
		when: (f) => f.skid !== undefined && f.skid >= 4,
		text: (f) => `${f.loser} have now lost ${f.skid} in a row.`,
	},
	// Supporting a winner.
	{
		id: "game.hype.win",
		tones: ["hype", "corporate", "unhinged"],
		when: (f) => f.stance === "for",
		text: (f) => `${f.winnerPts}-${f.loserPts}. That is how you do it.`,
	},
	{
		id: "game.hype.win.close",
		tones: ["hype", "unhinged"],
		when: (f) => f.stance === "for" && f.nailbiter,
		text: () => `I have aged ten years and I would watch it again right now`,
	},
	{
		id: "game.hype.win.blowout",
		tones: ["hype", "corporate", "unhinged"],
		when: (f) => f.stance === "for" && f.blowout,
		text: (f) => `By ${f.margin}. Not a typo.`,
	},
	{
		id: "game.corp.win",
		tones: ["corporate"],
		when: (f) => f.stance === "for",
		text: (f) => `Your ${f.winner} take it, ${f.winnerPts}-${f.loserPts}.`,
	},
	// Supporting a loser.
	{
		id: "game.doom.loss",
		tones: ["doom", "snark", "unhinged"],
		when: (f) => f.stance === "against",
		text: (f) => `${f.winnerPts}-${f.loserPts}. Same thing every night.`,
	},
	{
		id: "game.doom.loss.close",
		tones: ["doom", "unhinged"],
		when: (f) => f.stance === "against" && f.nailbiter,
		text: (f) =>
			`Lose by ${f.margin}. Somehow worse than getting run off the floor.`,
	},
	{
		id: "game.doom.loss.blowout",
		tones: ["doom", "snark", "unhinged"],
		when: (f) => f.stance === "against" && f.blowout,
		text: (f) => `Down ${f.margin}. Sell the team.`,
	},
	{
		id: "game.doom.streakless",
		tones: ["doom"],
		when: (f) => f.stance === "against" && f.skid !== undefined && f.skid >= 3,
		text: (f) => `${f.skid} in a row now. Nobody is coming to fix this.`,
	},
	// Neutral snark.
	{
		id: "game.snark.neutral",
		tones: ["snark", "unhinged"],
		when: (f) => f.stance === "neutral" && f.blowout,
		text: (f) => `The ${f.loser} were allowed to leave after that one.`,
	},
	{
		id: "game.wonk.margin",
		tones: ["wonk"],
		text: (f) =>
			`${f.winnerAbbrev} ${f.winnerPts}, ${f.loserAbbrev} ${f.loserPts}. Margin ${f.margin}.`,
	},
	{
		id: "game.take",
		tones: ["wire", "beat", "corporate"],
		text: (f) =>
			`${f.winner} take it over the ${f.loser}, ${f.winnerPts}-${f.loserPts}.`,
	},
	{
		id: "game.hold",
		tones: ["beat", "snark"],
		// The margin is all this knows about how the game went, and a
		// four-point final can have been anything. Twelve is a real cushion.
		when: (f) => !f.blowout && f.margin >= 12,
		text: (f) =>
			`Never really in doubt: ${f.winner} by ${f.margin} over the ${f.loser}.`,
	},
	{
		id: "game.beat.score",
		tones: ["wire", "beat", "wonk", "corporate"],
		text: (f) =>
			`${f.winnerAbbrev} ${f.winnerPts} — ${f.loserAbbrev} ${f.loserPts}.`,
	},
	{
		id: "game.snark.loser",
		tones: ["snark", "unhinged"],
		when: (f) => f.stance !== "against" && f.blowout,
		text: (f) => `Somebody check on the ${f.loser}.`,
	},
	{
		id: "game.hype.close",
		tones: ["hype", "unhinged"],
		when: (f) => f.stance === "for" && !f.nailbiter,
		text: (f) => `Win is a win. ${f.winnerPts}-${f.loserPts}.`,
	},
	{
		id: "game.doom.again",
		tones: ["doom", "snark"],
		when: (f) => f.stance === "against" && !f.nailbiter,
		text: (f) => `Another one. ${f.winnerPts}-${f.loserPts}.`,
	},
	{
		id: "game.wonk.pace",
		tones: ["wonk"],
		when: (f) => f.winnerPts + f.loserPts >= 220,
		text: (f) =>
			`${f.winnerPts + f.loserPts} combined. Nobody guarded anybody.`,
	},
	// ---- FILLING THE MATRIX ------------------------------------------------
	//
	// Measured the same way the reply bank was: how many distinct lines can
	// each tone produce about a win, a loss, and a game it has no stake in?
	// Five cells came back ZERO - a doomer whose team had just WON literally
	// could not post, and neither could an excitable account watching a game
	// it did not care about. A zero cell is not a quiet account; it is an
	// account that disappears from the feed on exactly the nights it should
	// be loudest.

	// DOOM ON A WIN. The whole point of the archetype: it does not enjoy this.
	{
		id: "game.doom.win",
		mood: "down",
		tones: ["doom"],
		when: (f) => f.stance === "for",
		text: (f) =>
			`${f.winner} got the ${f.loser}. Fine. It counts. It changes nothing.`,
	},
	{
		id: "game.doom.win.two",
		mood: "down",
		tones: ["doom", "snark"],
		when: (f) => f.stance === "for",
		text: (f) => `Beat the ${f.loser}. Enjoy it. It will not last.`,
	},
	{
		id: "game.doom.win.close",
		mood: "down",
		tones: ["doom", "snark"],
		when: (f) => f.stance === "for" && f.nailbiter,
		text: (f) =>
			`${f.winner} should not need a finish like that against the ${f.loser}.`,
	},
	{
		id: "game.doom.win.blowout",
		mood: "down",
		tones: ["doom"],
		when: (f) => f.stance === "for" && f.blowout,
		text: (f) =>
			`${f.winner} buried the ${f.loser}. One good night. We have had those before.`,
	},
	{
		id: "game.doom.win.streak",
		mood: "down",
		tones: ["doom", "snark"],
		when: (f) => f.stance === "for" && f.streak !== undefined && f.streak >= 3,
		text: (f) =>
			`${plural(f.streak ?? 0, "win")} in a row now. The run ends. It always ends.`,
	},
	{
		id: "game.doom.neutral",
		tones: ["doom", "snark"],
		when: (f) => f.stance === "neutral",
		text: (f) =>
			`${f.winner} beat the ${f.loser}. Somehow this is also bad for us.`,
	},
	{
		id: "game.doom.neutral.two",
		tones: ["doom"],
		when: (f) => f.stance === "neutral",
		text: (f) =>
			`${f.winner} handling the ${f.loser} while we watch. Its own punishment.`,
	},

	// HYPE ON A LOSS AND ON SOMEBODY ELSE'S GAME.
	{
		id: "game.hype.loss",
		mood: "up",
		tones: ["hype", "unhinged"],
		when: (f) => f.stance === "against",
		text: (f) =>
			`${f.winner} got us tonight. We are still the best thing going.`,
	},
	{
		id: "game.hype.loss.close",
		mood: "up",
		tones: ["hype", "unhinged"],
		when: (f) => f.stance === "against" && f.nailbiter,
		text: (f) =>
			`${plural(f.margin, "point")} to the ${f.winner}. That is nothing. We get them next time.`,
	},
	{
		id: "game.hype.loss.blowout",
		mood: "up",
		tones: ["hype", "unhinged"],
		when: (f) => f.stance === "against" && f.blowout,
		text: (f) => `Flush it. Burn the ${f.winner} tape. On to the next one.`,
	},
	{
		id: "game.hype.neutral",
		tones: ["hype", "unhinged"],
		when: (f) => f.stance === "neutral",
		text: (f) =>
			`${f.winner} ${f.winnerPts}, ${f.loser} ${f.loserPts}. Good watch.`,
	},
	{
		id: "game.hype.neutral.close",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => f.stance === "neutral" && f.nailbiter,
		text: (f) =>
			`${f.winner} and the ${f.loser} went to the wire. That is why you watch.`,
	},
	{
		id: "game.hype.neutral.big",
		tones: ["hype", "unhinged"],
		when: (f) => f.stance === "neutral" && f.blowout,
		text: (f) => `The ${f.winner} did not need most of the fourth quarter.`,
	},

	// UNHINGED ON A GAME IT HAS NO STAKE IN. Loud about nothing is the voice.
	{
		id: "game.unhinged.neutral",
		tones: ["unhinged", "snark"],
		when: (f) => f.stance === "neutral",
		text: (f) => `Somebody check on the ${f.loser}. ${f.winner} did that.`,
	},
	{
		id: "game.unhinged.neutral.two",
		tones: ["unhinged"],
		when: (f) => f.stance === "neutral",
		text: (f) =>
			`not my team not my problem but the ${f.winner} just did that to the ${f.loser}`,
	},

	// SNARK AND WONK, which had one or two lines each in most situations.
	{
		id: "game.snark.win",
		tones: ["snark"],
		when: (f) => f.stance === "for" && f.upset,
		text: (f) =>
			`Beat the ${f.loser}. Against all odds and most of the game plan.`,
	},
	{
		id: "game.snark.win.plain",
		tones: ["snark"],
		when: (f) => f.stance === "for" && !f.upset,
		text: (f) => `Beat the ${f.loser}. Try to contain yourselves.`,
	},
	{
		id: "game.snark.neutral.alt",
		tones: ["snark", "wonk"],
		when: (f) => f.stance === "neutral" && f.margin >= 12,
		text: (f) =>
			`${f.loser} lost to the ${f.winner} by ${f.margin} and it flattered them.`,
	},
	{
		id: "game.snark.close",
		tones: ["snark", "doom"],
		when: (f) => f.nailbiter,
		text: (f) =>
			`${f.winner} and the ${f.loser} both spent the last two minutes trying to lose it.`,
	},
	{
		id: "game.wonk.margin.alt",
		tones: ["wonk", "wire"],
		text: (f) =>
			`${f.winnerAbbrev} over ${f.loserAbbrev} by ${f.margin}. ${f.combined} combined.`,
	},
	{
		id: "game.wonk.pace.alt",
		tones: ["wonk", "wire"],
		when: (f) => f.combined >= 230,
		text: (f) =>
			`${f.combined} points between ${f.winnerAbbrev} and ${f.loserAbbrev}. Nobody guarded anybody.`,
	},
	{
		id: "game.wonk.low",
		tones: ["wonk", "beat"],
		when: (f) => f.combined <= 190,
		text: (f) =>
			`${f.winnerAbbrev} and ${f.loserAbbrev} combined for ${f.combined}. A grind from the tip.`,
	},

	// CORPORATE, which could say nothing at all about a game it lost or a game
	// somebody else played. A franchise account does post both; it just does
	// not gloat about the second or dwell on the first.
	{
		id: "game.corp.neutral",
		tones: ["corporate", "beat"],
		when: (f) => f.stance === "neutral",
		text: (f) => `${f.winner} ${f.winnerPts}, ${f.loser} ${f.loserPts}.`,
	},

	// WIRE, which is deliberately plain but had only four ways to say it.
	{
		id: "game.wire.short",
		tones: ["wire", "beat"],
		text: (f) =>
			`${f.winnerAbbrev} ${f.winnerPts} — ${f.loserAbbrev} ${f.loserPts}.`,
	},
	{
		id: "game.wire.over",
		tones: ["wire", "beat", "wonk"],
		text: (f) =>
			`${f.winner} over the ${f.loser}, ${f.winnerPts}-${f.loserPts}.`,
	},
	{
		id: "game.wire.playoffs",
		tones: ["wire", "wonk", "corporate"],
		when: (f) => f.playoffs,
		text: (f) =>
			`Postseason: ${f.winnerAbbrev} ${f.winnerPts}, ${f.loserAbbrev} ${f.loserPts}.`,
	},
];

// "29 pts, 20 reb" rather than "29 pts, 20 reb, 2 ast": nobody typing a line
// out includes the categories that don't matter, and the zero is worse - a
// graphic never prints it. Points always; anything else only when it is worth
// mentioning on its own.
const statLine = (f: PerformanceFrame, sep: string, gap: string): string =>
	(
		[
			[f.pts, "pts", 0],
			[f.reb, "reb", 6],
			[f.ast, "ast", 5],
			[f.stl, "stl", 4],
			[f.blk, "blk", 4],
		] as const
	)
		.filter(([value, , min]) => value >= min && (min > 0 || value > 0))
		.slice(0, 3)
		.map(([value, label]) => `${value}${gap}${label}`)
		.join(sep);

const PERFORMANCE_TEMPLATES: Template<PerformanceFrame>[] = [
	{
		id: "perf.line",
		tones: ["wire", "beat", "wonk"],
		text: (f) => `${f.name}: ${statLine(f, ", ", " ")} vs ${f.opponent}.`,
	},
	{
		id: "perf.scoring",
		tones: ["wire", "beat", "hype"],
		when: (f) => f.pts >= 30 && !f.tripleDouble,
		text: (f) => `${f.name} finished with ${f.pts}.`,
	},
	{
		id: "perf.td",
		tones: ALL_TONES,
		when: (f) => f.tripleDouble,
		text: (f) => `Triple-double for ${f.name}: ${f.pts}, ${f.reb}, ${f.ast}.`,
	},
	{
		id: "perf.huge",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => f.pts >= 40,
		text: (f) => `${f.pts} POINTS. ${f.name}.`,
	},
	{
		id: "perf.efficient",
		tones: ["wonk", "beat"],
		// Upper bound as well as lower: true shooting above 100 is arithmetically
		// impossible, and a generator that prints it once has destroyed its own
		// credibility for the rest of the league.
		when: (f) =>
			f.tsp !== undefined && f.tsp >= 65 && f.tsp <= 100 && f.pts >= 25,
		text: (f) => `${f.name} put up ${f.pts} on ${f.tsp}% true shooting.`,
	},
	{
		id: "perf.boards",
		tones: ["wire", "beat", "wonk", "hype"],
		when: (f) => f.reb >= 15,
		text: (f) => `${f.name} pulled down ${f.reb} boards.`,
	},
	{
		id: "perf.dimes",
		tones: ["wire", "beat", "wonk", "hype"],
		when: (f) => f.ast >= 12,
		text: (f) => `${f.ast} assists for ${f.name}.`,
	},
	{
		id: "perf.defense",
		tones: ["beat", "wonk", "hype"],
		when: (f) => f.stl >= 5 || f.blk >= 5,
		// Never the zero column: "0 steals, 5 blocks" reads like a bug, and
		// quoting a zero as praise is worse than a bug.
		text: (f) =>
			`${f.name}: ${
				f.stl >= 2 && f.blk >= 2
					? `${f.stl} steals, ${f.blk} blocks`
					: f.blk > f.stl
						? `${f.blk} blocks`
						: `${f.stl} steals`
			}.`,
	},
	{
		id: "perf.wasted",
		tones: ["doom", "snark"],
		when: (f) => !f.won && f.pts >= 30,
		text: (f) => `${f.pts} from ${f.name} in a loss. Wasted.`,
	},
	{
		id: "perf.hype.win",
		tones: ["hype", "unhinged"],
		when: (f) => f.won && f.huge,
		text: (f) => `${f.name} is not human`,
	},
	{
		id: "perf.corp",
		tones: ["corporate"],
		text: (f) => `${f.pts} PTS · ${f.reb} REB · ${f.ast} AST for ${f.name}.`,
	},
	{
		id: "perf.snark.tov",
		tones: ["snark", "wonk"],
		when: (f) => f.tov >= 6,
		text: (f) => `${f.name} also had ${f.tov} turnovers, but sure.`,
	},
	// Everything below exists because the first sample night used "finished
	// with" five times: the eligible set for a common tone on an ordinary
	// 30-point game was one line long, so the ledger had nothing to rotate to.
	{
		id: "perf.led",
		tones: ["wire", "beat", "corporate"],
		when: (f) => f.pts >= 20,
		text: (f) => `${f.name} led the way with ${f.pts}.`,
	},
	{
		id: "perf.night",
		tones: ["beat", "hype", "corporate"],
		when: (f) => f.pts >= 25,
		text: (f) => `${f.pts}-point night for ${f.name}.`,
	},
	{
		id: "perf.allaround",
		tones: ["beat", "wonk", "wire"],
		// A slash line is points, boards and assists, so all three have to be
		// worth printing: the double-double can be blocks, and "20/6/1" is
		// not a bit of everything.
		when: (f) => f.doubles >= 2 && f.reb >= 5 && f.ast >= 5,
		text: (f) =>
			`${f.name} did a bit of everything: ${f.pts}/${f.reb}/${f.ast}.`,
	},
	{
		id: "perf.hype.cook",
		tones: ["hype", "unhinged"],
		when: (f) => f.pts >= 28,
		text: (f) => `${f.name} cooked. ${f.pts} of them.`,
	},
	{
		id: "perf.hype.short",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => f.pts >= 25,
		text: (f) => `${f.name}. That is the post.`,
	},
	{
		id: "perf.wonk.usage",
		tones: ["wonk"],
		when: (f) => f.pts >= 20,
		text: (f) =>
			`${f.name}: ${f.pts} points against ${f.opponent}. Efficient enough.`,
	},
	{
		id: "perf.snark.empty",
		tones: ["snark", "doom"],
		when: (f) => !f.won && f.pts >= 20,
		text: (f) => `${f.pts} points and a loss for ${f.name}. Empty calories.`,
	},
	{
		id: "perf.beat.vs",
		tones: ["wire", "beat"],
		// Not on a monster night: "55 pts, 15 reb." with wire-desk calm was the
		// flattest sentence on the feed on the night that least deserved it.
		when: (f) => !f.huge,
		text: (f) => `${f.name} vs ${f.opponent}: ${f.pts} pts, ${f.reb} reb.`,
	},
	{
		id: "perf.beat.monster",
		tones: ["wire", "beat", "wonk"],
		when: (f) => f.pts >= 45,
		text: (f) =>
			`${f.name} finished with ${f.pts}${f.won ? "" : ", in a loss"}. Not a typo.`,
	},
	{
		id: "perf.beat.monster2",
		tones: ["wire", "beat"],
		when: (f) => f.pts >= 45,
		text: (f) =>
			`${f.pts} points for ${f.name}. You will not see many of those.`,
	},
	{
		id: "perf.doom.only",
		tones: ["doom"],
		when: (f) => f.won && f.pts >= 25,
		text: (f) => `${f.name} was the only one who showed up. Again.`,
	},
	{
		id: "perf.corp.congrats",
		tones: ["corporate"],
		when: (f) => f.pts >= 30 || f.tripleDouble,
		text: (f) => `A career kind of night from ${f.name}. What a performance.`,
	},
	{
		id: "perf.unhinged.caps",
		tones: ["unhinged"],
		when: (f) => f.pts >= 25,
		text: (f) => `${f.name} DID THAT`,
	},
	// ---- FILLING THE MATRIX ------------------------------------------------
	//
	// Snark could not post about a big night at all, and doom could manage one
	// line. Both archetypes have plenty to say about a scorer; they just say
	// it sideways, and nobody had written those lines.
	{
		id: "perf.snark.volume",
		tones: ["snark", "doom"],
		when: (f) => f.fga >= 20,
		text: (f) =>
			`${f.pts} on ${f.fga} shots for ${f.name}. Somebody had the green light.`,
	},
	{
		id: "perf.snark.loss",
		tones: ["snark", "doom", "wonk"],
		when: (f) => !f.won && f.pts >= 25,
		text: (f) =>
			`${f.pts} points in a loss for ${f.name}. Hope it was worth it.`,
	},
	{
		id: "perf.snark.tov.alt",
		tones: ["snark", "wonk"],
		when: (f) => f.tov >= 5,
		text: (f) =>
			`${f.name}: ${f.pts} points and ${f.tov} turnovers. Both are real.`,
	},
	{
		id: "perf.snark.finally",
		tones: ["snark"],
		when: (f) => f.huge,
		text: (f) => `${f.name} decided to show up. Noted for the record.`,
	},
	{
		id: "perf.snark.line",
		tones: ["snark", "doom"],
		// "30/13/0" is a slash line with a hole in it.
		when: (f) => f.reb >= 3 && f.ast >= 3,
		text: (f) =>
			`${f.pts}/${f.reb}/${f.ast} from ${f.name}, for whatever that ends up being worth.`,
	},
	{
		id: "perf.doom.alone",
		tones: ["doom"],
		when: (f) => !f.won,
		text: (f) => `${f.name} was the only one who showed up. Again.`,
	},
	{
		id: "perf.doom.waste",
		tones: ["doom", "snark"],
		when: (f) => f.huge && !f.won,
		text: (f) =>
			`A night like that from ${f.name}, wasted. This is the whole problem.`,
	},
	{
		id: "perf.doom.enjoy",
		tones: ["doom"],
		when: (f) => f.won,
		text: (f) => `${f.name} was good. It will not last and neither will this.`,
	},

	// The plainer voices, which had four or five ways to read a box score.
	{
		id: "perf.wire.slash",
		tones: ["wire", "beat", "wonk"],
		text: (f) => `${f.name}: ${statLine(f, ", ", " ")}.`,
	},
	{
		id: "perf.wire.vs",
		tones: ["wire", "beat"],
		when: (f) => !f.huge,
		text: (f) => `${f.name} vs ${f.opponent}: ${f.pts} points.`,
	},
	{
		id: "perf.beat.night",
		tones: ["beat", "wire", "corporate"],
		when: (f) => f.huge,
		text: (f) => `A ${f.pts}-point night for ${f.name}.`,
	},
	{
		id: "perf.wonk.usage.alt",
		tones: ["wonk"],
		when: (f) => f.fga >= 15,
		text: (f) =>
			`${f.name}: ${f.pts} points on ${f.fga} attempts and ${f.fta} free throws.`,
	},
	{
		id: "perf.wonk.allaround",
		tones: ["wonk", "beat"],
		when: (f) => f.reb >= 8 && f.ast >= 6,
		text: (f) =>
			`${f.reb} boards and ${f.ast} assists alongside the ${f.pts} for ${f.name}. Complete night.`,
	},
	{
		id: "perf.hype.loud",
		tones: ["hype", "unhinged"],
		when: (f) => f.huge,
		text: (f) => `${f.pts}. ${f.name}. That is it. That is the post.`,
	},
	{
		id: "perf.hype.boards",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => f.reb >= 13,
		text: (f) => `${f.reb} rebounds. ${f.name} owned the glass.`,
	},
	{
		id: "perf.corp.line",
		tones: ["corporate", "hype"],
		text: (f) => `${statLine(f, " · ", " ").toUpperCase()} — ${f.name}.`,
	},
];

// THE COLD NIGHT, which is the other half of a timeline the feed never had:
// every performance template above is a compliment, and the volume shooter
// who went ice cold is what the snark accounts live for. A separate bank so
// no hype line ever lands under a 4-of-19; only the numbers the event
// carries (pts, fga, tov, tsp) ever appear.
const COLD_PERFORMANCE_TEMPLATES: Template<PerformanceFrame>[] = [
	{
		id: "perf.cold.volume",
		tones: ["snark", "doom", "wonk"],
		text: (f) => `${f.name} took ${f.fga} shots to get ${f.pts} points.`,
	},
	{
		id: "perf.cold.line",
		tones: ["wire", "beat", "wonk"],
		text: (f) =>
			`Rough night for ${f.name}: ${f.pts} points on ${f.fga} shots.`,
	},
	{
		id: "perf.cold.ts",
		tones: ["wonk", "snark"],
		when: (f) => f.tsp !== undefined && f.tsp >= 0 && f.tsp <= 100,
		text: (f) =>
			`${f.name} tonight: ${f.tsp}% true shooting on ${f.fga} attempts. Brutal.`,
	},
	{
		id: "perf.cold.shotout",
		tones: ["snark", "doom"],
		when: (f) => !f.won,
		text: (f) =>
			`${f.name} shot them right out of that one. ${f.pts} on ${f.fga} attempts.`,
	},
	{
		id: "perf.cold.stop",
		tones: ["snark", "unhinged"],
		text: (f) =>
			`Somebody had to tell ${f.name} it was not falling. ${f.fga} shots.`,
	},
	{
		id: "perf.cold.archive",
		tones: ["doom", "snark"],
		text: (f) =>
			`Writing it down for the record: ${f.name}, ${f.pts} points on ${f.fga} shots.`,
	},
	{
		id: "perf.cold.rim",
		tones: ["unhinged", "snark"],
		when: (f) => f.pts <= 15,
		text: (f) => `${f.name} was allergic to the rim tonight. ${f.pts} points.`,
	},
	{
		id: "perf.cold.despite",
		tones: ["snark", "wonk"],
		when: (f) => f.won,
		text: (f) => `They won IN SPITE of ${f.name}. ${f.pts} on ${f.fga} shots.`,
	},
	{
		id: "perf.cold.tov",
		tones: ["snark", "doom"],
		when: (f) => f.tov >= 5,
		text: (f) => `${f.pts} points, ${f.tov} turnovers. ${f.name}. Discuss.`,
	},
	{
		id: "perf.cold.doom",
		tones: ["doom"],
		// "we" is a fan of the team talking, not a neutral. No "of course"
		// tail: half the doomers open with one, and it stacked.
		when: (f) => !f.won && f.stance !== "neutral",
		text: (f) =>
			`${f.name} putting up ${f.pts} points on ${f.fga} shots in a game we needed.`,
	},
];

// A PLAYER TALKING ABOUT HIS OWN NIGHT.
//
// Separate bank rather than a tone variant, because the grammar changes: this
// is the only speaker in the league who says "I". The first sample day without
// it produced "@ChrisBosh: chris bosh finished with 36", which reads as
// generated the instant anyone sees it.
//
// Deliberately light on numbers. Players do not recite their own box score,
// and the ones who come closest do it obliquely, so most of these lines quote
// nothing and the few that do are the ones a person would actually mention.
const SELF_TEMPLATES: Template<PerformanceFrame>[] = [
	{
		id: "self.win.plain",
		when: (f) => f.won,
		text: () => `Good win. On to the next one.`,
	},
	{
		id: "self.win.team",
		when: (f) => f.won,
		text: () => `Team win. That is all that matters.`,
	},
	{
		id: "self.win.thanks",
		tones: ["hype", "corporate", "beat"],
		when: (f) => f.won,
		text: () => `Appreciate the support tonight. We felt it.`,
	},
	{
		id: "self.win.big",
		tones: ["hype", "unhinged"],
		when: (f) => f.won && f.huge,
		text: () => `They cannot guard me. Say it back.`,
	},
	{
		id: "self.win.humble",
		tones: ["beat", "wire", "wonk"],
		when: (f) => f.won && f.huge,
		text: () => `Shots fell. My teammates found me all night.`,
	},
	{
		id: "self.td",
		when: (f) => f.tripleDouble,
		text: () => `Just trying to fill in wherever they need me.`,
	},
	{
		id: "self.boards",
		when: (f) => f.reb >= 15,
		text: () => `Rebounding is effort. Nothing else to it.`,
	},
	{
		id: "self.dimes",
		when: (f) => f.ast >= 12,
		text: () => `Easier to pass to guys who make shots.`,
	},
	{
		id: "self.defense",
		when: (f) => f.stl >= 4 || f.blk >= 4,
		text: () => `Defense travels. Been saying it.`,
	},
	{
		id: "self.loss.short",
		when: (f) => !f.won,
		text: () => `Not good enough. That is on us.`,
	},
	{
		id: "self.loss.back",
		when: (f) => !f.won,
		text: () => `Nobody in here is panicking. We go again.`,
	},
	{
		id: "self.loss.big",
		tones: ["doom", "snark", "unhinged"],
		when: (f) => !f.won && f.pts >= 30,
		text: () => `Scoring is not the problem.`,
	},
	{
		id: "self.loss.mine",
		tones: ["beat", "wire", "wonk", "doom"],
		when: (f) => !f.won,
		text: () => `I have to be better. Simple as that.`,
	},
	{
		id: "self.tov",
		when: (f) => f.tov >= 6,
		text: () => `Have to take care of the ball. That is on me.`,
	},
	{
		id: "self.quiet",
		text: () => `Long season. Back to work.`,
	},
	{
		id: "self.pts",
		tones: ["hype", "unhinged", "corporate"],
		// Only after a win. A sample day had a player posting "37 and we still
		// had more in the tank" after losing by 29, which is the kind of line
		// that makes a reader stop believing any of it.
		when: (f) => f.won && f.pts >= 30,
		text: (f) => `${f.pts} and we still had more in the tank.`,
	},
];

// A TEAMMATE'S NIGHT. The other reason player accounts are worth having: a
// locker room that reacts to itself.
const TEAMMATE_TEMPLATES: Template<PerformanceFrame>[] = [
	{
		id: "mate.hype",
		when: (f) => f.huge,
		text: (f) => `${f.name} is different. Enjoy watching that man work.`,
	},
	{
		id: "mate.short",
		text: (f) => `My guy ${f.name}.`,
	},
	{
		id: "mate.credit",
		when: (f) => f.won,
		text: (f) => `${f.name} carried us tonight. Give him his flowers.`,
	},
	{
		id: "mate.defense",
		when: (f) => f.stl >= 4 || f.blk >= 4,
		text: (f) => `Nobody talks about what ${f.name} does on defense.`,
	},
	{
		id: "mate.loss",
		when: (f) => !f.won && f.pts >= 25,
		text: (f) => `${f.name} did his part. The rest of us have to help him.`,
	},
	{
		id: "mate.td",
		when: (f) => f.tripleDouble,
		text: (f) => `Triple-double and he is still mad at himself. ${f.name}.`,
	},
	{
		id: "mate.work",
		text: (f) => `People do not see the work ${f.name} puts in. I do.`,
	},
	{
		id: "mate.deserve",
		when: (f) => f.huge,
		text: (f) => `Nobody deserves it more than ${f.name}.`,
	},
	{
		id: "mate.brother",
		tones: ["hype", "unhinged"],
		text: (f) => `That is my brother right there. ${f.name}.`,
	},
	{
		id: "mate.easy",
		tones: ["hype", "snark", "unhinged"],
		when: (f) => f.won,
		text: (f) => `${f.name} made that look easy. It was not.`,
	},
	{
		id: "mate.boards",
		when: (f) => f.reb >= 14,
		text: (f) => `${f.name} on the glass all night. Thank you.`,
	},
	{
		id: "mate.passing",
		when: (f) => f.ast >= 10,
		text: (f) => `Easy when ${f.name} is finding you.`,
	},
	{
		id: "mate.quiet",
		tones: ["wire", "beat", "wonk"],
		text: (f) => `Good night for ${f.name}. Deserved.`,
	},
	{
		id: "mate.next",
		when: (f) => f.won,
		text: () => `Team win. On to the next one.`,
	},
	{
		id: "mate.stay",
		mood: "up",
		when: (f) => !f.won,
		text: () => `We stay together. That is the only way through this.`,
	},
	{
		id: "mate.watch",
		when: (f) => f.huge,
		text: (f) => `Watch him. That is all I am going to say. ${f.name}.`,
	},
	{
		id: "mate.everything",
		when: (f) => f.tripleDouble,
		text: (f) => `${f.name} filled every column and still wants more.`,
	},
];

// A PLAYER ON A RESULT, as opposed to a reporter on a result. First person
// plural, and no box score - the guy who was there does not recite the score.
const INSIDER_GAME_TEMPLATES: Template<GameFrame>[] = [
	{
		id: "ins.win",
		when: (f) => f.stance === "for",
		text: () => `That is a good one. On to the next.`,
	},
	{
		id: "ins.win.hard",
		when: (f) => f.stance === "for" && f.nailbiter,
		text: () => `We found a way. That is what good teams do.`,
	},
	{
		id: "ins.win.big",
		when: (f) => f.stance === "for" && f.blowout,
		text: () => `Everybody ate tonight.`,
	},
	{
		id: "ins.win.road",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => f.stance === "for",
		text: () => `Business handled.`,
	},
	{
		id: "ins.loss",
		when: (f) => f.stance === "against",
		text: () => `We were not good enough. Back to work.`,
	},
	{
		id: "ins.loss.close",
		when: (f) => f.stance === "against" && f.nailbiter,
		text: () => `Comes down to a couple of possessions. We know it.`,
	},
	{
		id: "ins.loss.big",
		when: (f) => f.stance === "against" && f.blowout,
		text: () => `That one is on all of us. It will not happen again.`,
	},
	{
		id: "ins.streak",
		when: (f) => f.stance === "for" && f.streak !== undefined && f.streak >= 4,
		text: () => `Stacking days. Nothing is finished.`,
	},
	{
		id: "ins.win.crowd",
		when: (f) => f.stance === "for",
		text: () => `Crowd was different tonight. Appreciate it.`,
	},
	{
		id: "ins.win.defense",
		tones: ["wonk", "beat", "wire"],
		when: (f) => f.stance === "for",
		text: () => `Got stops when we had to. That is the whole game.`,
	},
	{
		id: "ins.win.together",
		when: (f) => f.stance === "for",
		text: () => `Everybody did their job. That is all it takes.`,
	},
	{
		id: "ins.win.loud",
		tones: ["hype", "unhinged"],
		when: (f) => f.stance === "for" && f.blowout,
		text: () => `Not close. Not one minute of it.`,
	},
	{
		id: "ins.win.quiet",
		tones: ["wire", "wonk", "beat"],
		when: (f) => f.stance === "for",
		text: () => `One of eighty-two. On to the next.`,
	},
	{
		id: "ins.loss.own",
		when: (f) => f.stance === "against",
		text: () => `I have to be better. Simple as that.`,
	},
	{
		id: "ins.loss.film",
		tones: ["wonk", "beat", "wire"],
		when: (f) => f.stance === "against",
		text: () => `We will watch it, we will own it, and we will move on.`,
	},
	{
		id: "ins.loss.short",
		tones: ["snark", "doom", "unhinged"],
		when: (f) => f.stance === "against",
		text: () => `Not good enough. Nothing else to say tonight.`,
	},
	{
		id: "ins.loss.effort",
		mood: "up",
		when: (f) => f.stance === "against" && !f.blowout,
		text: () => `Effort was there. Execution was not.`,
	},
	{
		id: "ins.streak.long",
		when: (f) => f.stance === "for" && f.streak !== undefined && f.streak >= 7,
		text: () => `Not thinking about the run. Thinking about the next one.`,
	},
	{
		id: "ins.ot",
		when: (f) => f.ot > 0,
		text: () => `Long night. Would not want it any other way.`,
	},
];

// League-log events arrive as the game's own prose. An account either passes
// it along or reacts to it; nobody re-derives the facts, because the log line
// already is the fact.
const SUMMARY_TEMPLATES: Template<SummaryFrame>[] = [
	{
		id: "sum.plain",
		tones: ["wire", "beat", "corporate"],
		text: (f) => f.summary,
	},
	{
		id: "sum.breaking",
		tones: ["wire", "beat"],
		text: (f) => `Breaking: ${f.summary}`,
	},
	{
		id: "sum.wonk",
		tones: ["wonk"],
		text: (f) => `${f.summary} Worth watching what that does to the rotation.`,
	},
	{
		id: "sum.hype",
		tones: ["hype", "corporate"],
		when: (f) => !f.bad,
		text: (f) => `${f.lead}. Let's go.`,
	},
	// The outside voices on a career ending, and on a man being let go. Same
	// gap as the self bank above: sombre, but not a hospital.
	{
		id: "sum.retired",
		when: (f) => f.leagueType === "retired",
		text: (f) => `${f.lead}. That is a career.`,
	},
	{
		id: "sum.retired.two",
		tones: ["beat", "wire", "wonk"],
		when: (f) => f.leagueType === "retired",
		text: (f) => `${f.lead}. One of the good ones to watch.`,
	},
	{
		id: "sum.released",
		when: (f) => f.leagueType === "release",
		text: (f) => `${f.lead}. Somebody will take a look at that.`,
	},
	{
		// The same voices still have to say SOMETHING when the news is bad.
		id: "sum.hype.bad",
		mood: "down",
		tones: ["hype", "corporate"],
		when: (f) => f.injury,
		text: (f) => `${f.lead}. Speedy recovery.`,
	},
	{
		id: "sum.doom",
		tones: ["doom"],
		text: (f) => `${f.lead}. This will go badly.`,
	},
	{
		id: "sum.snark",
		tones: ["snark", "unhinged"],
		text: (f) => `${f.lead}. Sure. Great. Love it here.`,
	},
	{
		id: "sum.question",
		tones: ["snark", "doom", "unhinged"],
		when: (f) => !f.bad,
		text: (f) => `${f.lead}. Who signed off on this?`,
	},

	// ---- BY TOPIC ----------------------------------------------------------
	//
	// Everything above treats the league's news as one undifferentiated wire
	// line, which is how a trade, an award and a torn ankle all ended up
	// reading the same. Below, each kind of news gets the reaction it actually
	// draws. These sit alongside the generic lines rather than replacing them,
	// so a topic with no family here still has something to say.

	// Injuries.
	{
		id: "sum.inj.length",
		tones: ["wire", "beat", "wonk"],
		when: (f) => f.topic === "injury",
		text: (f) => `${f.summary} The rotation changes.`,
	},
	{
		id: "sum.inj.doom",
		tones: ["doom", "snark"],
		when: (f) => f.topic === "injury",
		text: (f) => `${f.lead}. Of course. Of course it is him.`,
	},
	{
		id: "sum.inj.hope",
		mood: "up",
		tones: ["hype", "corporate", "beat"],
		when: (f) => f.topic === "injury",
		text: (f) => `${f.lead}. Wishing him a fast one.`,
	},
	{
		id: "sum.inj.next",
		tones: ["wonk", "beat", "wire"],
		when: (f) => f.topic === "injury",
		text: (f) => `${f.lead}. Somebody is about to get minutes.`,
	},

	// Trades and releases.
	{
		id: "sum.trade.grade",
		tones: ["wonk", "beat", "snark"],
		when: (f) => f.topic === "trade",
		text: (f) => `${f.lead}. Grading this one in three years.`,
	},
	{
		id: "sum.trade.why",
		tones: ["snark", "doom", "unhinged"],
		when: (f) => f.topic === "trade",
		text: (f) => `${f.lead}. Explain the plan. Slowly.`,
	},
	{
		id: "sum.trade.like",
		tones: ["hype", "corporate", "beat"],
		when: (f) => f.topic === "trade",
		text: (f) => `${f.lead}. Like it. Fits what they needed.`,
	},
	{
		id: "sum.trade.more",
		tones: ["wire", "beat"],
		when: (f) => f.topic === "trade",
		text: (f) => `${f.summary} Expect this not to be the last one.`,
	},

	// Free agency and signings.
	{
		id: "sum.fa.fit",
		tones: ["wonk", "beat"],
		when: (f) => f.topic === "freeAgency",
		text: (f) => `${f.summary} Fit matters more than the number here.`,
	},
	{
		id: "sum.fa.price",
		tones: ["snark", "doom", "wonk"],
		when: (f) => f.topic === "freeAgency",
		text: (f) => `${f.lead}. They paid for last season, not next one.`,
	},
	{
		id: "sum.fa.win",
		tones: ["hype", "corporate"],
		when: (f) => f.topic === "freeAgency",
		text: (f) => `${f.lead}. Welcome aboard.`,
	},

	// Awards and milestones.
	{
		id: "sum.award.earned",
		tones: ["beat", "wire", "corporate", "hype"],
		when: (f) => f.topic === "awards" || f.topic === "milestone",
		text: (f) => `${f.summary} Earned every bit of it.`,
	},
	{
		id: "sum.award.snark",
		tones: ["snark", "doom"],
		when: (f) => f.topic === "awards",
		text: (f) => `${f.lead}. Voters got there eventually.`,
	},
	{
		id: "sum.award.history",
		tones: ["wonk", "wire", "beat"],
		when: (f) => f.topic === "milestone",
		text: (f) => `${f.summary} One for the record book.`,
	},

	// Draft.
	{
		id: "sum.draft.board",
		tones: ["wonk", "beat", "wire"],
		when: (f) => f.topic === "draft",
		text: (f) => `${f.summary} That was not where the board had him.`,
	},
	{
		id: "sum.draft.hype",
		tones: ["hype", "corporate"],
		when: (f) => f.topic === "draft",
		text: (f) => `${f.lead}. Great day for this franchise.`,
	},
	{
		id: "sum.draft.doom",
		tones: ["doom", "snark"],
		when: (f) => f.topic === "draft",
		text: (f) => `${f.lead}. Reaching, as usual.`,
	},

	// Standings and playoff races.
	{
		id: "sum.stand.race",
		tones: ["wire", "beat", "wonk"],
		when: (f) => f.topic === "standings",
		text: (f) => `${f.summary} The race is not settled yet.`,
	},
	{
		id: "sum.stand.hype",
		tones: ["hype", "corporate", "unhinged"],
		when: (f) => f.topic === "standings",
		text: (f) => `${f.lead}. We are not done.`,
	},
	{
		id: "sum.stand.doom",
		tones: ["doom", "snark"],
		when: (f) => f.topic === "standings",
		text: (f) => `${f.lead}. Setting up the usual disappointment.`,
	},

	// Money.
	{
		id: "sum.money.sheet",
		tones: ["wonk", "wire", "beat"],
		when: (f) => f.topic === "money",
		text: (f) => `${f.summary} The sheet does not lie.`,
	},
	{
		id: "sum.money.snark",
		tones: ["snark", "doom", "unhinged"],
		when: (f) => f.topic === "money",
		text: (f) => `${f.lead}. Someone should have read the cap rules.`,
	},
];

// THE LEAGUE'S NEWS, WHEN IT IS ABOUT YOU. Never quotes the log line, because
// the log is written in the third person and reading it aloud about yourself is
// the giveaway this whole design keeps having to design around.
// News that sends a man to a new city, where "this city has had my back
// from day one" is about the wrong city.
const MOVED = new Set(["trade", "freeAgent"]);

const SELF_SUMMARY_TEMPLATES: Template<SummaryFrame>[] = [
	{
		id: "selfsum.blessed",
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `Blessed. Thank you all.`,
	},
	{ id: "selfsum.work", text: () => `Work is not finished.` },
	{
		id: "selfsum.team",
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `None of this happens without my teammates.`,
	},
	{
		id: "selfsum.hype",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `Told you.`,
	},
	{
		id: "selfsum.quiet",
		tones: ["wire", "beat", "wonk", "doom"],
		when: (f) => !f.bad,
		text: () => `Appreciate it. Back to work.`,
	},
	{
		id: "selfsum.family",
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `For my family and everyone who backed me.`,
	},
	// The player it happened to.
	{
		id: "selfsum.setback",
		mood: "up",
		when: (f) => f.injury,
		text: () => `Setback, not the end. See you soon.`,
	},
	{
		id: "selfsum.rehab",
		when: (f) => f.injury,
		text: () => `Appreciate the messages. Rehab starts now.`,
	},
	{
		id: "selfsum.grateful",
		when: (f) => !f.bad,
		text: () => `Grateful. That is the only word for it.`,
	},
	{
		id: "selfsum.city",
		when: (f) => !f.bad && !MOVED.has(f.leagueType),
		text: () => `This city has had my back from day one.`,
	},
	{
		id: "selfsum.long",
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `Long road. Would not change a step of it.`,
	},
	{
		id: "selfsum.staff",
		when: (f) => !f.bad && f.leagueType !== "trade",
		tones: ["wire", "beat", "wonk", "corporate"],
		text: () => `Thank you to the staff nobody sees. This is theirs too.`,
	},
	{
		id: "selfsum.short",
		tones: ["snark", "doom"],
		when: (f) => !f.bad,
		text: () => `Appreciated. Moving on.`,
	},
	{
		id: "selfsum.more",
		tones: ["hype", "unhinged"],
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `And I am not close to done.`,
	},
	{
		id: "selfsum.patient",
		mood: "up",
		when: (f) => f.injury,
		text: () => `Been through worse. I will be fine.`,
	},
	// A CAREER AND A CUT. Marking these sombre correctly kept the celebrations
	// off them and left them with nothing of their own, because the only other
	// bank gated that way is about a body healing. These are the lines for the
	// two that are neither.
	{
		id: "selfsum.career",
		when: (f) => f.leagueType === "retired",
		text: () => `That is the whole thing. Thank you for every bit of it.`,
	},
	{
		id: "selfsum.career.two",
		when: (f) => f.leagueType === "retired",
		text: () => `Gave it everything I had. No regrets at all.`,
	},
	{
		id: "selfsum.cut",
		when: (f) => f.leagueType === "release" || f.leagueType === "refuseToSign",
		text: () => `That is the business. Grateful for the time.`,
	},
	{
		id: "selfsum.cut.two",
		when: (f) => f.leagueType === "release",
		text: () => `On to whatever is next. I am not finished.`,
	},
	// TRADED. Not a celebration and not a eulogy, and the city that "had my
	// back from day one" is the one he just left.
	{
		id: "selfsum.trade.chapter",
		when: (f) => f.leagueType === "trade",
		text: () => `New chapter. Grateful for everything before it.`,
	},
	{
		id: "selfsum.trade.ready",
		when: (f) => f.leagueType === "trade",
		text: () => `Ready to work. Let's get it.`,
	},
	{
		id: "selfsum.trade.thanks",
		when: (f) => f.leagueType === "trade",
		text: () =>
			`To everybody who had my back there: thank you. Nothing but love.`,
	},
	{
		id: "selfsum.support",
		mood: "up",
		when: (f) => f.injury,
		text: () => `Still with my guys every night. Just from the bench.`,
	},
];

// THE LEAGUE'S NEWS ABOUT SOMEBODY ELSE, said by a player. Short, and never a
// recital: a player reacting to a team-mate's award does not read the press
// release aloud.
const PLAYER_SUMMARY_TEMPLATES: Template<SummaryFrame>[] = [
	{
		id: "psum.congrats",
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `Congrats bro. Well deserved.`,
	},
	{
		id: "psum.earned",
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `Earned, not given.`,
	},
	{
		id: "psum.happy",
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `Happy for him.`,
	},
	{
		id: "psum.hype",
		tones: ["hype", "unhinged"],
		when: (f) => !f.bad,
		text: () => `LETS GOOO`,
	},
	{
		id: "psum.quiet",
		tones: ["wire", "beat", "wonk", "doom", "snark"],
		when: (f) => !f.bad,
		text: () => `Good for him.`,
	},
	{
		id: "psum.next",
		when: (f) => !f.bad && f.leagueType === "award",
		text: () => `Now we go get the next one.`,
	},
	// What a team-mate actually posts under an injury.
	{ id: "psum.prayers", when: (f) => f.bad, text: () => `Prayers up. 🙏` },
	{
		id: "psum.speedy",
		when: (f) => f.injury,
		text: () => `Speedy recovery brother.`,
	},
	{
		id: "psum.backsoon",
		when: (f) => f.injury,
		mood: "up",
		text: () => `He'll be back.`,
	},
	{
		id: "psum.tough",
		mood: "up",
		when: (f) => f.injury,
		text: () => `Toughest guy I know. He will be back sooner than they say.`,
	},
	{
		id: "psum.salute",
		when: (f) => f.leagueType === "retired",
		text: () => `Salute. Nothing but respect.`,
	},
	{
		id: "psum.watched",
		when: (f) => f.leagueType === "retired",
		text: () => `Watched him put that work in for years. Enjoy it.`,
	},
	// A TRADE, which a player cannot congratulate: from here there is no
	// telling whether his club sent the man away or took him in.
	{
		id: "psum.trade.big",
		when: (f) => f.leagueType === "trade",
		text: () => `Big move.`,
	},
	{
		id: "psum.trade.business",
		when: (f) => f.leagueType === "trade",
		text: () => `Business is business. Love to him wherever he is.`,
	},
	{
		id: "psum.trade.surprise",
		tones: ["snark", "unhinged", "hype"],
		when: (f) => f.leagueType === "trade",
		text: () => `Did not see that one coming.`,
	},
	{
		id: "psum.business",
		when: (f) => f.leagueType === "release",
		text: () => `Business is cold. He will land somewhere.`,
	},
	{
		id: "psum.hate",
		when: (f) => f.bad,
		tones: ["snark", "doom", "unhinged"],
		text: () => `Hate to see it. Genuinely.`,
	},
	{
		id: "psum.deserved",
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `Been saying it. Glad everyone else caught up.`,
	},
	{
		id: "psum.watched.alt",
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `Watched him put that work in. Nobody handed him anything.`,
	},
	{
		id: "psum.salute.alt",
		when: (f) => !f.bad,
		text: () => `Salute.`,
	},
	{
		id: "psum.time",
		when: (f) => !f.bad && f.leagueType !== "trade",
		tones: ["hype", "unhinged", "corporate"],
		text: () => `About time.`,
	},
	{
		id: "psum.proud",
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `Proud of him. That is all.`,
	},
	{
		id: "psum.brother",
		when: (f) => !f.bad && f.leagueType !== "trade",
		text: () => `My brother. Well deserved.`,
	},
	{
		id: "psum.next.one",
		when: (f) => !f.bad && f.leagueType === "award",
		tones: ["wire", "beat", "wonk"],
		text: () => `Good for the group. Back to work.`,
	},
];

// ---------------------------------------------------------------- REPLIES
//
// An answer has to be about the POST, not just about the game, or a thread is
// two people talking past each other with the same box score. So a reply frame
// carries who is being answered and whether the replier agrees with them, and
// the banks are organised by that rather than by event type.
//
// Quotes and replies draw from the same banks. The difference is presentational
// - a quote shows the original above it - and writing two sets of lines for one
// relationship would thin both.

export type ReplyFrame = {
	parentName: string;
	parentHandle: string;
	// Whether the two accounts are on the same side of what happened. Not the
	// same as agreeing with each other, which is what makes a thread readable:
	// two fans of the same team can be at each other precisely because they
	// watched the same thing.
	sameSide: boolean;
	// History between them, 0 to 1, from socialFeuds.
	heat: number;
	// The replier reads the post as wrong on the facts.
	correcting: boolean;
	// A QUOTE rather than a reply. Presentationally the quoted post sits below
	// it, but it lands in the timeline as its own post, and that changes what
	// can be said: "Fair." works under someone's post and is nonsense as an
	// entry in a feed. Quotes therefore lose the one-word agreements and gain
	// lines that stand on their own.
	quote: boolean;
	// THE ANSWER BACK: the original poster, replying to somebody who came at
	// it. That is a retort, and it draws only from RETORT_TEMPLATES - the
	// general bank, asked the same question, had the poster answering "You
	// again" with "Co-signed." and "Say it louder".
	back: boolean;
	// The tone of the account being answered, so a doomer and a homer can
	// argue as themselves.
	parentTone: SocialTone;
	// Same side, opposite outlook: the homer and the doomer of one club. They
	// share a stance on every night and agree on none of them, so a homer
	// answering "Down 29. Sell the team." with "SAY IT LOUDER" was agreement
	// read off the stance alone. Agreement lines need both.
	opposed: boolean;
	// Who is being answered. A club account is not somebody to feud with:
	// "Not reading all that" under its four-word final is a joke about
	// nothing.
	parentKind: ResolvedSocialAccount["kind"];
	// Regular season, where "check back later" means something. In a series
	// there is no later worth a screenshot.
	later: boolean;
	subject: Frame;
};

const REPLY_TEMPLATES: Template<any>[] = [
	// Agreement.
	{
		id: "re.agree.short",
		tones: ["hype", "beat", "corporate", "unhinged"],
		when: (f: ReplyFrame) =>
			!f.quote && f.sameSide && !f.opposed && f.heat < 0.4,
		text: () => `Exactly this.`,
	},
	{
		id: "re.agree.name",
		tones: ["hype", "beat", "corporate"],
		when: (f: ReplyFrame) => f.sameSide && !f.opposed && f.heat < 0.4,
		text: (f: ReplyFrame) => `${f.parentName} gets it.`,
	},
	{
		id: "re.agree.finally",
		tones: ["hype", "unhinged", "snark"],
		when: (f: ReplyFrame) => !f.quote && f.sameSide && !f.opposed,
		text: () => `Finally somebody says it.`,
	},
	// Correction. The one reply that needs a number, and it takes it from the
	// same facts the original post was held to.
	{
		id: "re.correct.score",
		push: true,
		tones: ["wonk", "beat", "wire"],
		when: (f: ReplyFrame) => f.correcting && f.subject.kind === "game",
		text: (f: ReplyFrame) => {
			const game = f.subject as GameFrame;
			return `It was ${game.winnerPts}-${game.loserPts}. The margin was ${game.margin}.`;
		},
	},
	{
		id: "re.correct.line",
		push: true,
		tones: ["wonk", "beat"],
		when: (f: ReplyFrame) => f.correcting && f.subject.kind === "performance",
		text: (f: ReplyFrame) => {
			const perf = f.subject as PerformanceFrame;
			return `${perf.pts} points on ${perf.tov} turnovers. Worth mentioning both.`;
		},
	},
	{
		id: "re.correct.soft",
		push: true,
		tones: ["wonk", "beat", "wire"],
		when: (f: ReplyFrame) => f.correcting,
		text: () => `This is not what the box score says.`,
	},
	// Disagreement without a correction.
	{
		id: "re.disagree.plain",
		push: true,
		tones: ["snark", "doom", "wonk"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `Respectfully, no.`,
	},
	{
		id: "re.disagree.name",
		push: true,
		tones: ["snark", "doom", "unhinged"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: (f: ReplyFrame) => `${f.parentName} says this every time.`,
	},
	{
		id: "re.disagree.wait",
		push: true,
		tones: ["snark", "doom"],
		when: (f: ReplyFrame) => !f.sameSide && f.later,
		text: () => `Ask me again in twenty games.`,
	},
	// Heat. Only available once there is history, which is what makes a feud
	// feel earned rather than declared.
	{
		id: "re.heat.again",
		push: true,
		tones: ["snark", "unhinged", "doom"],
		when: (f: ReplyFrame) => f.parentKind !== "team" && f.heat >= 0.5,
		text: (f: ReplyFrame) => `You again, ${f.parentHandle}.`,
	},
	{
		id: "re.heat.record",
		push: true,
		tones: ["snark", "unhinged", "hype"],
		when: (f: ReplyFrame) => f.heat >= 0.5 && !f.sameSide,
		text: () => `Imagine typing this in public.`,
	},
	{
		id: "re.heat.blocked",
		push: true,
		tones: ["unhinged", "snark"],
		when: (f: ReplyFrame) => f.parentKind !== "team" && f.heat >= 0.6,
		text: () => `Not reading all that. Wrong anyway.`,
	},
	// Despair and celebration under someone else's post.
	{
		id: "re.doom.same",
		tones: ["doom"],
		when: (f: ReplyFrame) => f.sameSide,
		text: () => `Enjoy it while it lasts.`,
	},
	{
		id: "re.hype.same",
		tones: ["hype", "unhinged"],
		when: (f: ReplyFrame) => f.sameSide && !f.opposed,
		text: () => `SAY IT LOUDER`,
	},
	{
		id: "re.doom.knew",
		tones: ["doom", "snark"],
		when: (f: ReplyFrame) => f.sameSide,
		text: () => `We have seen this movie. It does not end well.`,
	},
	{
		id: "re.doom.warn",
		tones: ["doom"],
		when: (f: ReplyFrame) => f.later,
		text: () => `Check back at the end of the season.`,
	},
	{
		id: "re.doom.tired",
		tones: ["doom", "snark", "wonk"],
		when: (f: ReplyFrame) => f.sameSide,
		text: () => `One night does not fix the roster.`,
	},
	{
		id: "re.wire.add",
		tones: ["wire", "beat", "wonk"],
		// Only about a game or a line: a standings note or a trade has neither
		// a margin nor rebounds, and this printed "undefined rebounds too".
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" ||
			(f.subject.kind === "performance" &&
				(f.subject as PerformanceFrame).reb >= 8),
		text: (f: ReplyFrame) =>
			f.subject.kind === "game"
				? `Worth adding: the margin was ${(f.subject as GameFrame).margin}.`
				: `Worth adding: ${(f.subject as PerformanceFrame).reb} rebounds too.`,
	},
	{
		id: "re.beat.context",
		tones: ["beat", "wire", "corporate"],
		text: () => `Some context here, but not an unreasonable read.`,
	},
	{
		id: "re.wonk.sample",
		push: true,
		tones: ["wonk", "beat"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `One game is not a sample.`,
	},
	{
		id: "re.hype.cosign",
		tones: ["hype", "corporate", "unhinged"],
		when: (f: ReplyFrame) => !f.quote,
		text: () => `Co-signed.`,
	},
	{
		id: "re.snark.ok",
		tones: ["snark", "unhinged"],
		when: (f: ReplyFrame) => !f.quote,
		text: () => `Okay.`,
	},
	{
		id: "re.snark.bookmark",
		push: true,
		tones: ["snark", "wonk", "doom"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `Bookmarking this one.`,
	},
	// QUOTES. A quote lands in the timeline on its own, so every line here has
	// to read as a post - it names what it is quoting rather than assuming the
	// reader just saw it.
	{
		id: "qt.agree",
		tones: ["hype", "corporate", "beat"],
		when: (f: ReplyFrame) => f.quote && f.sameSide && !f.opposed,
		text: (f: ReplyFrame) => `${f.parentName} has it right here.`,
	},
	{
		id: "qt.agree.loud",
		tones: ["hype", "unhinged"],
		when: (f: ReplyFrame) => f.quote && f.sameSide && !f.opposed,
		text: () => `Putting this at the top of the timeline.`,
	},
	{
		id: "qt.disagree",
		push: true,
		tones: ["snark", "doom", "wonk"],
		when: (f: ReplyFrame) => f.quote && !f.sameSide,
		text: (f: ReplyFrame) =>
			`Posting this so you can see what ${f.parentName} thinks is normal.`,
	},
	{
		id: "qt.disagree.soft",
		push: true,
		tones: ["wonk", "beat", "wire"],
		when: (f: ReplyFrame) => f.quote && !f.sameSide,
		text: () => `I do not read it this way at all.`,
	},
	{
		id: "qt.heat",
		push: true,
		tones: ["snark", "unhinged", "doom"],
		when: (f: ReplyFrame) =>
			f.parentKind !== "team" && f.quote && f.heat >= 0.5,
		text: (f: ReplyFrame) => `${f.parentHandle} again. Every single time.`,
	},
	{
		id: "qt.correct",
		push: true,
		tones: ["wonk", "wire", "beat"],
		when: (f: ReplyFrame) =>
			f.quote && f.correcting && f.subject.kind === "game",
		text: (f: ReplyFrame) => {
			const game = f.subject as GameFrame;
			return `Correcting the record: ${game.winnerPts}-${game.loserPts}, margin of ${game.margin}.`;
		},
	},
	{
		id: "qt.doom",
		tones: ["doom", "snark"],
		when: (f: ReplyFrame) => f.quote && f.later,
		text: () => `Screenshotting this for the end of the season.`,
	},
	{
		id: "qt.wonk",
		tones: ["wonk", "beat", "wire"],
		when: (f: ReplyFrame) => f.quote,
		text: () => `Worth keeping, whichever way it ends up going.`,
	},
	{
		id: "qt.hype.disagree",
		push: true,
		tones: ["hype", "corporate", "unhinged"],
		when: (f: ReplyFrame) => f.quote && !f.sameSide,
		text: () => `Leaving this here for when it ages.`,
	},
	{
		id: "qt.hype.disagree.two",
		push: true,
		tones: ["hype", "unhinged", "corporate"],
		when: (f: ReplyFrame) => f.quote && !f.sameSide,
		text: (f: ReplyFrame) =>
			`${f.parentName} is entitled to be wrong in public.`,
	},
	{
		id: "qt.hype.disagree.three",
		push: true,
		tones: ["hype", "unhinged"],
		when: (f: ReplyFrame) => f.quote && !f.sameSide,
		text: () => `Every year somebody posts this. Every year.`,
	},
	{
		id: "qt.corp.disagree",
		tones: ["corporate", "beat", "wire"],
		when: (f: ReplyFrame) => f.quote && !f.sameSide,
		text: () => `A different view, and worth reading anyway.`,
	},
	{
		id: "qt.any.file",
		when: (f: ReplyFrame) => f.quote,
		text: () => `Filing this one away.`,
	},
	{
		id: "qt.any.thread",
		when: (f: ReplyFrame) => f.quote,
		text: (f: ReplyFrame) =>
			`Everyone should read what ${f.parentName} just posted.`,
	},
	{
		id: "qt.any.month",
		when: (f: ReplyFrame) => f.quote && f.later,
		text: () => `Revisiting this in twenty games either way.`,
	},
	{
		id: "qt.neutral",
		when: (f: ReplyFrame) => f.quote,
		text: () => `Noting this one down.`,
	},
	// ---- FILLING THE MATRIX ------------------------------------------------
	//
	// Measured: for each tone crossed with (same side / other side / heat /
	// correcting), how many distinct lines could this bank produce? Four cells
	// came back with ONE, and a cell with one line is a catch-all that repeats
	// every time it comes up - which is exactly what showed up in a fortnight
	// of output as "Noting this one down." six times. The lines below are the
	// holes, not decoration: enthusiastic and corporate voices had nothing to
	// say when they disagreed, and the wire voices had nothing for agreement.

	// Hype and corporate, disagreeing. They do not sneer; they redirect.
	{
		id: "re.hype.disagree",
		push: true,
		tones: ["hype", "corporate", "unhinged"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `Respect it, but we see this one completely differently.`,
	},
	{
		id: "re.hype.disagree.watch",
		push: true,
		tones: ["hype", "unhinged"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `Keep talking. We are listening.`,
	},
	{
		id: "re.corp.disagree",
		tones: ["corporate", "beat"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `Understandable read. We like where we are.`,
	},
	{
		id: "re.hype.confident",
		push: true,
		tones: ["hype", "corporate", "unhinged"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `Save this one. Genuinely.`,
	},
	{
		id: "re.hype.late",
		push: true,
		tones: ["hype", "unhinged"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `You will come around like everyone else did.`,
	},

	// Wire, beat and wonk, DISAGREEING. They had three ways to do it, so once
	// a feud began to prefer pushing back they said the same three things.
	{
		id: "re.wire.disagree.saw",
		push: true,
		tones: ["wire", "beat", "wonk"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `That is not how I saw it.`,
	},
	{
		id: "re.wire.disagree.tape",
		push: true,
		tones: ["beat", "wonk"],
		when: (f: ReplyFrame) =>
			!f.sameSide &&
			(f.subject.kind === "game" || f.subject.kind === "performance"),
		text: () => `Not sure the tape backs that up.`,
	},
	{
		id: "re.wire.disagree.stretch",
		push: true,
		tones: ["wire", "beat", "wonk", "corporate"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `Respectfully, that is a stretch.`,
	},
	{
		id: "re.wire.disagree.agree",
		push: true,
		tones: ["wire", "beat", "corporate"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `We will have to disagree on this one.`,
	},
	{
		id: "re.wire.disagree.push",
		push: true,
		tones: ["wire", "beat", "wonk"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `I would push back on that.`,
	},
	{
		id: "re.corp.disagree.passion",
		push: true,
		tones: ["corporate"],
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `Appreciate the passion. We see it differently.`,
	},
	{
		id: "qt.wire.disagree",
		push: true,
		tones: ["wire", "beat", "wonk", "corporate"],
		when: (f: ReplyFrame) => f.quote && !f.sameSide,
		text: (f: ReplyFrame) =>
			`Sharing this, though I do not agree with ${f.parentName} on it.`,
	},
	{
		id: "qt.wire.disagree.two",
		push: true,
		tones: ["wire", "beat", "wonk"],
		when: (f: ReplyFrame) => f.quote && !f.sameSide,
		text: () => `A take worth reading, even if I land somewhere else.`,
	},

	// Wire and beat, agreeing. Measured, not enthusiastic.
	{
		id: "re.wire.confirm",
		tones: ["wire", "beat", "wonk"],
		when: (f: ReplyFrame) => f.sameSide && !f.opposed,
		text: () => `This matches what I had.`,
	},
	{
		id: "re.wire.same",
		tones: ["wire", "beat"],
		when: (f: ReplyFrame) => f.sameSide && !f.opposed,
		text: () => `Same read here.`,
	},
	{
		id: "re.beat.detail",
		tones: ["beat", "wire", "wonk"],
		when: (f: ReplyFrame) => f.sameSide && !f.opposed,
		text: () => `Worth saying twice.`,
	},
	{
		id: "re.wonk.agree",
		tones: ["wonk", "wire"],
		when: (f: ReplyFrame) => f.sameSide && !f.opposed,
		text: () => `The numbers back this up, for once.`,
	},

	// Available to everybody, which is what keeps the thin cells off the
	// catch-all without making any one voice sound like another.
	{
		// About what happens next, so not under a final score: "could go
		// either way" answering "By 30. Not a typo." is a reply to nothing.
		id: "re.any.honest",
		when: (f: ReplyFrame) =>
			f.subject.kind === "standings" || f.subject.kind === "summary",
		text: () => `Honest answer: could go either way.`,
	},
	{
		id: "re.any.month",
		when: (f: ReplyFrame) => f.later,
		text: () => `Talk to me in twenty games about this one.`,
	},
	{
		id: "re.any.point",
		when: (f: ReplyFrame) => !f.sameSide,
		text: (f: ReplyFrame) => `${f.parentName} is not wrong about all of it.`,
	},
	{
		id: "re.any.strong",
		push: true,
		when: (f: ReplyFrame) => !f.sameSide,
		text: () => `Strong take. Not sure it survives the next five games.`,
	},
	{
		id: "re.any.watching",
		text: () => `Watching this one closely.`,
	},

	// ANSWERING THE POST, not the weather.
	//
	// Measured over a corpus: only nine of the forty-eight reply templates
	// touched the subject at all, so most threads read as a stranger nodding.
	// Under "16 rebounds. jalen mathis owned the glass" the answers came back
	// "MAYBE", "we will find out", "talk to me in a month" - three people who
	// could have been replying to anything.
	//
	// These take a number off the same frame the post was written from, so a
	// reply is about the thing above it. Every one is gated on the fact being
	// worth mentioning, because a reply that says "4 turnovers, though" is
	// worse than a shrug: a shrug is at least not pretending the detail
	// matters. Nothing here states anything the box score does not.

	{
		specific: true,
		id: "re.perf.volume",
		push: true,
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			!f.sameSide &&
			(f.subject as PerformanceFrame).fga >= 20 &&
			(f.subject as PerformanceFrame).pts <
				(f.subject as PerformanceFrame).fga * 1.3,
		text: (f: ReplyFrame) => {
			const p = f.subject as PerformanceFrame;
			return `${p.pts} on ${p.fga} shots. That is a lot of the ball.`;
		},
	},
	{
		specific: true,
		id: "re.perf.glass",
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			(f.subject as PerformanceFrame).reb >= 15,
		text: (f: ReplyFrame) =>
			`The ${(f.subject as PerformanceFrame).reb} boards are the story, not the points.`,
	},
	{
		specific: true,
		id: "re.perf.tov",
		push: true,
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			!f.sameSide &&
			(f.subject as PerformanceFrame).tov >= 6,
		text: (f: ReplyFrame) =>
			`${(f.subject as PerformanceFrame).tov} turnovers, though.`,
	},
	{
		specific: true,
		id: "re.perf.dimes",
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			(f.subject as PerformanceFrame).ast >= 10,
		text: (f: ReplyFrame) =>
			`${(f.subject as PerformanceFrame).ast} assists and nobody is going to mention it.`,
	},
	{
		specific: true,
		id: "re.perf.wasted",
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			!(f.subject as PerformanceFrame).won &&
			(f.subject as PerformanceFrame).pts >= 30,
		text: (f: ReplyFrame) =>
			`${(f.subject as PerformanceFrame).pts} in a loss. Do what you like with that.`,
	},
	{
		specific: true,
		id: "re.perf.tripdub",
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			(f.subject as PerformanceFrame).tripleDouble,
		text: () => `A triple double is a triple double.`,
	},
	{
		specific: true,
		id: "re.perf.cold",
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			f.sameSide &&
			(f.subject as PerformanceFrame).cold,
		text: (f: ReplyFrame) =>
			`${(f.subject as PerformanceFrame).name} will shoot better than that.`,
	},
	{
		specific: true,
		id: "re.perf.ts",
		tones: ["wonk", "beat", "wire"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			(f.subject as PerformanceFrame).tsp !== undefined &&
			(f.subject as PerformanceFrame).tsp! >= 62 &&
			(f.subject as PerformanceFrame).tsp! <= 100,
		text: (f: ReplyFrame) =>
			`${(f.subject as PerformanceFrame).tsp}% true shooting is the part worth keeping.`,
	},
	{
		specific: true,
		id: "re.perf.stripe",
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			(f.subject as PerformanceFrame).fta >= 12,
		text: (f: ReplyFrame) =>
			`${(f.subject as PerformanceFrame).fta} trips to the line will do that.`,
	},
	{
		specific: true,
		id: "re.perf.rim",
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			(f.subject as PerformanceFrame).blk >= 5,
		text: (f: ReplyFrame) =>
			`${(f.subject as PerformanceFrame).blk} blocks. The box score buries that.`,
	},
	{
		specific: true,
		id: "re.perf.hands",
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			(f.subject as PerformanceFrame).stl >= 5,
		text: (f: ReplyFrame) =>
			`${(f.subject as PerformanceFrame).stl} steals is not luck.`,
	},

	{
		specific: true,
		id: "re.game.blowout",
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" && (f.subject as GameFrame).margin >= 20,
		text: (f: ReplyFrame) =>
			`${plural((f.subject as GameFrame).margin, "point")}. There is no caveat for that.`,
	},
	{
		specific: true,
		id: "re.game.ot",
		// "It still counts" is the winners' line.
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			f.subject.stance !== "against" &&
			(f.subject as GameFrame).ot > 0,
		text: () => `It took an extra five minutes. It still counts.`,
	},
	{
		specific: true,
		id: "re.game.thin",
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			(f.subject as GameFrame).ot === 0 &&
			(f.subject as GameFrame).margin > 0 &&
			(f.subject as GameFrame).margin <= 3,
		text: (f: ReplyFrame) =>
			`${plural((f.subject as GameFrame).margin, "point")}. That goes the other way half the time.`,
	},
	{
		specific: true,
		id: "re.game.track",
		tones: ["wonk", "beat", "wire"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" && (f.subject as GameFrame).combined >= 240,
		text: (f: ReplyFrame) =>
			`${(f.subject as GameFrame).combined} points between them. Nobody guarded anybody.`,
	},
	{
		specific: true,
		id: "re.game.streak",
		// The winners' streak, said by the winners' side or a bystander. A
		// losing side's radio station answering its own defeat with "6 in a
		// row is 6 in a row" was celebrating the other team.
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			f.subject.stance !== "against" &&
			(f.subject as GameFrame).streak !== undefined &&
			(f.subject as GameFrame).streak! >= 5,
		text: (f: ReplyFrame) => {
			const n = (f.subject as GameFrame).streak!;
			return `${n} in a row is ${n} in a row.`;
		},
	},
	{
		specific: true,
		id: "re.game.skid",
		push: true,
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			!f.sameSide &&
			(f.subject as GameFrame).skid !== undefined &&
			(f.subject as GameFrame).skid! >= 5,
		text: (f: ReplyFrame) =>
			`${(f.subject as GameFrame).skid} straight. It stopped being noise a while ago.`,
	},
	{
		specific: true,
		id: "re.game.upset",
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" && (f.subject as GameFrame).upset,
		text: () => `Nobody had that one.`,
	},
	{
		specific: true,
		id: "re.game.take",
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			f.subject.stance === "for" &&
			(f.subject as GameFrame).margin > 0 &&
			(f.subject as GameFrame).margin <= 8,
		text: (f: ReplyFrame) => {
			const g = f.subject as GameFrame;
			return `${g.winnerPts}-${g.loserPts}. I will take it.`;
		},
	},

	// ABOUT THE TEAMS, BY NAME. The lines above are about numbers; these are
	// about who. A thread under a result reads like people who watched it
	// when somebody names the side that won or the one that folded, and the
	// tail below - "Seen it.", "Fair." - is what filled that gap before.
	// Every claim here is one the event carries: the winner, a blowout, a
	// close finish, a streak or a skid.
	{
		specific: true,
		id: "re.game.them.fold",
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			f.subject.stance === "for" &&
			(f.subject as GameFrame).blowout,
		text: (f: ReplyFrame) =>
			`The ${(f.subject as GameFrame).loserNick} had no answers at all.`,
	},
	{
		specific: true,
		id: "re.game.credit",
		tones: ["beat", "wire", "wonk", "hype", "doom", "corporate"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			f.subject.stance === "against" &&
			!(f.subject as GameFrame).blowout,
		text: (f: ReplyFrame) =>
			`Hate saying it, but the ${(f.subject as GameFrame).winnerNick} earned that one.`,
	},
	{
		specific: true,
		id: "re.game.ugly",
		push: true,
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			f.subject.stance === "against" &&
			(f.subject as GameFrame).blowout,
		text: (f: ReplyFrame) =>
			`Nothing about that from the ${(f.subject as GameFrame).loserNick} is okay.`,
	},
	{
		specific: true,
		id: "re.game.breathe",
		tones: ["hype", "unhinged", "doom", "snark"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			f.subject.stance !== "neutral" &&
			(f.subject as GameFrame).nailbiter,
		text: () => `Did not breathe for the last two minutes of that.`,
	},
	{
		specific: true,
		id: "re.game.upset.hurt",
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			f.subject.stance === "against" &&
			(f.subject as GameFrame).upset,
		text: (f: ReplyFrame) =>
			`Losing that one to the ${(f.subject as GameFrame).winnerNick} is the part that stings.`,
	},
	{
		specific: true,
		id: "re.game.rolling",
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			f.subject.stance !== "against" &&
			(f.subject as GameFrame).streak !== undefined &&
			(f.subject as GameFrame).streak! >= 3,
		text: (f: ReplyFrame) =>
			`The ${(f.subject as GameFrame).winnerNick} keep stacking them.`,
	},
	{
		specific: true,
		id: "re.game.needone",
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" &&
			(f.subject as GameFrame).skid !== undefined &&
			(f.subject as GameFrame).skid! >= 3 &&
			!(f.subject as GameFrame).elimination,
		text: (f: ReplyFrame) =>
			`The ${(f.subject as GameFrame).loserNick} need a win from somewhere.`,
	},
	{
		specific: true,
		id: "re.perf.level",
		tones: ["hype", "unhinged", "beat", "corporate"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			f.subject.stance === "for" &&
			(f.subject as PerformanceFrame).huge,
		text: (f: ReplyFrame) =>
			`${(f.subject as PerformanceFrame).name} is on a different level right now.`,
	},
	{
		specific: true,
		id: "re.perf.respect",
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			f.subject.stance === "against" &&
			(f.subject as PerformanceFrame).huge,
		text: (f: ReplyFrame) =>
			`Not my guy, but you have to respect what ${(f.subject as PerformanceFrame).name} did there.`,
	},
	{
		specific: true,
		id: "re.perf.confidence",
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" &&
			f.subject.stance === "for" &&
			(f.subject as PerformanceFrame).cold,
		text: (f: ReplyFrame) =>
			`${(f.subject as PerformanceFrame).name} has to find another way when it is not falling.`,
	},

	// ABOUT THE TABLE AND THE NEWS, which had nothing but the tail.
	{
		specific: true,
		id: "re.st.jinx",
		tones: ["hype", "unhinged", "doom", "snark"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "standings" &&
			(f.subject as StandingsFrame).mine &&
			(f.subject as StandingsFrame).hot,
		text: () => `Do not jinx this. I am begging.`,
	},
	{
		specific: true,
		id: "re.st.basement",
		tones: ["doom", "snark", "unhinged"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "standings" && (f.subject as StandingsFrame).cold,
		text: (f: ReplyFrame) =>
			`The ${(f.subject as StandingsFrame).nick} keep finding new ways to lose.`,
	},
	{
		specific: true,
		id: "re.st.top",
		tones: ["hype", "unhinged", "corporate"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "standings" &&
			(f.subject as StandingsFrame).first &&
			(f.subject as StandingsFrame).mine,
		text: () => `Top of the league. Enjoy the view.`,
	},
	{
		specific: true,
		id: "re.st.doubt",
		push: true,
		when: (f: ReplyFrame) =>
			f.subject.kind === "standings" &&
			!(f.subject as StandingsFrame).mine &&
			((f.subject as StandingsFrame).hot ||
				(f.subject as StandingsFrame).first),
		text: (f: ReplyFrame) =>
			`Wake me when the ${(f.subject as StandingsFrame).nick} do it against somebody good.`,
	},
	{
		specific: true,
		id: "re.news.trade.wait",
		when: (f: ReplyFrame) =>
			f.subject.kind === "summary" &&
			(f.subject as SummaryFrame).leagueType === "trade",
		text: () => `Need to see how it looks on the floor before I grade it.`,
	},
	{
		specific: true,
		id: "re.news.trade.winner",
		push: true,
		tones: ["snark", "doom", "unhinged", "wonk"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "summary" &&
			(f.subject as SummaryFrame).leagueType === "trade",
		text: () => `There is a winner in this trade and it is not close.`,
	},
	{
		specific: true,
		id: "re.news.money",
		when: (f: ReplyFrame) =>
			f.subject.kind === "summary" &&
			((f.subject as SummaryFrame).leagueType === "freeAgent" ||
				(f.subject as SummaryFrame).leagueType === "reSigned"),
		text: () => `That number is going to age one way or the other.`,
	},
	{
		specific: true,
		id: "re.news.hurt",
		when: (f: ReplyFrame) =>
			f.subject.kind === "summary" && (f.subject as SummaryFrame).injury,
		text: () => `Hate this. Get well.`,
	},
	{
		specific: true,
		id: "re.news.award",
		when: (f: ReplyFrame) =>
			f.subject.kind === "summary" &&
			(f.subject as SummaryFrame).leagueType === "award" &&
			f.sameSide,
		text: () => `Deserved. Not close.`,
	},
	{
		specific: true,
		id: "re.news.award.robbed",
		push: true,
		tones: ["snark", "doom", "unhinged", "hype"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "summary" &&
			(f.subject as SummaryFrame).leagueType === "award" &&
			!f.sameSide,
		text: () => `Somebody got robbed here and everybody knows it.`,
	},

	// THE TAIL. On a busy night the day's duplicate check takes the good
	// lines first, and whoever comes last falls through to whatever is left -
	// so if what is left is one catch-all, every thread on every busy night
	// ends with the same word. Measured: three accounts a month all answering
	// "Fair." So the tail is wide, and every line in it is a different way of
	// saying very little.
	{
		id: "re.tail.true",
		when: (f: ReplyFrame) => !f.quote && f.sameSide && !f.opposed,
		text: () => `True.`,
	},
	{
		id: "re.tail.suppose",
		when: (f: ReplyFrame) => !f.quote && f.sameSide && !f.opposed,
		text: () => `Suppose so.`,
	},
	{
		id: "re.tail.maybe",
		when: (f: ReplyFrame) => !f.quote && !f.sameSide,
		text: () => `Maybe.`,
	},
	{
		id: "re.tail.hardtosay",
		when: (f: ReplyFrame) =>
			!f.quote &&
			!f.sameSide &&
			(f.subject.kind === "standings" || f.subject.kind === "summary"),
		text: () => `Hard to say either way.`,
	},
	{
		id: "re.tail.seen",
		tones: ["doom", "snark"],
		when: (f: ReplyFrame) => !f.quote,
		text: () => `Seen it.`,
	},
	{
		id: "re.tail.point",
		when: (f: ReplyFrame) => !f.quote && !f.sameSide && f.heat < 0.5,
		text: () => `You have a point.`,
	},
	{
		id: "re.tail.notsure",
		push: true,
		when: (f: ReplyFrame) => !f.quote && !f.sameSide,
		text: () => `Not sure about that one.`,
	},
	{
		id: "re.tail.wewill",
		when: (f: ReplyFrame) => !f.quote && !f.sameSide && f.later,
		text: () => `We will find out.`,
	},
	{
		id: "re.tail.reading",
		push: true,
		when: (f: ReplyFrame) => !f.quote && !f.sameSide,
		text: (f: ReplyFrame) => `Reading this one twice, ${f.parentHandle}.`,
	},
	{
		id: "re.tail.enough",
		when: (f: ReplyFrame) => !f.quote && f.sameSide && !f.opposed,
		text: () => `Good enough for me.`,
	},
	// The catch-all, so a thread is never left dangling for want of a line.
	{
		id: "re.neutral",
		when: (f: ReplyFrame) =>
			!f.quote && ((f.sameSide && !f.opposed) || f.heat < 0.5),
		text: () => `Fair.`,
	},
];

// THE POSTER ANSWERING BACK, to somebody who came at it. Its own bank
// because it is its own act: the poster is defending what it said. Asked of
// the general bank this answered "You again" with "Co-signed.", "Say it
// louder" and "Suppose so" - agreeing with its heckler. Nothing here agrees.
const RETORT_TEMPLATES: Template<any>[] = [
	{
		id: "rt.stand",
		tones: ["beat", "wonk", "wire", "corporate"],
		text: () => `I stand by it.`,
	},
	{
		id: "rt.differ",
		tones: ["beat", "wonk", "wire", "corporate"],
		text: () => `Happy to disagree on this one.`,
	},
	{
		id: "rt.same.read",
		tones: ["beat", "wonk", "wire"],
		text: () => `Fair to push back. I still read it the same way.`,
	},
	{
		id: "rt.wonk.numbers",
		tones: ["wonk"],
		text: () => `The box score is right there. Read it again.`,
	},
	{
		id: "rt.corp.thanks",
		tones: ["corporate"],
		text: () => `Appreciate you watching all the same.`,
	},
	{
		id: "rt.scroll",
		tones: ["snark", "unhinged"],
		text: (f: ReplyFrame) => `Keep scrolling, ${f.parentHandle}.`,
	},
	{
		id: "rt.asked",
		tones: ["snark", "unhinged", "hype"],
		text: (f: ReplyFrame) => `Nobody asked, ${f.parentHandle}.`,
	},
	{
		id: "rt.every",
		tones: ["snark", "doom", "unhinged"],
		text: (f: ReplyFrame) =>
			`Every time, ${f.parentHandle}. Every single time.`,
	},
	{
		id: "rt.bold",
		tones: ["snark", "hype"],
		text: (f: ReplyFrame) => `Bold of you, ${f.parentHandle}.`,
	},
	{
		id: "rt.still.right",
		tones: ["hype", "snark", "unhinged"],
		text: () => `Noted. Still right.`,
	},
	{
		id: "rt.logoff",
		tones: ["unhinged"],
		text: (f: ReplyFrame) => `Log off, ${f.parentHandle}.`,
	},
	{
		id: "rt.apology",
		tones: ["hype", "unhinged"],
		text: () => `I will be right here when you want to apologise.`,
	},
	{
		id: "rt.wrong.always",
		tones: ["hype", "unhinged", "snark"],
		text: () => `You say this every time and you are wrong every time.`,
	},
	{
		id: "rt.point",
		tones: ["snark", "unhinged", "doom"],
		text: () => `Come back when you have a point.`,
	},
	{
		id: "rt.doom.hope",
		tones: ["doom"],
		text: () => `I hope you are right. You are not.`,
	},
	{
		id: "rt.doom.adult",
		tones: ["doom", "snark"],
		when: (f: ReplyFrame) =>
			f.parentTone === "hype" || f.parentTone === "unhinged",
		text: () => `Somebody in this thread has to be the adult.`,
	},
	{
		id: "rt.hype.fun",
		tones: ["hype", "unhinged"],
		when: (f: ReplyFrame) =>
			f.parentTone === "doom" || f.parentTone === "snark",
		text: (f: ReplyFrame) => `Some of us enjoy being fans, ${f.parentHandle}.`,
	},
	{
		id: "rt.watch",
		tones: ["hype", "snark", "unhinged", "doom"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" || f.subject.kind === "performance",
		text: () => `Did we watch the same game?`,
	},
	{
		id: "rt.scoreboard",
		tones: ["hype", "snark", "unhinged"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" && f.subject.stance === "for",
		text: (f: ReplyFrame) => `Scoreboard, ${f.parentHandle}.`,
	},
	{
		id: "rt.lost.know",
		tones: ["doom", "hype", "unhinged"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "game" && f.subject.stance === "against",
		text: () => `We lost. I know. You do not have to tell me.`,
	},
	{
		id: "rt.player",
		tones: ["hype", "unhinged"],
		when: (f: ReplyFrame) =>
			f.subject.kind === "performance" && f.subject.stance === "for",
		text: (f: ReplyFrame) =>
			`${(f.subject as PerformanceFrame).name} does not need your approval.`,
	},
];

// Whether a written reply was pushing back, which is the only kind the
// original poster answers.
// Which way a voice leans about its own club: the believers up, the doomer
// down, everybody else level.
const outlookOf = (tone: SocialTone): number =>
	tone === "hype" || tone === "unhinged" || tone === "corporate"
		? 1
		: tone === "doom"
			? -1
			: 0;

export const replyPushes = (templateId: string): boolean =>
	REPLY_TEMPLATES.some(
		(template) => template.id === templateId && template.push,
	);

export const writeReplyDetailed = ({
	account,
	parent,
	event,
	heat,
	quote,
	pool,
	rng,
	avoid,
	staleTemplates,
	parentText,
	back,
}: {
	account: ResolvedSocialAccount;
	parent: ResolvedSocialAccount;
	event: SocialEvent;
	heat: number;
	quote?: boolean;
	// The original poster answering a reply that came at it. See
	// RETORT_TEMPLATES.
	back?: boolean;
	pool: PhrasePool;
	rng: () => number;
	avoid?: AvoidFn;
	// Template ids this account used recently.
	staleTemplates?: ReadonlySet<string>;
	// The post being answered, as it was written. See the parrot rule below.
	parentText?: string;
}): WrittenPost | undefined => {
	const subject = frameFor(account, event);
	if (!subject) {
		return undefined;
	}
	const parentStance = stanceOf(parent, event);
	const tone0 = account.personality.tone;
	const frame: ReplyFrame = {
		parentName: parent.name,
		parentHandle: `@${parent.handle}`,
		sameSide: parentStance === subject.stance,
		heat,
		// Only an account with a genuinely higher bar reads another as wrong.
		correcting:
			account.personality.accuracy - parent.personality.accuracy >= 0.3,
		quote: quote === true,
		back: back === true,
		parentTone: parent.personality.tone,
		opposed: outlookOf(parent.personality.tone) * outlookOf(tone0) < 0,
		parentKind: parent.kind,
		later: event.facts.playoffs !== true && event.facts.series !== true,
		subject,
	};

	const { tone } = account.personality;
	const eligible = (back === true ? RETORT_TEMPLATES : REPLY_TEMPLATES).filter(
		(template) =>
			(template.tones === undefined || template.tones.includes(tone)) &&
			(template.when === undefined || template.when(frame)),
	);
	if (eligible.length === 0) {
		return undefined;
	}
	// THE PARROT RULE. Preferring lines that carry a number made replies
	// engage with the post - and then made a third of them read the post's own
	// number back at it: "118-109. that is how you do it" answered with
	// "118-109. I will take it." Ninety-four of them in a forty-five day
	// corpus. Nobody talks like that; quoting a figure back is what you do
	// when you have not read past it.
	//
	// So a reply may not be built ENTIRELY out of numbers the post already
	// gave. It can add one (the six turnovers under a post about the points),
	// and it can say something without numbers at all, but it cannot echo.
	// Refusing it here rather than in each template's `when` means the next
	// candidate is tried, which is what the loop is already for.
	const parentNumbers = new Set(parentText?.match(/\d+/g) ?? []);
	const echoes = (core: string): boolean => {
		const mine = core.match(/\d+/g);
		return (
			mine !== null &&
			mine.length > 0 &&
			mine.every((n) => parentNumbers.has(n))
		);
	};

	return writeFirstAcceptable({
		eligible,
		frame,
		account,
		pool,
		rng,
		ledgerKey: frame.quote ? "tmpl:quote" : "tmpl:reply",
		avoid: (core, text) =>
			echoes(core) || (avoid !== undefined && avoid(core, text)),
		staleTemplates,
		preferSpecific: true,
	});
};

export const writeReply = (
	args: Parameters<typeof writeReplyDetailed>[0],
): string | undefined => writeReplyDetailed(args)?.text;

// ---------------------------------------------------------------- VOICE

const POSITIVE_EMOJI = ["🔥", "😤", "🙌", "💪", "👏"];
const NEGATIVE_EMOJI = ["💀", "😭", "🤡", "🥴", "😐"];
const NEUTRAL_EMOJI = ["👀", "📈", "🧠", "📝"];

// Censored on purpose. The dial exists so an angry account reads angry, not so
// the app ships slurs into a screenshot.
const EXPLETIVES = ["damn", "hell", "garbage", "brutal"];

const stripTerminal = (text: string) => text.replace(/[!.]+$/, "");

// ---- OPENERS AND CLOSERS.
//
// A template is the middle of a post. Real posts have a beginning and an end
// too - a throat-clear, a sign-off - and they are what turn eight lines about
// a win into a few hundred. They carry NO NUMBERS, ever, because the number
// checker would refuse them and because a sign-off with a score in it is not
// a sign-off. `mood` keeps "Run it back." off a loss.
type Fragment = {
	text: string;
	tones?: SocialTone[];
	mood?: "up" | "down";
};

export const OPENERS: Fragment[] = [
	// WIDENED AGAINST A MEASUREMENT. Twenty-four of forty-five days had two
	// accounts open with the same word, and the arithmetic is the whole story:
	// an account writes its day in its own pool, so nothing can stop two of
	// them reaching for the same throat-clear, and the beat had thirteen of
	// these against about nine beat posts a night. The wire had ONE. These are
	// the flat, factual registers, which is exactly where a repeat is most
	// obvious, because there is nothing else in the sentence to hide it.
	{ text: "Filing this one.", tones: ["beat"] },
	{ text: "One for the file.", tones: ["beat"] },
	{ text: "In case you missed it:", tones: ["beat", "wire"] },
	{ text: "Before I forget:", tones: ["beat"] },
	{ text: "Worth a line:", tones: ["beat", "wonk"] },
	{ text: "Noted here:", tones: ["beat", "wonk"] },
	{ text: "On the record:", tones: ["beat", "wire"] },
	{ text: "Adding this.", tones: ["beat"] },
	{ text: "Confirmed:", tones: ["wire"] },
	{ text: "Filing:", tones: ["wire"] },
	{ text: "For the record:", tones: ["wire", "wonk"] },
	{ text: "As reported:", tones: ["wire"] },
	{ text: "Told:", tones: ["wire"] },
	{ text: "The numbers:", tones: ["wonk"] },
	{ text: "One data point:", tones: ["wonk"] },

	// Beat.
	{ text: "Quick one.", tones: ["beat"] },
	{ text: "For the notebook:", tones: ["beat"] },
	{ text: "Worth noting.", tones: ["beat", "wonk"] },
	{ text: "From the arena:", tones: ["beat"] },
	{ text: "Postgame note.", tones: ["beat"] },
	{ text: "One more from tonight.", tones: ["beat"] },
	{ text: "Late add.", tones: ["beat", "wonk"] },
	{ text: "Housekeeping.", tones: ["beat"] },
	// Hype.
	{ text: "Listen.", tones: ["hype", "unhinged"] },
	{ text: "Okay.", tones: ["hype", "snark"] },
	{ text: "Yeah.", tones: ["hype"] },
	{ text: "Told you.", tones: ["hype", "doom"], mood: "up" },
	{ text: "Not surprised.", tones: ["hype", "snark", "doom"] },
	{ text: "Look.", tones: ["hype", "beat", "snark"] },
	{ text: "Real quick.", tones: ["hype", "unhinged"] },
	{ text: "Nah.", tones: ["hype", "unhinged"], mood: "down" },
	{ text: "Say what you want.", tones: ["hype"] },
	{ text: "Sorry not sorry.", tones: ["hype", "unhinged"], mood: "up" },
	// Snark.
	{ text: "Ah.", tones: ["snark"] },
	{ text: "Sure.", tones: ["snark"] },
	{ text: "Cool.", tones: ["snark"] },
	{ text: "Fun.", tones: ["snark"] },
	{ text: "Right.", tones: ["snark", "doom"] },
	{ text: "Neat.", tones: ["snark"] },
	{ text: "Ah yes.", tones: ["snark"] },
	{ text: "Love that.", tones: ["snark"] },
	{ text: "Incredible.", tones: ["snark", "hype"] },
	{ text: "Wonderful.", tones: ["snark"] },
	{ text: "Big night.", tones: ["snark", "beat"], mood: "up" },
	// Doom.
	{ text: "Yep.", tones: ["doom"] },
	{ text: "Here we go.", tones: ["doom", "unhinged"] },
	{ text: "As expected.", tones: ["doom", "wonk"] },
	{ text: "Called it.", tones: ["doom", "snark"] },
	{ text: "Naturally.", tones: ["doom", "snark"] },
	{ text: "Of course.", tones: ["doom"] },
	{ text: "Sigh.", tones: ["doom"], mood: "down" },
	{ text: "Right on schedule.", tones: ["doom", "snark"] },
	{ text: "Every time.", tones: ["doom"] },
	// Wonk.
	{ text: "Note:", tones: ["wonk"] },
	{ text: "Small thing.", tones: ["wonk", "beat"] },
	{ text: "For context:", tones: ["wonk", "beat"] },
	{ text: "Data point.", tones: ["wonk"] },
	{ text: "One detail.", tones: ["wonk", "beat"] },
	{ text: "Quietly:", tones: ["wonk"] },
	{ text: "For the record:", tones: ["wonk", "wire"] },
	// Unhinged.
	{ text: "OKAY.", tones: ["unhinged"] },
	{ text: "NO.", tones: ["unhinged"], mood: "down" },
	{ text: "hello???", tones: ["unhinged"] },
	{ text: "excuse me.", tones: ["unhinged"] },
	{ text: "I am screaming.", tones: ["unhinged"] },
	{ text: "wait.", tones: ["unhinged"] },
	{ text: "oh my god.", tones: ["unhinged"] },
	{ text: "somebody explain.", tones: ["unhinged"], mood: "down" },
	{ text: "I cannot.", tones: ["unhinged"] },
];

export const CLOSERS: Fragment[] = [
	// Beat.
	{ text: "More to come.", tones: ["beat"] },
	{ text: "Full story to come.", tones: ["beat"] },
	{ text: "Notebook later.", tones: ["beat"] },
	{ text: "More as I get it.", tones: ["beat", "wire"] },
	{ text: "That is the night.", tones: ["beat"] },
	{ text: "On to the next one.", tones: ["beat", "corporate"] },
	// Hype.
	{ text: "We move.", tones: ["hype", "unhinged"] },
	{ text: "On to the next.", tones: ["hype", "corporate"] },
	{ text: "That is all.", tones: ["hype", "snark"] },
	{ text: "Simple.", tones: ["hype"] },
	{ text: "Say less.", tones: ["hype", "unhinged"], mood: "up" },
	{ text: "Run it back.", tones: ["hype", "unhinged"], mood: "up" },
	{ text: "Not worried.", tones: ["hype"], mood: "down" },
	{ text: "Book it.", tones: ["hype"], mood: "up" },
	{ text: "Believe it.", tones: ["hype"], mood: "up" },
	{ text: "We are fine.", tones: ["hype", "unhinged"], mood: "down" },
	// Snark.
	{ text: "Anyway.", tones: ["snark", "doom"] },
	{ text: "Carry on.", tones: ["snark"] },
	{ text: "Moving on.", tones: ["snark", "wonk"] },
	{ text: "Whatever.", tones: ["snark", "doom"] },
	{ text: "Great stuff.", tones: ["snark"] },
	{ text: "Noted.", tones: ["snark", "wonk"] },
	{ text: "Do with that what you will.", tones: ["snark", "wonk"] },
	// Doom.
	{ text: "Long season.", tones: ["doom", "beat"] },
	{ text: "It is what it is.", tones: ["doom"] },
	{ text: "Same as always.", tones: ["doom"] },
	{ text: "Ask me again later.", tones: ["doom", "snark"] },
	{ text: "We know how this goes.", tones: ["doom"] },
	{ text: "Do not get attached.", tones: ["doom"], mood: "up" },
	// Wonk.
	{ text: "Small sample.", tones: ["wonk"] },
	{ text: "Worth watching.", tones: ["wonk", "beat"] },
	{ text: "Numbers are numbers.", tones: ["wonk"] },
	{ text: "File it away.", tones: ["wonk", "beat"] },
	{ text: "More data needed.", tones: ["wonk"] },
	{ text: "Caveats apply.", tones: ["wonk"] },
	// Corporate. Sparse on purpose.
	{ text: "Thank you for the support.", tones: ["corporate"] },
	{ text: "See you next game.", tones: ["corporate"] },
	{ text: "Onward.", tones: ["corporate"] },
	// Unhinged.
	{ text: "I need to lie down.", tones: ["unhinged"] },
	{ text: "goodnight.", tones: ["unhinged"] },
	{ text: "that is the tweet.", tones: ["unhinged", "snark"] },
	{ text: "no further questions.", tones: ["unhinged", "snark"] },
	{ text: "I am not okay.", tones: ["unhinged"], mood: "down" },
	{ text: "do not talk to me.", tones: ["unhinged"], mood: "down" },
	{ text: "we are so back.", tones: ["unhinged", "hype"], mood: "up" },
	{ text: "it is over.", tones: ["unhinged", "doom"], mood: "down" },
];

const fragmentsFor = (
	list: Fragment[],
	tone: SocialTone,
	positive: boolean | undefined,
): string[] =>
	list
		.filter(
			(fragment) =>
				(fragment.tones === undefined || fragment.tones.includes(tone)) &&
				(fragment.mood === undefined ||
					(fragment.mood === "up" && positive === true) ||
					(fragment.mood === "down" && positive === false)),
		)
		.map((fragment) => fragment.text);

const sentences = (text: string) =>
	text
		.split(/[!.?]+/)
		.map((part) => part.trim())
		.filter((part) => part.length > 0);

// A line that already opens with a label ("FINAL:", "Breaking:") or a number,
// or that is itself a two-word reaction, does not want a throat-clear in front
// of it. "Okay. Okay." is the machine showing.
const canOpen = (text: string) => {
	if (text.length < 14 || /^[A-Za-z]+:/.test(text) || /^\d/.test(text)) {
		return false;
	}
	const first = sentences(text)[0];
	return first !== undefined && first.split(" ").length > 2;
};

// A line whose last sentence is already a sign-off ("On to the next.") does
// not want another one after it, and a question does not want an answer the
// poster did not write.
const canClose = (text: string) => {
	if (text.endsWith("?")) {
		return false;
	}
	const last = sentences(text).at(-1);
	return last !== undefined && last.split(" ").length > 3;
};

const ensureTerminal = (text: string) =>
	/[!.?]$/.test(text) ? text : `${text}.`;

// Shout one phrase rather than the whole line: an entire post in caps is
// unreadable, and not what anybody actually does.
//
// Words nobody emphasizes. Shouting one is the tell that a machine chose the
// span: "in A 105-104 win", "enjoy it WHILE IT lasts", "win IS a win". A run
// has to both start and end on something worth raising your voice about.
const NEVER_SHOUT = new Set([
	"a",
	"an",
	"the",
	"and",
	"or",
	"but",
	"if",
	"so",
	"of",
	"to",
	"in",
	"on",
	"at",
	"by",
	"for",
	"from",
	"with",
	"as",
	"is",
	"was",
	"are",
	"were",
	"be",
	"been",
	"it",
	"its",
	"he",
	"his",
	"him",
	"they",
	"them",
	"we",
	"us",
	"our",
	"you",
	"your",
	"that",
	"this",
	"these",
	"those",
	"there",
	"here",
	"than",
	"then",
	"over",
	"out",
	"up",
	"down",
	"into",
	"about",
	"after",
	"before",
	"while",
	"when",
	"how",
	"who",
	"not",
	"no",
	"do",
	"does",
	"did",
	"has",
	"have",
	"had",
	"will",
	"would",
	"can",
	"could",
	"just",
	"still",
	"very",
	"all",
	"any",
	"both",
	"each",
	"some",
	"such",
	"only",
	"even",
	"also",
	"more",
	"most",
	"much",
	"many",
	"own",
	"off",
	"per",
	"yet",
	"too",
	"nor",
	"one",
	"two",
	"back",
	"get",
	"got",
	"go",
	"goes",
	"went",
	"say",
	"says",
	"said",
	"make",
	"makes",
	"made",
	"take",
	"takes",
	"took",
	"come",
	"came",
	"now",
	"well",
	"what",
	"which",
	"why",
	"where",
	"am",
	"im",
	"ive",
	"its",
]);

// Strips the punctuation a token is wearing before asking what word it is, so
// "lasts." and "it," are judged as "lasts" and "it".
const shoutable = (token: string): boolean => {
	// A handle is a link and a hashtag is a tag; re-casing either changes
	// what it points at, or at least what it looks like it points at.
	if (token.startsWith("@") || token.startsWith("#")) {
		return false;
	}
	const bare = token.replaceAll(/[^\dA-Za-z]/g, "").toLowerCase();
	return bare.length > 0 && !NEVER_SHOUT.has(bare);
};

const shoutSomething = (rng: () => number, text: string): string => {
	const raw = text.split(" ");
	const words: string[] = [];
	for (const word of raw) {
		const previous = words.at(-1);
		if (
			previous !== undefined &&
			/^[A-Z]/.test(word) &&
			/^[A-Z]/.test(previous)
		) {
			words[words.length - 1] = `${previous} ${word}`;
		} else {
			words.push(word);
		}
	}
	if (words.length < 3) {
		return text.toUpperCase();
	}

	// Only start on a real word. If the line is nothing but function words -
	// which happens to the very short reply banks - say it normally.
	const starts = words
		.map((word, i) => (shoutable(word) ? i : -1))
		.filter((i) => i >= 0 && i <= words.length - 1);
	if (starts.length === 0) {
		return text;
	}
	const start = starts[Math.floor(rng() * starts.length)]!;

	// At most half the line. Capping the RUN rather than the chance is what
	// keeps this from occasionally shouting an entire post, which is both
	// unreadable and not what anybody actually does.
	let len = Math.min(
		words.length - start,
		1 + Math.floor(rng() * 3),
		Math.max(1, Math.floor(words.length / 2)),
	);
	// Trim function words off the END of the run for the same reason they
	// cannot begin it - and a handle or hashtag anywhere inside it ends the
	// run before it, since shoutable() refuses those too.
	for (let i = start + 1; i < start + len; i++) {
		if (!shoutable(words[i]!)) {
			len = i - start;
			break;
		}
	}
	while (len > 1 && !shoutable(words[start + len - 1]!)) {
		len -= 1;
	}

	for (let i = start; i < start + len; i++) {
		words[i] = words[i]!.toUpperCase();
	}
	return words.join(" ");
};

export const applyVoice = ({
	text,
	personality,
	quirks = NO_QUIRKS,
	pool,
	rng,
	positive,
	quiet = false,
	onTopic = true,
}: {
	text: string;
	personality: SocialPersonality;
	quirks?: SocialQuirks;
	pool: PhrasePool;
	rng: () => number;
	// Whether the news is good from this account's point of view, which is what
	// decides between a fire emoji and a skull.
	positive: boolean | undefined;
	// No decoration at all - see Template.quiet.
	quiet?: boolean;
	// Whether this post is about the account's own team, which is the only
	// time its team hashtag makes sense.
	onTopic?: boolean;
}): string => {
	let out = text;
	const { tone } = personality;

	if (!quiet && rng() < personality.profanity) {
		const word = pool.pick(rng, EXPLETIVES, "voice:expletive");
		out = `${word}. ${out}`;
	}

	// How often this account adds a beginning or an end at all. A terse
	// account rarely does; a rambling one usually does one or the other.
	const chatty = quiet ? 0 : Math.min(0.5, 0.1 + 0.35 * personality.verbosity);

	// A NOTE ON WHY THESE REPEAT ACROSS ACCOUNTS, since the obvious fix does
	// not work. Measured over forty-five days, twenty-four of them had a beat
	// writer open with a word another beat writer had already used that night -
	// "Housekeeping." three times on one page.
	//
	// The pool's cross-pool ledger (takeUnclaimed) looks like the answer and is
	// not: an account writes its whole day in its OWN pool and its own batch,
	// deliberately, because that is what makes a post read identically on the
	// timeline and on the author's profile. A claim shared between accounts
	// would make what an account says depend on who else posted, and the two
	// views would drift apart. Swapping it in changes nothing, which is how
	// this was established.
	//
	// So the only honest lever is the size of the bank: eight beat openers
	// against nine beat posts a night collide by arithmetic, whatever the seed.
	// See OPENERS.
	if (rng() < chatty * quirks.openerRate && canOpen(out)) {
		// One colon per post. "Noted here: Never really in doubt: Bulls by
		// 13" is a label on a label.
		const options = fragmentsFor(OPENERS, tone, positive).filter(
			(opener) => !(opener.endsWith(":") && out.includes(":")),
		);
		if (options.length > 0) {
			out = `${pool.pick(rng, options, "voice:opener")} ${out}`;
		}
	}
	if (rng() < chatty * quirks.closerRate && canClose(out)) {
		const options = fragmentsFor(CLOSERS, tone, positive);
		if (options.length > 0) {
			out = `${ensureTerminal(out)} ${pool.pick(rng, options, "voice:closer")}`;
		}
	}

	// Casing BEFORE shouting. The other order lowercased the shout away, so an
	// account that types in lowercase - which is most of the fan accounts -
	// could never emphasize anything, however high its dial was set.
	if (personality.formality < 0.3) {
		out = out.toLowerCase();
		out = stripTerminal(out);
	} else if (personality.formality < 0.6 && rng() < 0.5) {
		out = stripTerminal(out);
	}

	// Trailing off is a lowercase habit; a sentence break in a formal post is
	// followed by a capital, which this deliberately does not match.
	if (quirks.ellipses && rng() < 0.5) {
		out = out.replaceAll(/\. (?=[a-z])/g, "... ");
	}

	if (!quiet && rng() < personality.caps) {
		out = shoutSomething(rng, out);
	}

	if (
		!quiet &&
		personality.catchphrases.length > 0 &&
		rng() < 0.25 &&
		// Not on top of a line that already opens with its own throat-clear
		// ("For the record:") - "Sources tell me For the record:" is two
		// openers glued together, and it showed up under a news card.
		!/^[^!.?]{0,24}:/.test(out)
	) {
		const phrase = pool.pick(
			rng,
			personality.catchphrases,
			"voice:catchphrase",
		);
		// The insider's preset said "ESPN Sources:" until change 785; accounts
		// made before then still carry it in their league.
		out = `${phrase === "ESPN Sources:" ? "League sources:" : phrase} ${out}`;
	}

	if (quirks.exclaims && positive === true && !quiet && rng() < 0.6) {
		out = out.endsWith(".") ? `${out.slice(0, -1)}!` : `${out}!`;
	}

	// A team hashtag belongs on a post about that team. A Miami beat writer
	// signing a note about a Dallas series "#MIA" is the machine showing.
	if (
		quirks.hashtag !== undefined &&
		!quiet &&
		onTopic &&
		rng() < quirks.hashtagRate
	) {
		out = `${out} ${quirks.hashtag}`;
	}

	// The dial means what it says: an account set to 1 always adds one. The
	// rarity lives in the archetype defaults, not in a cap here, so the editor
	// can still make an emoji person on purpose.
	const emojiChance = quiet ? 0 : personality.emoji + quirks.emojiBoost;
	if (rng() < emojiChance) {
		// A FRANCHISE DOES NOT MOCK ITS OWN PLAYER. The corporate-loss bank
		// already keeps a club from celebrating its own defeat, but that only
		// covers GAME posts - and a club posting one of its own men's lines
		// from a night the club lost is a negative frame, so it drew from the
		// mocking bank: "24 PTS · 16 REB · 3 AST for Jalen Mathis. 💀", and a
		// clown on somebody's triple-double. No club account has ever done
		// that. The neutral bank is the worst a franchise gets.
		const bank =
			positive === undefined
				? NEUTRAL_EMOJI
				: positive
					? POSITIVE_EMOJI
					: tone === "corporate"
						? NEUTRAL_EMOJI
						: NEGATIVE_EMOJI;
		out = `${out} ${pool.pick(rng, bank, "voice:emoji")}`;
	}

	return out;
};

// ---------------------------------------------------------------- WRITING

// Which bank a speaker draws from. Routing on WHO IS TALKING rather than only
// on what happened is what stops a player narrating his own box score in the
// third person, and it is why the player banks are separate files' worth of
// lines rather than extra tones on the reporter banks.
// THE SEASON, TALKED ABOUT. Every line here names a real number the event
// carries - a record, a streak, a games-back - because "they are rolling" with
// nothing behind it is the emptiest thing an account can post.
const STANDINGS_TEMPLATES: Template<StandingsFrame>[] = [
	// A run.
	{
		id: "st.hot.wire",
		tones: ["wire", "beat", "wonk"],
		when: (f) => f.hot,

		text: (f) =>
			`${f.team} have won ${f.streak} in a row. They are ${f.won}-${f.lost}.`,
	},
	{
		id: "st.hot.short",
		tones: ["wire", "beat"],
		when: (f) => f.hot,

		text: (f) =>
			`${f.streak} straight for ${f.abbrev}, now ${f.won}-${f.lost}.`,
	},
	{
		id: "st.hot.mine",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => f.hot && f.mine,

		mood: "up",
		text: (f) => `${f.streak} in a row. Nobody wants to see us right now.`,
	},
	{
		id: "st.hot.mine.two",
		tones: ["hype", "unhinged"],
		when: (f) => f.hot && f.mine,

		mood: "up",
		text: (f) =>
			`${f.won}-${f.lost}. Say the ${f.nick} are not for real again.`,
	},
	{
		id: "st.hot.doom",
		tones: ["doom", "snark"],
		when: (f) => f.hot && f.mine,

		text: (f) =>
			`${f.streak} straight and I am still waiting for the other shoe.`,
	},
	{
		id: "st.hot.other",
		tones: ["snark", "doom", "wonk"],
		when: (f) => f.hot && !f.mine,

		text: (f) =>
			`${f.nick} have won ${f.streak} in a row. Cool. Great. Love it.`,
	},
	{
		id: "st.hot.respect",
		tones: ["beat", "wonk", "wire"],
		when: (f) => f.hot && !f.mine,

		text: (f) =>
			`Whatever the ${f.nick} are doing, ${f.streak} in a row says it is working.`,
	},

	// A collapse.
	{
		id: "st.cold.wire",
		tones: ["wire", "beat", "wonk"],
		when: (f) => f.cold,

		text: (f) =>
			`${f.team} have lost ${f.streak} straight. They fall to ${f.won}-${f.lost}.`,
	},
	{
		id: "st.cold.short",
		tones: ["wire", "beat"],
		when: (f) => f.cold,

		text: (f) =>
			`${f.abbrev} drop their ${f.streak}th in a row. ${f.won}-${f.lost}.`,
	},
	{
		id: "st.cold.mine",
		tones: ["doom", "snark", "unhinged"],
		when: (f) => f.cold && f.mine,

		mood: "down",
		text: (f) => `${f.streak} in a row. ${f.won}-${f.lost}. I am not okay.`,
	},
	{
		id: "st.cold.mine.two",
		tones: ["doom", "snark"],
		when: (f) => f.cold && f.mine,

		mood: "down",
		text: (f) => `Losing ${f.streak} straight takes real commitment.`,
	},
	{
		id: "st.cold.hope",
		tones: ["hype", "corporate"],
		when: (f) => f.cold && f.mine,

		mood: "up",
		text: (f) => `${f.won}-${f.lost} and I am not going anywhere. It turns.`,
	},
	{
		id: "st.cold.other",
		tones: ["snark", "unhinged"],
		when: (f) => f.cold && !f.mine,

		text: (f) => `Somebody check on the ${f.nick}. ${f.streak} in a row.`,
	},
	{
		id: "st.cold.wonk",
		tones: ["wonk", "beat"],
		when: (f) => f.cold,

		text: (f) =>
			`${f.streak} straight losses is not variance any more. ${f.won}-${f.lost}.`,
	},

	// The top of the league.
	{
		id: "st.first.wire",
		tones: ["wire", "beat", "wonk"],
		when: (f) => f.first,

		text: (f) => `Best record in the league: ${f.team}, ${f.won}-${f.lost}.`,
	},
	{
		id: "st.first.mine",
		tones: ["hype", "corporate", "unhinged"],
		when: (f) => f.first && f.mine,

		mood: "up",
		text: (f) => `${f.won}-${f.lost}. Best in the league. That is the post.`,
	},
	{
		id: "st.first.doom",
		tones: ["doom", "snark"],
		when: (f) => f.first && f.mine,

		text: () =>
			`First place in the regular season means nothing and you all know it.`,
	},
	{
		id: "st.first.other",
		tones: ["snark", "doom", "wonk"],
		when: (f) => f.first && !f.mine,

		text: (f) =>
			`${f.nick} at ${f.won}-${f.lost} and everyone has decided it is over.`,
	},

	// The bottom.
	{
		id: "st.worst.wire",
		tones: ["wire", "beat", "wonk"],
		when: (f) => f.worst,

		text: (f) =>
			`${f.team} own the league's worst record at ${f.won}-${f.lost}.`,
	},
	{
		id: "st.worst.mine",
		tones: ["doom", "snark", "unhinged"],
		when: (f) => f.worst && f.mine,

		mood: "down",
		text: (f) =>
			`${f.won}-${f.lost}. Worst in the league. At least the pick will be good.`,
	},
	{
		id: "st.worst.hype",
		tones: ["hype", "corporate"],
		when: (f) => f.worst && f.mine,

		text: (f) => `${f.won}-${f.lost} is not who we are. Long way to go.`,
	},

	// A playoff series, which is the only thing anybody talks about once the
	// regular-season table has stopped moving.
	{
		id: "st.series.wire",
		tones: ["wire", "beat", "wonk"],
		when: (f) => !f.decided && f.series && !f.tied,
		text: (f) => `${f.team} lead the ${f.rivalNick} ${f.lead}-${f.behind}.`,
	},
	{
		id: "st.series.tied",
		tones: ["wire", "beat", "wonk", "corporate"],
		when: (f) => !f.decided && f.series && f.tied,
		text: (f) =>
			`${f.team} and the ${f.rivalNick} are level at ${f.lead}-${f.behind}.`,
	},
	{
		id: "st.series.clinch",
		tones: ["wire", "beat", "hype", "corporate"],
		when: (f) => !f.decided && f.series && f.clinching,
		text: (f) =>
			`${f.rival} are one loss from the end of their season. ${f.lead}-${f.behind}.`,
	},
	{
		id: "st.series.mine.up",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => !f.decided && f.series && f.mine && !f.tied,
		mood: "up",
		text: (f) => `${f.lead}-${f.behind}. Close it out.`,
	},
	{
		id: "st.series.mine.doom",
		tones: ["doom", "snark"],
		when: (f) => !f.decided && f.series && f.mine && !f.tied,
		text: (f) => `${f.lead}-${f.behind} means nothing. We have blown worse.`,
	},
	{
		id: "st.series.against",
		tones: ["doom", "snark", "unhinged"],
		when: (f) => !f.decided && f.series && f.trailing,
		mood: "down",
		text: (f) => `Down ${f.behind}-${f.lead} to the ${f.nick}. Wonderful.`,
	},
	{
		id: "st.series.against.doom2",
		tones: ["doom", "snark"],
		when: (f) => !f.decided && f.series && f.trailing,
		mood: "down",
		text: (f) =>
			`${f.behind}-${f.lead}. We are not beating the ${f.nick} four times.`,
	},
	{
		id: "st.series.against.doom3",
		tones: ["doom", "unhinged"],
		when: (f) => !f.decided && f.series && f.trailing && f.clinching,
		mood: "down",
		text: () => `One more and the season is over. I am going to be sick.`,
	},
	{
		id: "st.series.against.quiet",
		tones: ["wire", "beat", "wonk", "corporate"],
		when: (f) => !f.decided && f.series && f.trailing,
		text: (f) => `Facing a ${f.lead}-${f.behind} hole against the ${f.nick}.`,
	},
	{
		id: "st.series.against.wonk",
		tones: ["wonk", "beat"],
		when: (f) => !f.decided && f.series && f.trailing,
		text: (f) =>
			`Nobody has to tell me what ${f.behind}-${f.lead} means. I can read.`,
	},
	{
		id: "st.series.against.tied",
		tones: ["hype", "corporate", "beat"],
		when: (f) => !f.decided && f.series && f.trailing && f.tied,
		mood: "up",
		text: (f) => `${f.behind}-${f.lead}. Best of three now. We are fine.`,
	},
	{
		id: "st.series.against.home",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => !f.decided && f.series && f.trailing && !f.clinching,
		mood: "up",
		text: (f) => `${f.behind}-${f.lead} and I have seen worse turned around.`,
	},
	{
		id: "st.series.against.snark",
		tones: ["snark", "unhinged"],
		when: (f) => !f.decided && f.series && f.trailing,
		text: (f) =>
			`Down ${f.behind}-${f.lead}. At least the flights home are short.`,
	},
	{
		id: "st.series.against.fight",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => !f.decided && f.series && f.trailing,
		mood: "up",
		text: (f) =>
			`${f.behind}-${f.lead}. Series is not over until somebody wins four.`,
	},
	{
		id: "st.series.neutral",
		tones: ["snark", "wonk", "beat"],
		when: (f) =>
			!f.decided &&
			f.series &&
			f.stance === "neutral" &&
			f.lead - f.behind <= 1,
		text: (f) =>
			`${f.abbrev} up ${f.lead}-${f.behind} and this series has been better than anyone expected.`,
	},
	{
		id: "st.series.onesided",
		tones: ["snark", "wonk", "beat", "wire"],
		when: (f) => !f.decided && f.series && f.lead - f.behind >= 2,
		text: (f) =>
			`${f.lead}-${f.behind}. The ${f.rivalNick} have not been competitive in this series.`,
	},
	{
		id: "st.series.neutral.two",
		tones: ["wonk", "beat", "wire"],
		when: (f) => !f.decided && f.series && f.stance === "neutral",
		text: (f) =>
			`${f.abbrev} ${f.lead}, ${f.rivalAbbrev} ${f.behind} in the series.`,
	},
	{
		id: "st.series.neutral.three",
		tones: ["snark", "unhinged", "hype"],
		when: (f) => !f.decided && f.series && f.stance === "neutral",
		text: (f) =>
			`Whatever you think of the ${f.nick}, ${f.lead}-${f.behind} is ${f.lead}-${f.behind}.`,
	},
	{
		id: "st.series.watch",
		tones: ["wonk", "beat", "wire"],
		when: (f) => !f.decided && f.series && f.clinching,
		text: (f) => `Elimination game next for the ${f.rivalNick}.`,
	},

	// The race.
	{
		id: "st.race.wire",
		tones: ["wire", "beat", "wonk"],
		when: (f) => f.race,

		text: (f) =>
			`${f.team} at ${f.won}-${f.lost}, ${f.rival} at ${f.rivalWon}-${f.rivalLost}. Nothing between them.`,
	},
	{
		id: "st.race.wonk",
		tones: ["wonk", "beat"],
		when: (f) => f.race,

		text: (f) =>
			f.gap === 0
				? `Nothing between ${f.abbrev} and the ${f.rivalNick} in the table. Every night counts now.`
				: `${plural(f.gap, "game")} between ${f.abbrev} and the ${f.rivalNick}. Every night counts now.`,
	},
	{
		id: "st.race.mine",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => f.race && f.mine,

		mood: "up",
		text: (f) =>
			`${f.won}-${f.lost}. We control this. Nobody is catching us from here.`,
	},
	{
		id: "st.race.doom",
		tones: ["doom", "snark"],
		when: (f) => f.race,

		text: (f) => `We have watched the ${f.nick} lose this exact race before.`,
	},
	{
		id: "st.race.watch",
		tones: ["snark", "unhinged", "hype"],
		when: (f) => f.race && !f.mine,

		text: (f) =>
			`${f.abbrev} and the ${f.rivalNick}, fighting over the middle of the table.`,
	},

	// A SERIES THAT ENDED TONIGHT.
	//
	// There was nothing here at all: a decided series was dropped from the
	// event stream entirely, so the last night of a season read like a
	// Tuesday - a club that had just lost the Finals posting "On to the next",
	// a fan calling an elimination "another one", and not one account
	// mentioning the series. See playoffSeriesEvents.
	//
	// `lead` is the winner's game count and `behind` the loser's, so the score
	// is stated rather than implied, and a sweep gets its own word.
	{
		id: "st.done.wire",
		tones: ["wire", "beat", "wonk"],
		when: (f) => f.decided && !f.sweep,
		text: (f) => `${f.team} win the series ${f.lead}-${f.behind}.`,
	},
	{
		id: "st.done.sweep",
		tones: ["wire", "beat", "wonk"],
		when: (f) => f.decided && f.sweep,
		text: (f) => `${f.team} sweep it, ${f.lead}-0.`,
	},
	{
		id: "st.done.short",
		when: (f) => f.decided,
		text: (f) => `${f.nick} through. ${f.lead}-${f.behind}.`,
	},
	{
		id: "st.done.mine",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => f.decided && f.mine,
		mood: "up",
		text: (f) => `That is the series. ${f.lead}-${f.behind}. On we go.`,
	},
	{
		id: "st.done.mine.two",
		tones: ["hype", "unhinged"],
		when: (f) => f.decided && f.mine,
		mood: "up",
		text: (f) => `WE ARE THROUGH. ${f.nick} in ${f.lead + f.behind}.`,
	},
	{
		id: "st.done.mine.sweep",
		tones: ["hype", "unhinged", "corporate"],
		when: (f) => f.decided && f.mine && f.sweep,
		mood: "up",
		text: () => `Four straight. Nobody even got a game.`,
	},
	{
		id: "st.done.out",
		when: (f) => f.decided && f.trailing,
		mood: "down",
		text: (f) => `Season over. ${f.lead}-${f.behind} to the ${f.nick}.`,
	},
	{
		id: "st.done.out.doom",
		tones: ["doom", "snark"],
		when: (f) => f.decided && f.trailing,
		mood: "down",
		text: () => `That is the season. See everybody next year.`,
	},
	{
		id: "st.done.out.quiet",
		tones: ["beat", "wire", "corporate"],
		when: (f) => f.decided && f.trailing,
		mood: "down",
		text: (f) => `${f.rivalNick} are out, ${f.behind}-${f.lead}.`,
	},
	{
		id: "st.done.neutral",
		tones: ["snark", "wonk", "beat"],
		when: (f) => f.decided && f.stance === "neutral",
		text: (f) =>
			`${f.nick} advance. ${f.rivalNick} go home ${f.behind}-${f.lead}.`,
	},
	{
		id: "st.done.length",
		tones: ["beat", "wonk", "wire"],
		when: (f) => f.decided && f.behind >= 2,
		text: (f) => `${f.lead + f.behind} games. The ${f.nick} take it.`,
	},

	// THE COLUMNIST HAD ONE LINE. Measured over forty-five days the national
	// pundits were the least varied voice in the league - forty-four posts off
	// eighteen shapes - and the reason was here: a snark account looking at
	// somebody else's winning streak was eligible for exactly one template, so
	// it said "Cool. Great. Love it." sixteen times.
	//
	// These are the same frames every other voice already had covered, written
	// for the one that ranks everybody and declares eras over.
	{
		id: "st.hot.pundit",
		tones: ["snark"],
		when: (f) => f.hot && !f.mine,

		text: (f) =>
			`${f.streak} in a row for the ${f.nick}. I will start believing at ${f.streak + 3}.`,
	},
	{
		id: "st.hot.pundit.two",
		tones: ["snark"],
		when: (f) => f.hot && !f.mine,

		text: (f) =>
			`We are all supposed to act normal about the ${f.nick} winning ${f.streak} straight.`,
	},
	{
		id: "st.hot.pundit.three",
		tones: ["snark", "doom"],
		when: (f) => f.hot && !f.mine && f.won > f.lost,

		text: (f) => `${f.won}-${f.lost}. Wake me when they beat somebody good.`,
	},
	{
		id: "st.cold.pundit",
		tones: ["snark"],
		when: (f) => f.cold && !f.mine && f.streak >= 4,

		text: (f) =>
			`The ${f.nick} have lost ${f.streak}. At some point that is just who they are.`,
	},
	{
		id: "st.cold.pundit.two",
		tones: ["snark"],
		when: (f) => f.cold && !f.mine,

		text: (f) => `Whatever the ${f.nick} are, it is not a slow start any more.`,
	},
	{
		id: "st.first.pundit",
		tones: ["snark"],
		when: (f) => f.first && !f.mine,

		text: (f) => `${f.nick} in first. Enjoy the regular season, everybody.`,
	},
	{
		id: "st.worst.pundit",
		tones: ["snark"],
		when: (f) => f.worst && !f.mine,

		text: (f) =>
			`${f.won}-${f.lost}. Somebody has to be last and they are committed to it.`,
	},
	{
		id: "st.rank.pundit",
		tones: ["snark"],
		when: (f) => !f.mine && f.rank > 0 && !f.first && !f.worst,

		text: (f) =>
			`${f.nick} are ${nth(f.rank)} in the league and every one of you will tell me that is wrong.`,
	},
	{
		id: "st.gb.pundit",
		tones: ["snark"],
		when: (f) => !f.mine && f.gamesBack > 0 && f.gamesBack <= 3,

		text: (f) =>
			`The ${f.nick}, ${plural(f.gamesBack, "game")} off the top. Close enough to matter, far enough to hurt.`,
	},
];

// A FRANCHISE ON A NIGHT IT LOST. This used to be an empty bank, which meant
// the club account simply vanished from the feed on half of its own games.
// Real club accounts do post - they post four flat words and no emoji, which
// is what these are. Kept out of GAME_TEMPLATES so nothing celebratory can
// ever leak in.
const CORPORATE_LOSS_TEMPLATES: Template<GameFrame>[] = [
	{
		id: "corp.loss.plain",
		quiet: true,
		text: () => `Not our night. We go again.`,
	},
	{
		id: "corp.loss.close",
		quiet: true,
		when: (f) => f.nailbiter,
		text: () => `Came up just short. Thank you to everyone who was there.`,
	},
	{
		id: "corp.loss.final",
		quiet: true,
		text: (f) =>
			`Final from tonight: ${f.winnerAbbrev} ${f.winnerPts}, ${f.loserAbbrev} ${f.loserPts}.`,
	},
	{
		id: "corp.loss.big",
		quiet: true,
		when: (f) => f.blowout,
		text: () => `Nothing to say about that one. We will be better.`,
	},
	{
		id: "corp.loss.thanks",
		quiet: true,
		text: () => `Thank you for the support tonight. On to the next.`,
	},
	{
		id: "corp.loss.back",
		quiet: true,
		when: (f) => !f.blowout,
		text: () => `We will look at it and we will be back out there.`,
	},

	// SIX LINES DOES NOT COVER HALF A SEASON. A club loses about as often as it
	// wins, and measured over forty-five days three of these carried
	// forty-seven posts between them - "We will look at it and we will be back
	// out there" nineteen times. It is the loudest repetition left in the feed
	// and the easiest to hear, because a franchise posts in the same flat
	// register every time.
	//
	// So the bank is wider, and most of it is gated on what the game actually
	// was. A club that lost by thirty does not post the same four words as one
	// that lost at the buzzer, and a club on a six-game skid has stopped
	// pretending it is fine. Still flat, still no emoji: that is what the
	// quiet flag and this separate bank are for.
	{
		id: "corp.loss.score",
		quiet: true,
		text: (f) =>
			`${f.loserAbbrev} ${f.loserPts}, ${f.winnerAbbrev} ${f.winnerPts}. Final.`,
	},
	{
		id: "corp.loss.credit",
		quiet: true,
		text: (f) => `Credit to the ${f.winnerNick}. We will regroup.`,
	},
	{
		id: "corp.loss.away",
		quiet: true,
		when: (f) => f.blowout,
		text: () => `That one got away from us. We will own it.`,
	},
	{
		id: "corp.loss.ot",
		quiet: true,
		when: (f) => f.ot > 0,
		text: () =>
			`Overtime did not go our way. Thank you to everyone who stayed.`,
	},
	{
		id: "corp.loss.possession",
		quiet: true,
		when: (f) => f.nailbiter && f.ot === 0,
		text: (f) => `${plural(f.margin, "point")}. We will take the lessons.`,
	},
	{
		id: "corp.loss.working",
		quiet: true,
		when: (f) => f.skid !== undefined && f.skid >= 3,
		text: () => `We know. We are working.`,
	},
	{
		id: "corp.loss.hearyou",
		quiet: true,
		when: (f) => f.skid !== undefined && f.skid >= 5,
		text: () => `Not good enough. We hear you.`,
	},
	{
		id: "corp.loss.skid",
		quiet: true,
		when: (f) => f.skid !== undefined && f.skid >= 4,
		text: (f) => `${f.skid} in a row. We are not hiding from it.`,
	},
	{
		id: "corp.loss.film",
		quiet: true,
		text: () => `On to the film. Thank you for being with us.`,
	},
	{
		id: "corp.loss.done",
		quiet: true,
		text: () => `We did not get it done tonight.`,
	},
	{
		id: "corp.loss.next",
		quiet: true,
		text: () => `Final. We turn it around for the next one.`,
	},
	{
		id: "corp.loss.playoffs",
		quiet: true,
		when: (f) => f.playoffs,
		text: () => `We will be ready for the next one. Thank you for being loud.`,
	},
	{
		id: "corp.loss.halves",
		quiet: true,
		when: (f) => !f.blowout && !f.nailbiter,
		text: () => `Not the result we wanted. We keep going.`,
	},
	{
		id: "corp.loss.support",
		quiet: true,
		text: () => `Appreciate everyone who showed up tonight.`,
	},
	{
		id: "corp.loss.again",
		quiet: true,
		when: (f) => !f.playoffs,
		text: () => `We go again next time out.`,
	},

	// AND MOST OF IT SHOULD CARRY THE GAME. Widening this bank with flat
	// platitudes alone made it measurably WORSE: a line with no variable in it
	// is one sentence forever, and ten of those crowded out the ones that
	// named the score. A club account that tells you what happened is both
	// more real and more varied than one that says it keeps going.
	{
		id: "corp.loss.by",
		quiet: true,
		// Not after a one-point loss, which nobody calls a bad performance.
		when: (f) => f.margin >= 8,
		text: (f) => `${f.winnerNick} by ${f.margin}. We will be better than that.`,
	},
	{
		id: "corp.loss.held",
		quiet: true,
		when: (f) => f.loserPts < 95,
		text: (f) => `${f.loserPts} points will not win many games. We know it.`,
	},
	{
		id: "corp.loss.tonight",
		quiet: true,
		// No venue: which side was at home is not in the frame, and
		// "Tonight in IND" reads as the winner's building whether or not it
		// was.
		text: (f) =>
			`Tonight: ${f.winnerAbbrev} ${f.winnerPts}, ${f.loserAbbrev} ${f.loserPts}. On to the next.`,
	},
	{
		id: "corp.loss.wantback",
		quiet: true,
		when: (f) => f.margin > 0 && f.margin <= 10,
		text: (f) => `${plural(f.margin, "point")}. We would like that one back.`,
	},
	{
		id: "corp.loss.record",
		quiet: true,
		when: (f) => f.skid !== undefined && f.skid >= 2,
		text: (f) =>
			`${f.winnerNick} ${f.winnerPts}, ${f.loserNick} ${f.loserPts}. ${f.skid} straight now.`,
	},
];

// THE LAST NIGHT OF A SEASON, which is not a loss like the others.
//
// Every line in the bank above looks forward, because almost every defeat has
// a next game - and on the night a club is knocked out there is no next game
// to look to. It was answering its own elimination with "We are back at it
// tomorrow" and "On to the next."
//
// A SEPARATE BANK rather than a guard on each line, for the same reason the
// loss bank is separate from the win bank: twenty lines cannot be audited by
// eye, the first attempt at exactly that missed "Not our night. Back at it
// tomorrow", and a line added later would miss it again.
const CORPORATE_ELIMINATED_TEMPLATES: Template<GameFrame>[] = [
	{
		id: "corp.out.season",
		quiet: true,
		text: () => `That is our season. Thank you for all of it.`,
	},
	{
		id: "corp.out.proud",
		quiet: true,
		text: () => `Proud of this group. Thank you to everyone who followed it.`,
	},
	{
		id: "corp.out.score",
		quiet: true,
		text: (f) =>
			`${f.winnerAbbrev} ${f.winnerPts}, ${f.loserAbbrev} ${f.loserPts}. Our season ends here.`,
	},
	{
		id: "corp.out.credit",
		quiet: true,
		text: (f) => `Congratulations to the ${f.winnerNick}.`,
	},
	{
		id: "corp.out.thanks",
		quiet: true,
		text: () => `To everyone who was with us all year: thank you.`,
	},
	{
		id: "corp.out.short",
		quiet: true,
		text: () => `We came up short. That one is on us.`,
	},
	{
		id: "corp.out.swept",
		quiet: true,
		text: (f) => `${f.winnerNick} were the better team. Nothing else to say.`,
	},
];

const bankFor = (frame: Frame): Template<any>[] => {
	if (frame.kind === "game") {
		// A franchise's own account does not announce its own defeat the way
		// it announces a win. The first sample day had the Heat posting their
		// own 130-99 loss with a crying emoji, which no club account has ever
		// done; it gets a flat, emoji-free bank of its own instead.
		if (frame.stance === "against" && frame.corporate) {
			// A club knocked out of the playoffs has no next game, and every
			// line in the ordinary loss bank assumes one.
			return frame.elimination
				? CORPORATE_ELIMINATED_TEMPLATES
				: CORPORATE_LOSS_TEMPLATES;
		}
		// REPLACES rather than extends. Concatenating let a player draw a beat
		// writer's line about a game he had just played in, which reads as
		// somebody narrating their own night from the press box.
		return frame.insider ? INSIDER_GAME_TEMPLATES : GAME_TEMPLATES;
	}
	if (frame.kind === "performance") {
		if (frame.cold) {
			// Nobody narrates their own brick, and a teammate does not pile on
			// in public: a cold night belongs to the outside voices only.
			return frame.viewer === "other" ? COLD_PERFORMANCE_TEMPLATES : [];
		}
		if (frame.viewer === "self") {
			return SELF_TEMPLATES;
		}
		if (frame.viewer === "teammate") {
			return TEAMMATE_TEMPLATES;
		}
		return PERFORMANCE_TEMPLATES;
	}
	if (frame.kind === "standings") {
		return STANDINGS_TEMPLATES;
	}
	if (frame.aboutMe) {
		return SELF_SUMMARY_TEMPLATES;
	}
	if (frame.player) {
		return PLAYER_SUMMARY_TEMPLATES;
	}
	return SUMMARY_TEMPLATES;
};

// Whether the event reads as good news from this account's seat, for emoji
// choice. Undefined for a neutral observer, who gets neither.
const positivity = (frame: Frame): boolean | undefined => {
	if (frame.stance === "neutral") {
		return undefined;
	}
	return frame.stance === "for";
};

// What a writer hands back: the finished line, and the line BEFORE voice had
// its way with it. Memory works on both. Two posts with the same core and
// different sign-offs are still the same post to a reader, so "have I said
// this already" has to be asked of the core as well as of the text.
export type WrittenPost = {
	text: string;
	core: string;
	templateId: string;
};

// Whether the caller has already used this line. Called with the core and
// the decorated text separately so it can refuse either.
export type AvoidFn = (core: string, text: string) => boolean;

const CASUAL_TONES = new Set<SocialTone>(["hype", "doom", "unhinged", "snark"]);

// "the Boston Celtics" becomes "the Celtics" about half the time in the casual
// voices, which is both how people talk and a free doubling of every game
// line. Numbers are untouched, so the checker is indifferent.
const casualNames = (core: string, frame: GameFrame): string =>
	core
		.replaceAll(frame.winner, frame.winnerNick)
		.replaceAll(frame.loser, frame.loserNick);

// How many times to re-decorate one core before giving up on the template.
// Openers and closers are drawn fresh each time, so a core that has been said
// with one sign-off can come back with another - but only if the CORE itself
// is still fresh, which is the caller's call.
const DECORATION_TRIES = 3;

// Walk the eligible templates in the pool's rotation order and return the
// first finished line the caller will accept. The ledger already stops a
// template repeating within a batch; `avoid` is the caller's stronger claim -
// that this line has already been said, today or recently, whoever said it
// and whichever template produced it.
const writeFirstAcceptable = ({
	eligible,
	frame,
	account,
	pool,
	rng,
	ledgerKey,
	avoid,
	staleTemplates,
	preferSpecific,
}: {
	eligible: Template<any>[];
	frame: Frame | ReplyFrame;
	account: ResolvedSocialAccount;
	pool: PhrasePool;
	rng: () => number;
	ledgerKey: string;
	avoid: AvoidFn | undefined;
	staleTemplates: ReadonlySet<string> | undefined;
	// Replies only. See the note in the loop.
	preferSpecific?: boolean;
}): WrittenPost | undefined => {
	// SHAPE MEMORY. Refusing a repeated sentence is not enough on its own: an
	// account that answered every series with "Down 1-3 to the Curses.
	// Wonderful." and then "Down 0-3 to the Curses. Wonderful." said two
	// different sentences and the same thing. So templates this account
	// reached for recently go to the back of the queue - deprioritised rather
	// than forbidden, because a thin bank must still be able to speak.
	const freshIds = new Set(
		eligible
			.filter(
				(template) =>
					staleTemplates === undefined || !staleTemplates.has(template.id),
			)
			.map((template) => template.id),
	);
	const remaining = [...eligible];
	const { tone } = account.personality;
	const positive =
		"kind" in frame
			? positivity(frame as Frame)
			: positivity((frame as ReplyFrame).subject);
	const subject =
		"kind" in frame ? (frame as Frame) : (frame as ReplyFrame).subject;
	const onTopic = subject.stance !== "neutral";

	while (remaining.length > 0) {
		// Draw from the templates this account has NOT reached for lately
		// while any are left, and fall back to the rest only once they run
		// out, so a thin bank can still speak.
		// SOMETHING TO SAY BEATS SOMETHING TO FILL. A reply that quotes the
		// rebounds is better than one that would fit under any post ever
		// written, so while any of those are left they are the only candidates.
		// The day's duplicate check does the rest: once the first account has
		// used the good line about the margin, the second is refused it and
		// falls through here again - so a thread reads concrete at the top and
		// conversational underneath, which is the shape a real one has.
		//
		// Posts are not filtered this way. Their banks are already written off
		// the frame, and preferring within them would narrow voices that are
		// meant to differ.
		// Between two accounts with history, pushing back IS the thing to say:
		// a feud that answers with a fact about the rebounds is not one.
		const feuding = "heat" in frame && (frame as ReplyFrame).heat >= 0.5;
		const preferred = (t: Template<any>) =>
			t.specific === true || (feuding && t.push === true);
		const pool0 = preferSpecific
			? remaining.some(preferred)
				? remaining.filter(preferred)
				: remaining
			: remaining;
		const unused = pool0.filter((template) => freshIds.has(template.id));
		const candidates = unused.length > 0 ? unused : pool0;
		const ids = candidates.map((template) => template.id);
		const chosenId = pool.takeUnclaimed(rng, ids, ledgerKey);
		const chosen =
			candidates.find((template) => template.id === chosenId) ?? candidates[0]!;
		remaining.splice(remaining.indexOf(chosen), 1);

		// The line as the template wrote it, BEFORE nicknames. This is what
		// memory and the day's duplicate check compare on: "14 straight for
		// the Cleveland Curses" and "14 straight for the Curses" are the same
		// post, and letting the nickname pass judged them as different.
		const core = fixOnes(chosen.text(frame as any));
		let spoken = core;
		if (
			"kind" in frame &&
			frame.kind === "game" &&
			CASUAL_TONES.has(tone) &&
			rng() < 0.55
		) {
			spoken = casualNames(core, frame);
		}

		for (let attempt = 0; attempt < DECORATION_TRIES; attempt++) {
			const text = applyVoice({
				text: spoken,
				personality: account.personality,
				quirks: account.quirks,
				pool,
				rng,
				positive: chosen.mood === undefined ? positive : chosen.mood === "up",
				quiet: chosen.quiet === true,
				onTopic,
			});
			if (avoid === undefined || !avoid(core, text)) {
				return { text, core, templateId: chosen.id };
			}
		}
	}

	// Every line this account could say has already been said. Say nothing
	// rather than say it twice - a quiet account reads better than a
	// duplicated one.
	return undefined;
};

export const writePostDetailed = ({
	account,
	event,
	pool,
	rng,
	avoid,
	staleTemplates,
}: {
	account: ResolvedSocialAccount;
	event: SocialEvent;
	pool: PhrasePool;
	rng: () => number;
	avoid?: AvoidFn;
	// Template ids this account used recently.
	staleTemplates?: ReadonlySet<string>;
}): WrittenPost | undefined => {
	const frame = frameFor(account, event);
	if (!frame) {
		return undefined;
	}

	const { tone } = account.personality;
	const eligible = bankFor(frame).filter(
		(template) =>
			(template.tones === undefined || template.tones.includes(tone)) &&
			(template.when === undefined || template.when(frame)),
	);
	if (eligible.length === 0) {
		return undefined;
	}

	// Claimed by ID rather than by index, so one line cannot appear twice in a
	// night even though the eligible set differs from post to post - which it
	// always does, because `when` depends on the event.
	return writeFirstAcceptable({
		eligible,
		frame,
		account,
		pool,
		rng,
		ledgerKey: `tmpl:${frame.kind}`,
		avoid,
		staleTemplates,
	});
};

export const writePost = (
	args: Parameters<typeof writePostDetailed>[0],
): string | undefined => writePostDetailed(args)?.text;

// ---------------------------------------------------------------- CHECKING
//
// Read the finished post back and prove every number in it came from the
// event. This is the guarantee that makes the accuracy dial safe to expose:
// however unreliable an account's OPINIONS are, its numbers are the league's.
//
// The recap engine has the same idea and it earned its keep there, catching a
// generator that quoted a quarter score as a final.

export type PostViolation = { kind: string; detail: string };

export const verifyPostNumbers = (
	text: string,
	facts: SocialEvent["facts"],
): PostViolation[] => {
	const allowed = new Set<string>();
	for (const value of Object.values(facts)) {
		if (typeof value === "number") {
			allowed.add(String(value));
			// A negative fact prints without its sign inside a sentence ("down
			// 14"), and the scan reads digits only - so the magnitude has to be
			// allowed too or every such post fails its own check.
			allowed.add(String(Math.abs(value)));
		} else if (typeof value === "string") {
			for (const found of value.matchAll(/\d+(?:\.\d+)?/g)) {
				allowed.add(found[0]);
			}
		}
	}

	const violations: PostViolation[] = [];
	for (const found of text.matchAll(/\d+(?:\.\d+)?/g)) {
		const literal = found[0]!;
		if (allowed.has(literal)) {
			continue;
		}
		// A percent sign after a number means it was a rate, and rates are
		// rounded for display; allow a stated true-shooting figure to differ in
		// its last place from the stored one rather than failing the post.
		const idx = found.index! + literal.length;
		if (text[idx] === "%") {
			const asNumber = Number(literal);
			if (
				[...allowed].some(
					(candidate) => Math.abs(Number(candidate) - asNumber) < 0.5,
				)
			) {
				continue;
			}
		}
		violations.push({
			kind: "unsourced-number",
			detail: `"${literal}" is not in this event's facts`,
		});
	}
	return violations;
};

// ---------------------------------------------------------------- RECEIPTS
//
// The feed's characters spend all season promising memory - "screenshotting
// this for April" - and a receipt is the day a promise comes due: the moment
// a team's story flips, somebody digs up what the other side said during the
// old run and quotes it. The finding is done by the feed (it re-derives what
// was actually posted); these are only the words on top of the quote.
//
// Two registers. The cross-quote is a fan dunking on the rival mood account
// of his own fanbase; the self-quote is the rarer, better joke - the account
// quoting its own bad take.

const RECEIPT_RISEN = [
	"this you?",
	"found this in my saved folder. four straight, by the way",
	"aged like milk 😭",
	"the receipts never expire",
	"and what do we say to the class now",
	"pinning this to the top of the win streak",
];

const RECEIPT_FALLEN = [
	"we tried to tell you",
	"this aged well",
	"revisiting this, as promised",
	"four straight losses later. reading it again",
	"kept this one warm all month",
	"no caption needed",
];

const RECEIPT_SELF_RISEN = [
	"fine. i was wrong. once",
	"i regret nothing. we are still doomed, just later",
	"leaving this up so you know i suffer honestly",
];

const RECEIPT_SELF_FALLEN = [
	"in my defense, i believed it",
	"leaving this up. accountability",
	"do not screenshot this. it is already too late",
];

export const receiptText = (opts: {
	kind: "risen" | "fallen";
	self: boolean;
	rng: () => number;
	pick: <T>(rng: () => number, arr: T[], poolId?: string) => T;
}): string => {
	const pool = opts.self
		? opts.kind === "risen"
			? RECEIPT_SELF_RISEN
			: RECEIPT_SELF_FALLEN
		: opts.kind === "risen"
			? RECEIPT_RISEN
			: RECEIPT_FALLEN;
	return opts.pick(opts.rng, pool, `receipt:${opts.kind}:${opts.self}`);
};

// What the quoted account says back. He never concedes gracefully.
const RECEIPT_REPLY_RISEN = [
	"i stand by it",
	"check back in twenty games",
	"small sample. wake me at the end of the season",
	"blocked and reported",
];

const RECEIPT_REPLY_FALLEN = [
	"delete this",
	"we will be back",
	"i said what i said",
	"unfollowing",
];

export const receiptReplyText = (opts: {
	kind: "risen" | "fallen";
	rng: () => number;
	pick: <T>(rng: () => number, arr: T[], poolId?: string) => T;
}): string =>
	opts.pick(
		opts.rng,
		opts.kind === "risen" ? RECEIPT_REPLY_RISEN : RECEIPT_REPLY_FALLEN,
		`receiptReply:${opts.kind}`,
	);

// THE PLAYER'S RECEIPT. Same promise, personal edition: an account wrote a
// player off after a brick-laying night, the player just dropped forty, and
// somebody digs the post back up. Best case the player quotes it himself,
// which is the internet's favorite genre; otherwise his team's homer does
// the honors. The only numeral allowed is tonight's points, which the
// caller reads straight off the box score event.

const PLAYER_RECEIPT_SELF = [
	"that you?",
	"kept this one in my drafts",
	"read it back slowly",
	"saw this after the game. anyway",
	"no notes. just leaving this here",
	"appreciate the motivation",
	"had this saved since the day you posted it",
	"say it again but louder",
];

const PLAYER_RECEIPT_FAN = [
	"never forget they posted this",
	"the disrespect was archived, don't worry",
	"exhibit A, from earlier this season",
	"they always know, right up until he reminds them",
	"this stays pinned",
	"quote tweeting from the mountaintop",
	"he saw this. i promise you he saw this",
];

export const playerReceiptText = (opts: {
	self: boolean;
	pts: number;
	rng: () => number;
	pick: <T>(rng: () => number, arr: T[], poolId?: string) => T;
}): string => {
	const base = opts.pick(
		opts.rng,
		opts.self ? PLAYER_RECEIPT_SELF : PLAYER_RECEIPT_FAN,
		`preceipt:${opts.self}`,
	);
	// About half the time the night's number does the talking.
	return opts.rng() < 0.5 ? `${opts.pts} tonight. ${base}` : base;
};

// The doubter never concedes either.
const PLAYER_RECEIPT_REPLY = [
	"one game",
	"still not efficient",
	"i said what i said",
	"do it in the playoffs",
	"even a broken clock",
];

export const playerReceiptReplyText = (opts: {
	rng: () => number;
	pick: <T>(rng: () => number, arr: T[], poolId?: string) => T;
}): string => opts.pick(opts.rng, PLAYER_RECEIPT_REPLY, "preceiptReply");
