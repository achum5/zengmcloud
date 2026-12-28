// THE RECAP ENGINE'S VOCABULARY.
//
// Everything the sentence builders share: the seeded rng, the phrasing memory
// behind pick(), the verb ledger, and the small text helpers - articles,
// ordinals, plurals, possessives, injury names, the stat line, the team
// labels. Lives apart from getAutoRecap.ts so the beats that read the season
// around a game (recapBeats.ts) speak in the same voice without importing the
// engine that assembles them.

import type { RecapPlayer, RecapTeam } from "./getDayGamesForRecap.ts";

export const rngFromSeed = (seed: number): (() => number) => {
	let a = seed >>> 0;
	return () => {
		a += 0x6d2b79f5;
		let t = a;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
};

// Phrasing memory, so a night of recaps doesn't say the same thing over and
// over. Every game seeds its own rng from its gid, which makes each game
// reproducible but leaves the choices independent - across fourteen games that
// reliably produced "the Bucks routed the Suns, the Hornets routed the Pacers,
// the Nets routed the Heat" and five straight "got past"es.
//
// So pick() remembers what a batch has already used from each pool and prefers
// something else until the pool is exhausted. Keyed by the pool itself, so
// unrelated pools never interfere, and reset per day by beginRecapBatch. A
// single game generated on its own (the box score page) just starts empty,
// which is the right behavior there.
const phraseMemory = new Map<string, Set<string>>();

// Outside a batch, one game is one batch. That keeps a single recap
// reproducible - generating the same game twice has to give the same text - so
// the memory only spans calls when something explicitly opens a batch.
let inBatch = false;

export const beginRecapBatch = () => {
	phraseMemory.clear();
	inBatch = true;
};

export const endRecapBatch = () => {
	inBatch = false;
	phraseMemory.clear();
};

export const isInBatch = () => inBatch;

export const clearPhraseMemory = () => {
	phraseMemory.clear();
};

// A pool's identity is its SHAPE, not its rendered text. Keying on the finished
// string means a pool that interpolates a name or a number is a different key
// in every game, so the rotation never engages for it. Blanking the variable
// parts makes the key the template the author actually wrote.
//
// This is a backstop, not the main mechanism: pools whose OPTIONS differ in
// shape game to game (one game's star has a double-double and the next one's
// doesn't, so the phrase is "# points and # rebounds" here and "#" there) still
// split into variants, and those need an explicit `poolId` to share one
// rotation. The headline pools carry ids for exactly that reason. Measured on a
// twelve-game slate this normalization changes nothing by itself - the ids do
// the work - but it makes `pick`'s contract hold for every pool added later
// without anyone having to remember the id.
const poolKey = (arr: unknown[]): string =>
	arr
		.map((option) =>
			String(option)
				// Proper nouns - team nicknames, player names - matched as runs so
				// "Trail Blazers" is one placeholder rather than two.
				.replaceAll(/\b[A-Z][\w'.\u2019-]*(?:\s+[A-Z][\w'.\u2019-]*)*/g, "~")
				.replaceAll(/\d+(?:\.\d+)?/g, "#")
				.replaceAll(/\s+/g, " ")
				.trim(),
		)
		.join("\u0000");

export const pick = <T>(rng: () => number, arr: T[], poolId?: string): T => {
	if (arr.length <= 1) {
		return arr[0]!;
	}

	const key = poolId ?? poolKey(arr);
	let used = phraseMemory.get(key);
	if (!used) {
		used = new Set<string>();
		phraseMemory.set(key, used);
	}

	// Remembered by INDEX, so an interpolated pool rotates through its shapes
	// even though the rendered text differs every time.
	let fresh = arr.map((_, i) => i).filter((i) => !used!.has(String(i)));
	if (fresh.length === 0) {
		// Everything has been used once; start the rotation over rather than
		// refusing to say anything.
		used.clear();
		fresh = arr.map((_, i) => i);
	}

	const chosenIdx = fresh[Math.floor(rng() * fresh.length)]!;
	used.add(String(chosenIdx));
	return arr[chosenIdx]!;
};

// pick() for a pool whose MEMBERS change from game to game. pick remembers by
// index, which means nothing when one game offers shapes [a, b, d] and the
// next [b, c]: the rotation never engages and a night printed "The Suns also
// got 16 points from X and 13 points from Y" three times. This remembers by
// each option's own key, so a shape used once tonight waits its turn whatever
// else is on offer beside it.
export const pickKeyed = <T>(
	rng: () => number,
	options: { key: string; value: T }[],
	poolId: string,
): T => {
	if (options.length <= 1) {
		return options[0]!.value;
	}
	const id = `keyed|${poolId}`;
	let used = phraseMemory.get(id);
	if (!used) {
		used = new Set<string>();
		phraseMemory.set(id, used);
	}
	let fresh = options.filter((o) => !used!.has(o.key));
	if (fresh.length === 0) {
		for (const o of options) {
			used.delete(o.key);
		}
		fresh = options;
	}
	const chosen = fresh[Math.floor(rng() * fresh.length)]!;
	used.add(chosen.key);
	return chosen.value;
};

// The day wrap says the same KINDS of things every night - the standings
// frame, the skid line, tomorrow's schedule - and pick()'s memory resets
// nightly, so consecutive evenings kept drawing the same variant ("cling to
// the top of the West" three days running, at 50/50 odds per night for a
// two-option pool). These pools anchor their rotation to the CALENDAR
// instead: day n starts one variant past day n-1's, and the in-night memory
// still applies when a pool renders twice in one wrap (a two-conference
// standings line). No stored state - regenerating the same day gives the
// same text.
export const pickByDay = <T>(
	day: number | undefined,
	rng: () => number,
	arr: T[],
	poolId: string,
): T => {
	if (arr.length <= 1) {
		return arr[0]!;
	}
	if (day === undefined) {
		return pick(rng, arr, poolId);
	}
	const key = `byday|${poolId}`;
	let used = phraseMemory.get(key);
	if (!used) {
		used = new Set<string>();
		phraseMemory.set(key, used);
	}
	for (let k = 0; k < arr.length; k++) {
		const idx = (day + k) % arr.length;
		if (!used.has(String(idx))) {
			used.add(String(idx));
			return arr[idx]!;
		}
	}
	used.clear();
	const idx = day % arr.length;
	used.add(String(idx));
	return arr[idx]!;
};

// Fisher-Yates using the seeded rng, so ordering is deterministic per game.
export const shuffle = <T>(rng: () => number, arr: T[]): T[] => {
	const out = [...arr];
	for (let i = out.length - 1; i > 0; i--) {
		const j = Math.floor(rng() * (i + 1));
		[out[i], out[j]] = [out[j]!, out[i]!];
	}
	return out;
};

export const naturalList = (items: string[]): string => {
	if (items.length === 0) {
		return "";
	}
	if (items.length === 1) {
		return items[0]!;
	}
	if (items.length === 2) {
		return `${items[0]} and ${items[1]}`;
	}
	// Wire style: no comma before the last "and" ("22 points, 10 rebounds and
	// 6 assists"), unless the item before it has an "and" of its own and the
	// list would run together without one.
	const head = items.slice(0, -1);
	const serial = / and /.test(head.at(-1)!) ? "," : "";
	return `${head.join(", ")}${serial} and ${items.at(-1)}`;
};

export const stripHtml = (s: string): string =>
	s
		.replace(/<[^>]*>/g, "")
		.replace(/\s+/g, " ")
		.trim();

export const cap = (s: string): string =>
	s ? s.charAt(0).toUpperCase() + s.slice(1) : s;

const ORDINALS = [
	"",
	"first",
	"second",
	"third",
	"fourth",
	"fifth",
	"sixth",
	"seventh",
	"eighth",
	"ninth",
];

// Past the words, the suffix the number takes: "22nd", not "22th" - "It
// was a 22th straight game out" made it into a Finals recap.
export const ordinal = (n: number): string => {
	const word = ORDINALS[n];
	if (word !== undefined) {
		return word;
	}
	const teen = n % 100 >= 11 && n % 100 <= 13;
	const suffix = teen
		? "th"
		: n % 10 === 1
			? "st"
			: n % 10 === 2
				? "nd"
				: n % 10 === 3
					? "rd"
					: "th";
	return `${n}${suffix}`;
};

// A seed as the wire writes it before a name: "the top-seeded Nuggets",
// "the eighth-seeded Thunder".
export const seeded = (n: number): string =>
	n === 1 ? "top-seeded" : `${ordinal(n)}-seeded`;

// A figure with its article, by how it is read aloud: "an 85-80 win", "a
// 115-93 win", "an 11-point lead".
export const aFigure = (s: string): string =>
	/^(?:8|1[18]\b)/.test(s) ? `an ${s}` : `a ${s}`;

// THE LAST WORD ON "A" AND "AN". A template writes "a" before whatever
// number the game hands it, and three dozen of them do: "a 18-2 run", "a
// 81-point edge", "a 85-80 win". Each is fixed where it is seen, and this
// pass over the finished text catches the rest - every figure said with an
// "eight" first, and 11 and 18 standing alone.
export const fixArticles = (text: string): string =>
	text.replaceAll(/\b([Aa]) (?=8|1[18](?:\b|th\b)|eight|eleven)/g, "$1n ");

// An ordinal with its article: "an eighth", "an 18th", "a 22nd".
export const aOrdinal = (n: number): string => {
	const o = ordinal(n);
	return /^(?:[aeiou]|8|18th|11th)/.test(o) ? `an ${o}` : `a ${o}`;
};

export const plural = (n: number, word: string): string => {
	if (n === 1) {
		return `${n} ${word}`;
	}
	// "5 passs" made it into a real recap. A sibilant ending takes -es.
	const suffix = /(?:s|sh|ch|x|z)$/.test(word) ? "es" : "s";
	return `${n} ${word}${suffix}`;
};

// "a 12-point hole" but "an 18-point hole" - the article follows the number's
// SOUND. For the margins/deficits recaps deal in (single digits through the
// 60s), the vowel-initial numbers are 8, 11, and 18.
// Sentence-initial numbers read badly as digits ("4 of the 14 games...").
const NUM_WORDS = [
	"zero",
	"one",
	"two",
	"three",
	"four",
	"five",
	"six",
	"seven",
	"eight",
	"nine",
	"ten",
	"eleven",
	"twelve",
];

// Wire style: one through nine in words, 10 and up in figures ("seven
// straight", "11 home losses in 13"). The mix the old list wrote - "eleven
// home losses in 13" - is the kind of thing a copy desk marks every time.
export const numWord = (n: number): string =>
	n >= 0 && n <= 9 ? NUM_WORDS[n]! : String(n);

// A number that opens a sentence, which is always spelled where it can be:
// "Eleven players reached double figures", never "11 players...".
export const spelledNum = (n: number): string => NUM_WORDS[n] ?? String(n);

// How many overtimes, as a headline says it: "outlast the Kings in double
// overtime", never "in overtime" over a game that needed two.
export const otPhrase = (n: number): string =>
	n <= 1
		? "overtime"
		: n === 2
			? "double overtime"
			: n === 3
				? "triple overtime"
				: `${numWord(n)} overtimes`;

// Every number said with an "eight" first takes "an" - 8, 80-89, 800s - and
// so do 11 and 18: "an 81-point edge", not "a 81-point edge".
export const aNum = (n: number): string =>
	String(n).startsWith("8") || n === 11 || n === 18 ? `an ${n}` : `a ${n}`;

// A count as prose writes it inside a compound, with its article: "a
// six-game losing streak", "an eight-game", "a 14-game".
export const aNumWord = (n: number): string =>
	n >= 0 && n <= 9 ? aWord(numWord(n)) : aNum(n);

// "a sprained ankle" but "an Achilles injury".
export const aWord = (s: string): string =>
	/^[aeiou]/i.test(s) ? `an ${s}` : `a ${s}`;

// Injury types come capitalized ("Sprained Ankle"); prose wants "sprained
// ankle" - but acronyms keep their caps ("Torn ACL" -> "torn ACL").
export const lowerInjury = (type: string): string =>
	type
		.split(" ")
		.map((w) => (w.length >= 2 && w === w.toUpperCase() ? w : w.toLowerCase()))
		.join(" ")
		// A man's name: "Achilles tendinitis", never "achilles".
		.replaceAll(/\bachilles\b/g, "Achilles");

// "a sprained ankle", but "plantar fasciitis" and "back spasms" take no article
// at all - "went down with a plantar fasciitis" is the kind of line that gives
// the whole thing away. Conditions ending in -itis are uncountable, and a
// plural name is already plural.
export const injuryPhrase = (type: string): string => {
	const lower = lowerInjury(type);
	// A BARE PARTICIPLE IS NOT A THING YOU CAN HAVE. Injury types are normally
	// noun phrases ("Sprained Ankle"), but a league can carry a type that is only
	// an adjective - the generic "Injured" that arrives with some imported
	// rosters is the one seen in the wild, and it produced "sat out with an
	// injured", which is the sort of line that gives the whole generator away.
	// One word ending in -ed describes the player, not the injury, so name the
	// injury instead. Nothing is lost: "Injured" never said more than that.
	if (!lower.includes(" ") && lower.endsWith("ed")) {
		return "an injury";
	}
	// "ss" is singular ("abscess"), and so is "us" ("torn meniscus"); both
	// still take an article.
	// And a few singular muscles and tendons end in s too: "Sore achilles
	// kept Anthony Lowry out" wanted "A sore Achilles".
	if (
		lower.endsWith("itis") ||
		(lower.endsWith("s") &&
			!lower.endsWith("ss") &&
			!lower.endsWith("us") &&
			!/(?:Achilles|quadriceps|biceps|triceps)$/.test(lower))
	) {
		return lower;
	}
	return aWord(lower);
};

export const gbText = (gb: number): string =>
	gb === 0.5 ? "half a game" : `${gb} game${gb === 1 ? "" : "s"}`;

// The five double-double-eligible stats; a category counts only at 10+.
export const doubleCategories = (p: RecapPlayer): string[] => {
	const cats: [string, number][] = [
		["points", p.pts],
		["rebounds", p.reb],
		["assists", p.ast],
		["steals", p.stl],
		["blocks", p.blk],
	];
	return cats.filter(([, v]) => (v ?? 0) >= 10).map(([k]) => k);
};

export const doubleWord = (count: number): string | undefined => {
	if (count >= 5) {
		return "quintuple-double";
	}
	if (count === 4) {
		return "quadruple-double";
	}
	if (count === 3) {
		return "triple-double";
	}
	if (count === 2) {
		return "double-double";
	}
	return undefined;
};

// The winner's supporting cast: everyone but the story player, best first.
// ONE VOCABULARY FOR "SCORED N", shared by every sentence that says it.
//
// These lists used to be written out separately at each site and three of them
// overlapped, so a single recap could read "Al Horford was good for 18 points"
// in one paragraph and "Keith Bogans was good for 18 points in defeat" two
// sentences later. `pick` rotates WITHIN a pool and cannot see across two of
// them, so the only way one rotation covers all three is for all three to BE
// one pool - hence the shared id as well as the shared array.
export const SCORED_VERBS = [
	// Ways a writer says it. "Kicked in", "was good for", "supplied", "came
	// up with" and "delivered" were synonyms for their own sake, and a page
	// of recaps reads as a thesaurus once they start turning up; a slate
	// still needs a dozen or so so the same frame is not printed three times
	// a night. The ledger keeps any one word to once a recap.
	"added",
	"chipped in",
	"contributed",
	"tacked on",
	"pitched in with",
	// "finished with" is deliberately NOT here, and not in leadVerb either. The
	// team-total lines ("They finished with 28 assists"), the foul-out line and
	// the star's shooting line ("finished 7-of-15") all use it, and `pick` cannot
	// see across builders - so leaving it in produced "finished 7-of-15...
	// finished with 28 assists... Role One finished with 16 points" in one
	// recap. Taking it out of SCORED_VERBS alone was not enough: leadVerb still
	// held it, and "Marbury finished with 18 points and 12 assists. They finished
	// with 28 assists." came straight back. The word belongs to those builders
	// and to no pool.
	"had",
	// Not "put up": the lead sentence's verb more often than any other,
	// and in both pools it was in a third of all recaps.
	"posted",
	"went for",
	"turned in",
	"provided",
	"threw in",
] as const;

// Scoring verbs already spent in the recap being written, BY WORD.
//
// pick() rotates within one pool and cannot see another. The lead sentence
// (leadVerb) and the supporting-cast sentences (scoredVerb) draw from different
// pools that share words - "put up", "posted", "had" - so one recap could open
// "Marbury put up 18 points and 12 assists" and close "Role One put up 16
// points", and which seeds did that was pure luck. The old fix pulled one
// overlapping word ("finished with") out of one list, which moved the collision
// rather than removing it: a headline change elsewhere in this file was enough
// to surface it again at a different gid.
//
// Recording the WORD is what makes it impossible, whatever the pools hold and
// however the rng lands. Reset per recap by resetVerbLedger.
const usedVerbs = new Set<string>();

export const resetVerbLedger = () => {
	usedVerbs.clear();
};

// Draw from a pool, stepping past anything this recap has already said. pick()
// walks a pool by index before repeating, so at most pool.length draws sees
// every option; if they are all spent (a recap with more scoring sentences than
// the pool has verbs) the last one stands rather than saying nothing.
export const takeVerb = (
	rng: () => number,
	pool: readonly string[],
	poolId?: string,
): string => {
	let verb = pick(rng, [...pool], poolId);
	for (let i = 0; i < pool.length && usedVerbs.has(verb); i++) {
		verb = pick(rng, [...pool], poolId);
	}
	usedVerbs.add(verb);
	return verb;
};

// Whether a recap has not yet spent a verb: for a builder that writes its
// own sentence and wants a word nobody above it used.
export const verbFree = (verb: string): boolean => !usedVerbs.has(verb);

// A verb written into a sentence directly rather than drawn from a pool. Says
// so, so a later draw does not pick the same word.
export const claimVerb = (verb: string): string => {
	usedVerbs.add(verb);
	return verb;
};

// Every scoring verb any builder can put in a sentence. Several pools hold
// whole SENTENCES with one of these baked in, and pick() rotates inside one
// pool while blind to the rest - so a recap read "Evan Green finished with 21
// points and 9 rebounds for the Clippers... The Pacers finished with 11
// blocks... Foul trouble cost Cade Green, who finished with 17 points in 24
// minutes." Three pools, three independent draws, one word, three times on a
// page. Each of those pools already carried alternatives that avoid it; they
// just had no way to know it was spent.
const LEDGER_VERBS = [
	...SCORED_VERBS,
	// No longer drawn for a supporting line, but still baked into whole
	// sentences elsewhere: the ledger must go on seeing them.
	"kicked in",
	"was good for",
	"supplied",
	"came up with",
	"delivered",
	"finished with",
	"totaled",
	"recorded",
	"collected",
	"scored",
	"poured in",
	"erupted for",
	"exploded for",
	"piled up",
	"racked up",
];

// pick() over a pool of whole sentences, stepping past any option that repeats
// a verb this recap already spent, then claiming whatever it lands on. Falls
// back to the plain rotation when every option is spent, so a pool can never
// refuse to say anything.
export const pickSentence = (
	rng: () => number,
	options: string[],
	poolId?: string,
): string => {
	const spent = (text: string) =>
		LEDGER_VERBS.some((v) => usedVerbs.has(v) && text.includes(` ${v} `));
	let text = pick(rng, options, poolId);
	// Redraw from the shapes the ledger has NOT spent, not from the whole
	// pool again: four random redraws could all land on "finished with" and
	// the recap said it twice anyway.
	if (spent(text)) {
		const fresh = options.filter((o) => !spent(o));
		if (fresh.length > 0) {
			text = pick(rng, fresh, poolId ? `${poolId}:fresh` : undefined);
		}
	}
	for (const v of LEDGER_VERBS) {
		if (text.includes(` ${v} `)) {
			usedVerbs.add(v);
		}
	}
	return text;
};

export const scoredVerb = (rng: () => number): string =>
	takeVerb(rng, SCORED_VERBS, "scoredVerb");

// The verb for a man whose biggest number is not his points. "Keegan
// Ingram pitched in with 9 points, 19 rebounds, and 6 steals" made the
// night of the game sound like a bench cameo.
export const lineVerb = (p: RecapPlayer, rng: () => number): string =>
	(p.reb >= 12 && p.reb > p.pts) || p.stl >= 5 || p.blk >= 5
		? "had"
		: scoredVerb(rng);

// "34 points, 12 rebounds and 9 assists" - points first, then up to two more
// categories worth mentioning (double-double stats always make the cut).
export const statPhrase = (
	p: RecapPlayer,
	maxExtras = 2,
	// Lower bars for the extras, for a story pick whose all-round line is the
	// reason he is the story.
	loose = false,
): string => {
	const dd = new Set(doubleCategories(p));
	const min = loose
		? { reb: 6, ast: 5, stl: 3, blk: 3 }
		: { reb: 8, ast: 6, stl: 4, blk: 4 };
	// [sortWeight, order, text]. Steals and blocks are rarer and more telling,
	// so they're weighted up - a 6-block night should out-rank a 7-assist one
	// when trimming. The weight decides what makes the cut; the ORDER is the
	// one every box score uses, because "36 points, 5 steals, and 8 assists"
	// reads like nobody has seen a stat line.
	const extras: [number, number, string][] = [];
	if (p.reb >= min.reb || dd.has("rebounds")) {
		extras.push([p.reb, 0, plural(p.reb, "rebound")]);
	}
	if (p.ast >= min.ast || dd.has("assists")) {
		extras.push([p.ast, 1, plural(p.ast, "assist")]);
	}
	// Five stocks split 3-and-2 is why the story pick landed on a 19-point
	// night over a 23-point one; leaving both off the line made the pick look
	// like a mistake. A 29-point night needs no such help, and "29 points, 2
	// steals, and 3 blocks" is a box score, not a sentence.
	const stocks = p.stl + p.blk >= 5 && p.pts < 22;
	if (p.stl >= min.stl || dd.has("steals") || (stocks && p.stl >= 2)) {
		extras.push([p.stl * 1.7, 2, plural(p.stl, "steal")]);
	}
	if (p.blk >= min.blk || dd.has("blocks") || (stocks && p.blk >= 2)) {
		extras.push([p.blk * 1.7, 3, plural(p.blk, "block")]);
	}
	extras.sort((a, b) => b[0] - a[0]);
	const chosen = extras
		.slice(0, maxExtras)
		.sort((a, b) => a[1] - b[1])
		.map((e) => e[2]);
	return naturalList([plural(p.pts, "point"), ...chosen]);
};

export type TeamStats = {
	fg: number;
	fga: number;
	tp: number;
	tpa: number;
	ft: number;
	fta: number;
	reb: number;
	ast: number;
	tov: number;
	stl: number;
	blk: number;
	fgp: number;
	tpp: number;
	dblFig: number;
};

export const teamStats = (t: RecapTeam): TeamStats => {
	const s = {
		fg: 0,
		fga: 0,
		tp: 0,
		tpa: 0,
		ft: 0,
		fta: 0,
		reb: 0,
		ast: 0,
		tov: 0,
		stl: 0,
		blk: 0,
		fgp: 0,
		tpp: 0,
		dblFig: 0,
	};
	for (const p of t.players) {
		s.fg += p.fg;
		s.fga += p.fga;
		s.tp += p.tp;
		s.tpa += p.tpa;
		s.ft += p.ft;
		s.fta += p.fta;
		s.reb += p.reb;
		s.ast += p.ast;
		s.tov += p.tov;
		s.stl += p.stl;
		s.blk += p.blk;
		if (p.pts >= 10) {
			s.dblFig += 1;
		}
	}
	s.fgp = s.fga > 0 ? Math.round((s.fg / s.fga) * 1000) / 10 : 0;
	s.tpp = s.tpa > 0 ? Math.round((s.tp / s.tpa) * 1000) / 10 : 0;
	return s;
};

export const nick = (t: RecapTeam): string =>
	t.name || t.region || "the home team";

export const theNick = (t: RecapTeam): string => `the ${nick(t)}`;

// A region that is a place a game is played IN: "in Boston", "in Utah" -
// but not "in Golden State", which is a team's name for a region, nor a
// region that is not a proper noun at all.
export const placeName = (region: string | undefined): string | undefined => {
	const r = (region ?? "").trim();
	return r !== "" &&
		/^\p{Lu}/u.test(r) &&
		!/^the\s/i.test(r) &&
		!/\bstate$|^bay area$|^new england$/i.test(r)
		? r
		: undefined;
};

// Where a team plays at home, as a game is played IN it: a club's city, a
// school's town ("in Durham") - a school's region is its name, no place.
export const placeOf = (t: {
	region?: string;
	college?: { town?: string };
	tid?: number;
}): string | undefined => (t.college ? t.college.town : placeName(t.region));

// Possessive that reads right for plural team nicknames ("the Kings'", "the
// 76ers'") and singular names ("Kobe Bryant's").
export const poss = (s: string): string =>
	s.endsWith("s") ? `${s}'` : `${s}'s`;
