import type { PreviewGame, PreviewMan, PreviewSide } from "./gamePreviews.ts";
import { shortNames } from "./recapNames.ts";
import { cap, placeName, poss, rngFromSeed } from "./recapText.ts";

// HOW A PREVIEW NAMES PEOPLE. A writer doesn't say "the Spurs" four times in
// three sentences: it's the Spurs, then San Antonio, then they, and a man's
// whole name once and his surname after. So the sentences (previewStorylines)
// are written with places for the names, and this fills them in, in order,
// remembering who has been named and who the last sentence was about.
//
// {t} the team it's about, {o} the other one, {h} and {a} tonight's home and
// away team; {t's} theirs; {t:have} its verb, to go with the name just used
// (San Antonio has, the Spurs have). {they} {their} {them} stand for {t} in a
// sentence that has named it ({who}: "the Spurs, who", "Duke, which"), {othey} {otheir} {othem} for {o}. {m} the man
// it's about, {p12} the man with that pid. {place} is the home team's city
// and {tonight} what it says, but for an afternoon's game. {t!} is always the
// Spurs, never San Antonio: "the Spurs, who", "the Spurs are the champions".

const IRREGULAR: Record<string, string> = {
	have: "has",
	are: "is",
	were: "was",
	"don't": "doesn't",
	"haven't": "hasn't",
	"aren't": "isn't",
};
// "goes" of one, "go" of many.
export const third = (verb: string) =>
	IRREGULAR[verb] ??
	(/(?:[osxz]|sh|ch)$/.test(verb)
		? `${verb}es`
		: /[^aeiou]y$/.test(verb)
			? `${verb.slice(0, -1)}ies`
			: `${verb}s`);

const TOKEN = /{([^!:{}]+?)(!|'s)?(?::([^{}]+))?}/g;
const A_TEAM = /{([ahot])(?:!|'s)?}/g;
// What can stand in front of a sentence's subject.
const OPENER = /^(?:(?:But|And|It helps that) )?$/;
const PRONOUNS: Record<string, [many: string, one: string]> = {
	they: ["they", "it"],
	their: ["their", "its"],
	them: ["them", "it"],
	who: ["who", "which"],
	themselves: ["themselves", "itself"],
};

type Form = "name" | "other" | "they";

export type Named = { side?: PreviewSide; man?: { pid: number; name: string } };

export type Voice = {
	write: (text: string, about?: Named) => string;
	// The team its last sentence was about, and whether a man's been named.
	last: () => number | undefined;
	knows: (pid: number) => boolean;
	// The same story up to here, to try a next sentence on.
	copy: () => Voice;
};

type State = {
	forms: Map<number, Form>;
	men: Set<number>;
	// Who the last sentence was about, and which teams it named.
	subject?: string;
	named: Set<number>;
	// The one team it named, if it was about nobody in particular.
	only?: number;
	turn: number;
};

export const surnamesOf = (game: PreviewGame) => {
	const sides = [game.home, game.away];
	const men = sides.flatMap((t) => [
		...(t.man ? [t.man] : []),
		...(t.men ?? []),
		...(t.out ?? []),
		...(t.prev?.top ? [t.prev.top] : []),
	]);
	const stars = (game.meetings ?? []).flatMap((m) => (m.star ? [m.star] : []));
	const all = [...men, ...stars];
	return {
		byPid: new Map(all.map((m) => [m.pid, m.name.trim()])),
		short: shortNames(
			all.map((m) => m.name),
			sides.map((t) => ({
				name: t.nickname ?? t.name,
				region: t.region ?? "",
			})),
		),
	};
};

const sentencesOf = (text: string) =>
	text.split(/(?<=[!.?])(?<!\bNo\.)(?<!\b[A-Z][a-z]{2,3}\.(?= \d)) (?=[A-Z{])/);

// `cities`: false where the city can't stand for the team here.
export const newVoice = (
	game: PreviewGame,
	{ cities = true }: { cities?: boolean } = {},
): Voice => {
	const { home, away, college } = game;
	const { byPid, short } = surnamesOf(game);
	const words = new Set(
		[...byPid.values()].flatMap((n) => n.toLowerCase().split(/\s+/)),
	);
	const sameCity =
		(home.region ?? "").toLowerCase() === (away.region ?? "").toLowerCase();
	// A club's other name is its city, a school's its nickname.
	const otherName = (t: PreviewSide): string | undefined => {
		if (college) {
			const across = t === home ? away : home;
			return t.nickname && t.nickname !== across.nickname
				? `the ${t.nickname}`
				: undefined;
		}
		const city = placeName(t.region);
		return !cities ||
			sameCity ||
			city === undefined ||
			city === t.name ||
			city.split(/\s+/).some((w) => words.has(w.toLowerCase()))
			? undefined
			: city;
	};
	const mainName = (t: PreviewSide) => (college ? t.name : `the ${t.name}`);
	// Whether that one is many: "the Spurs", "the Blue Devils".
	const isMany = (form: Form) =>
		form === "they" || (form === "name") === !college;
	const tonight =
		game.tip !== undefined && game.tip < 17 * 60 ? "today" : "tonight";

	const make = (state: State): Voice => {
		const rng = rngFromSeed((game.gid + 1) * 7919 + state.turn);

		const sentence = (text: string, { side, man }: Named) => {
			let subject: string | undefined;
			const named = new Set<number>();
			// "The Spurs and the Knicks", not "San Antonio and the Knicks".
			const both =
				new Set(
					[...text.matchAll(A_TEAM)].map(([, key]) =>
						key === "h"
							? home.tid
							: key === "a"
								? away.tid
								: key === "t"
									? side?.tid
									: side === home
										? away.tid
										: home.tid,
					),
				).size > 1;
			const out = text.replace(
				TOKEN,
				(
					match,
					key: string,
					mark: string | undefined,
					verb: string | undefined,
					at: number,
				) => {
					const start = OPENER.test(text.slice(0, at));
					const of = mark === "'s";
					const other = side === home ? away : home;
					const team =
						key === "h"
							? home
							: key === "a"
								? away
								: key === "o"
									? other
									: side;
					if (key === "tonight") {
						return tonight;
					}
					if (key === "place") {
						return placeName(home.region) ?? mainName(home);
					}
					const theirs = key.startsWith("o") && PRONOUNS[key.slice(1)];
					const pronoun = theirs || PRONOUNS[key];
					if (pronoun) {
						const t = theirs ? other : side!;
						return pronoun[isMany(state.forms.get(t.tid) ?? "name") ? 0 : 1];
					}
					if (key === "m" || /^p\d+$/.test(key)) {
						const pid = key === "m" ? man!.pid : Number(key.slice(1));
						const full = (byPid.get(pid) ?? man!.name).trim();
						const known = state.men.has(pid);
						state.men.add(pid);
						const id = `man${pid}`;
						const he =
							start && !of && state.subject === id && known && rng() < 0.75;
						if (start) {
							subject = id;
						}
						const name = he ? "he" : known ? (short.get(full) ?? full) : full;
						return of ? poss(name) : name;
					}
					if (!team) {
						throw new Error(`Nobody to name: ${text}`);
					}
					if (verb) {
						return isMany(state.forms.get(team.tid) ?? "name")
							? verb
							: third(verb);
					}
					const id = `team${team.tid}`;
					const across = team === home ? away : home;
					const last = state.forms.get(team.tid);
					const alt = otherName(team);
					// (Only where nobody else could be meant.)
					// (And "the Nets' Webb", never "their Webb".)
					const they =
						start &&
						!(of && /^ {(?:m|p\d+)}/.test(text.slice(at + match.length))) &&
						last !== undefined &&
						mark !== "!" &&
						(state.subject === id || state.only === team.tid) &&
						!state.named.has(across.tid) &&
						rng() < (last === "they" ? 0.5 : 0.92);
					const form: Form = they
						? "they"
						: alt !== undefined &&
							  !both &&
							  mark !== "!" &&
							  (last === undefined
									? rng() < 0.3
									: last === "name" || (last === "they" && rng() < 0.5))
							? "other"
							: "name";
					state.forms.set(team.tid, form);
					named.add(team.tid);
					// ("Philadelphia's Amen Coleman" is about him.)
					if (
						start &&
						!(of && /^ {(?:m|p\d+)}/.test(text.slice(at + match.length)))
					) {
						subject = id;
					}
					if (form === "they") {
						return of ? "their" : "they";
					}
					const name = form === "other" ? alt! : mainName(team);
					return of ? poss(name) : name;
				},
			);
			state.subject = subject;
			state.named = named;
			state.only =
				named.size === 1 &&
				subject === undefined &&
				!/\bthe [\dA-Z]|{(?:m|p\d+)/.test(text) &&
				// ("All it takes is a win over Miami. They ..." isn't Miami.)
				!/\b(?:over|against|to|with|by|of|for|from) {[ahot]!?}/.test(text)
					? [...named][0]
					: undefined;
			// ("... from Jaren Jackson Jr.." has one too many.)
			return cap(out.replace(/\.\.$/, "."));
		};

		return {
			write: (text, about = {}) => {
				state.turn += 1;
				return sentencesOf(text)
					.map((s) => sentence(s, about))
					.join(" ");
			},
			last: () =>
				state.only ??
				(state.subject?.startsWith("team")
					? Number(state.subject.slice(4))
					: undefined),
			knows: (pid) => state.men.has(pid),
			copy: () =>
				make({
					...state,
					forms: new Map(state.forms),
					men: new Set(state.men),
					named: new Set(state.named),
				}),
		};
	};
	return make({
		forms: new Map(),
		men: new Set(),
		named: new Set(),
		turn: 0,
	});
};

// His place in the sentence, whichever side's he is.
export const him = (m: Pick<PreviewMan, "pid">) => `{p${m.pid}}`;
export const his = (m: Pick<PreviewMan, "pid">) => `{p${m.pid}'s}`;
