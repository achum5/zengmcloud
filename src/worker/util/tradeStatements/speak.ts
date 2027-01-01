import { helpers } from "../../../common/helpers.ts";
import { lastNameOf, type Story } from "./story.ts";
import type { PersonKey } from "./lines.ts";

// PUTTING A SENTENCE TOGETHER, spoken after the ones before it: a player is
// named in full the first time and by his last name from then on, and is "he"
// only right after he was spoken of.

const upper = (s: string) => s.charAt(0).toUpperCase() + s.slice(1);
const SUFFIX = / (Jr\.?|Sr\.?|II|III|IV|V)$/;
const PRONOUNS = ["he", "him", "his"] as const;

export type Said = {
	// Who has been named, and who was spoken of last.
	named: ReadonlySet<string>;
	last?: string;
};
export const nothingSaid: Said = { named: new Set() };

// The facts a way of saying something needs, by their names in braces.
export const needsOf = (way: string) =>
	[...way.matchAll(/{(\w+)}/g)].map((m) => m[1]!);

const isPronoun = (key: string) =>
	(PRONOUNS as readonly string[]).includes(key.toLowerCase());
const lower = (key: string) => key.charAt(0).toLowerCase() + key.slice(1);

// Whether it speaks of the point's person, by name or as "he".
export const speaksOf = (about: PersonKey, way: string) =>
	needsOf(way).some((key) => isPronoun(key) || lower(key) === about);

export const canSay = (story: Story, way: string) =>
	needsOf(way).every(
		(key) =>
			isPronoun(key) ||
			story.people[lower(key)] !== undefined ||
			story.slots[lower(key)] !== undefined,
	);

export const speak = (
	story: Story,
	way: string,
	about: PersonKey | undefined,
	said: Said,
): { text: string; said: Said } => {
	const named = new Set(said.named);
	let last = said.last;
	const lastNames = Object.values(story.people)
		.filter((name) => name !== undefined)
		.filter((name, i, all) => all.indexOf(name) === i)
		.map((name) => lastNameOf(name).replace(SUFFIX, ""));

	const nameOf = (name: string) => {
		const short = lastNameOf(name).replace(SUFFIX, "");
		const full =
			!named.has(name) || lastNames.filter((x) => x === short).length > 1;
		named.add(name);
		last = name;
		return full ? name : short;
	};
	const own = (name: string) => `${name}${name.endsWith("s") ? "'" : "'s"}`;

	const text = way.replace(
		/{(\w+)}('s)?/g,
		(_, key: string, s: string | undefined) => {
			const capital = key !== lower(key);
			const k = lower(key);
			if (isPronoun(k)) {
				const person = about && story.people[about];
				if (person !== undefined && last !== person) {
					const name = nameOf(person);
					// ("He's signed" of someone named: "Hayes is signed".)
					return k === "his" ? own(name) : s ? `${name} is` : name;
				}
				const word = helpers.pronoun(story.gender, k as "he" | "him" | "his");
				return `${capital ? upper(word) : word}${s ?? ""}`;
			}
			const person = story.people[k];
			if (person !== undefined) {
				const name = nameOf(person);
				return s ? own(name) : name;
			}
			const value = story.slots[k]!;
			return `${capital ? upper(value) : value}${s ?? ""}`;
		},
	);
	return {
		// (A name can end a sentence with its own period: "Jr.")
		text: upper(text).replaceAll("..", "."),
		said: { named, last },
	};
};
