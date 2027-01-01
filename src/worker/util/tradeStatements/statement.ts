import { POINTS, type Part, type Point, type Tone } from "./lines.ts";
import {
	canSay,
	needsOf,
	nothingSaid,
	speak,
	speaksOf,
	type Said,
} from "./speak.ts";
import type { Story } from "./story.ts";
import type { Voice } from "./voices.ts";

// A TEAM'S STATEMENT: the points that say the most about this deal, as many
// as this team has patience for, in the order it would say them and in its own
// way - and in words nobody in the league has used lately.

// WHAT HAS BEEN SAID, in the order it was: how often each way of saying
// something was used this year, and by whom.
export type Ledger = {
	ways: Map<string, { n: number; tids: Set<number> }>;
	// How the last statements began.
	openings: string[];
};
export const newLedger = (): Ledger => ({ ways: new Map(), openings: [] });

const OPENINGS_KEPT = 12;

// Points that say a thing the other has said.
const SAME: Record<string, string> = {
	years: "goodbye",
	drafted: "goodbye",
	ring: "goodbye",
	gaveGood: "goodbye",
	farBad: "standing",
	farMid: "standing",
	farGood: "standing",
	build: "standing",
	noShot: "standing",
	titleNow: "title",
	champs: "title",
};

const hash = (...parts: number[]) => {
	let h = 0x811c9dc5;
	for (const part of parts) {
		h ^= part;
		for (const by of [0x85ebca6b, 0xc2b2ae35, 0x27d4eb2f]) {
			h = Math.imul(h ^ (h >>> 15), by);
		}
	}
	return ((h ^ (h >>> 16)) >>> 0) / 0x1_0000_0000;
};
const hashText = (text: string) => {
	let h = 0;
	for (let i = 0; i < text.length; i++) {
		h = (Math.imul(h, 31) + text.charCodeAt(i)) | 0;
	}
	return h;
};

const wordsOf = (text: string) =>
	text
		.toLowerCase()
		.replaceAll(/[^ 'a-z-]/g, "")
		.split(/[ -]+/)
		.filter((word) => word !== "");
// Everyday words may come twice.
const COMMON = new Set([
	"season",
	"seasons",
	"player",
	"players",
	"because",
	"something",
	"somebody",
	"through",
	"another",
	"really",
	"before",
	"things",
]);
const heavy = (text: string) =>
	new Set(wordsOf(text).filter((w) => w.length >= 6 && !COMMON.has(w)));
const opening = (text: string) => wordsOf(text).slice(0, 2).join(" ");

type Way = { point: Point; tone: Tone; way: string };

export const statementOf = ({
	story,
	voice,
	tid,
	seed,
	ledger,
}: {
	story: Story;
	voice: Voice;
	tid: number;
	// Always the same for this side of this trade.
	seed: number;
	ledger: Ledger;
}): string => {
	const points = POINTS[story.kind];
	const used = (way: string) => ledger.ways.get(way);

	// Its ways of making a point, the best for it now first.
	const waysOf = (point: Point): (Way & { cost: number })[] =>
		(Object.entries(point.lines) as [Tone, readonly string[]][])
			.flatMap(([tone, ways]) => ways.map((way) => ({ point, tone, way })))
			.filter(
				({ way }) =>
					canSay(story, way) &&
					// (Whom the deal was about is always named, and whom it thanks.)
					!(
						(point.part === "who" ||
							point.part === "him" ||
							(point.part === "people" && point.about !== undefined)) &&
						!speaksOf(point.about!, way)
					),
			)
			.map((x) => {
				const before = used(x.way);
				return {
					...x,
					cost:
						(x.tone === voice.tone ? 0 : x.tone === voice.second ? 0.6 : 1.3) +
						3 * (before?.n ?? 0) +
						(before?.tids.has(tid) ? 6 : 0) +
						0.9 * hash(seed, hashText(x.way)),
				};
			})
			.sort((a, b) => a.cost - b.cost);

	const open = points
		.map((point) => {
			const weight = point.weight(story);
			const ways = weight > 0 ? waysOf(point) : [];
			// Something nobody has said lately is worth more than something
			// everybody has.
			const stale = ways.length > 0 && ways[0]!.cost >= 3 ? 0.55 : 1;
			return {
				point,
				ways,
				weight,
				score:
					weight *
					(voice.cares[point.part] ?? 1) *
					stale *
					(0.85 + 0.3 * hash(seed, hashText(point.id))),
			};
		})
		.filter((x) => x.ways.length > 0)
		.sort((a, b) => b.score - a.score);

	// WHAT IT SAYS. Its reason, and whom the deal was about, always; then what
	// counts most, a thing of each kind.
	const { inn, out } = story;
	const big =
		(inn && inn.leagueRank <= 30) || (out && out.leagueRank <= 30) ? 1 : 0;
	const length =
		story.kind === "buyer" || story.kind === "seller"
			? Math.max(
					// (Its reason, whom it traded and what for.)
					story.kind === "seller" || big ? 3 : 2,
					voice.length + (hash(seed, 7) < 0.3 ? -1 : 0) + big,
				)
			: Math.min(voice.length, 3) - (hash(seed, 7) < 0.4 ? 1 : 0);
	const chosen: (typeof open)[number][] = [];
	const has = (part: Part) => chosen.some((x) => x.point.part === part);
	const says = (x: (typeof open)[number]) => SAME[x.point.id] ?? x.point.id;
	const take = (x: (typeof open)[number] | undefined) => {
		if (x && !chosen.some((y) => says(y) === says(x))) {
			chosen.push(x);
		}
	};
	const bestOf = (...parts: Part[]) =>
		open.find((x) => parts.includes(x.point.part));
	take(bestOf("why"));
	if (story.kind === "buyer") {
		take(bestOf("who"));
	} else if (story.kind === "seller") {
		take(bestOf("him"));
		take(bestOf("got"));
	}
	for (const x of open) {
		if (chosen.length >= length) {
			break;
		}
		if (!has(x.point.part) && x.score >= 0.8) {
			take(x);
		}
	}
	chosen.length = Math.min(chosen.length, Math.max(length, 2));
	chosen.sort(
		(a, b) =>
			voice.order.indexOf(a.point.part) - voice.order.indexOf(b.point.part),
	);

	// HOW IT SAYS IT, sentence by sentence.
	let said: Said = nothingSaid;
	const sentences: string[] = [];
	const told = new Set<string>();
	const words = new Set<string>();
	for (const { ways } of chosen) {
		let best: { way: Way; text: string; said: Said; cost: number } | undefined;
		for (const way of ways) {
			const facts = needsOf(way.way)
				.map((key) => key.toLowerCase())
				.filter((key) => story.slots[keyOf(story, key)] !== undefined);
			const spoken = speak(story, way.way, way.point.about, said);
			const again = [...heavy(spoken.text)].filter((w) => words.has(w)).length;
			const start = opening(spoken.text);
			const cost =
				way.cost +
				// Never the same fact twice.
				(facts.some((key) => told.has(factOf(key))) ? 8 : 0) +
				0.8 * again +
				(sentences.some((s) => opening(s) === start) ? 1.5 : 0) +
				(sentences.at(-1) !== undefined &&
				wordsOf(sentences.at(-1)!)[0] === wordsOf(spoken.text)[0]
					? 0.35
					: 0) +
				(sentences.length === 0
					? 0.4 * ledger.openings.filter((s) => s === start).length
					: 0);
			if (!best || cost < best.cost) {
				best = { way, text: spoken.text, said: spoken.said, cost };
			}
		}
		// (Better a shorter statement than the same thing twice.)
		if (!best || (best.cost >= 8 && sentences.length >= 2)) {
			continue;
		}
		sentences.push(best.text);
		said = best.said;
		for (const key of needsOf(best.way.way)) {
			const fact = factOf(key.toLowerCase());
			if (fact !== "") {
				told.add(fact);
			}
		}
		for (const word of heavy(best.text)) {
			words.add(word);
		}
		const row = ledger.ways.get(best.way.way) ?? { n: 0, tids: new Set() };
		row.n += 1;
		row.tids.add(tid);
		ledger.ways.set(best.way.way, row);
	}
	if (sentences.length > 0) {
		ledger.openings.push(opening(sentences[0]!));
		if (ledger.openings.length > OPENINGS_KEPT) {
			ledger.openings.shift();
		}
	}
	return sentences.join(" ");
};

const keyOf = (story: Story, lowered: string) =>
	Object.keys(story.slots).find((key) => key.toLowerCase() === lowered) ??
	lowered;

// The same fact under another name: his age is his age.
const FACTS: Record<string, string> = {
	innyo: "innage",
	outyo: "outage",
	kidyo: "kidage",
	innyears: "innexp",
	innpay: "innexp",
	outexp: "outowed",
	outstay: "outyears",
	early: "exit",
	deep: "exit",
	wonbad: "wllastbad",
	haulto: "haulfrom",
	costto: "cost",
	need: "does",
	soonest: "",
	them: "",
	they: "",
};
const factOf = (key: string) => FACTS[key] ?? key;
