import { splitSentences } from "../../util/linkifyRecap.ts";

// A game's story (its note: worker/util/getAutoRecap.ts and recapWire.ts) in
// its parts: the headline (its first line), the first paragraph, the rest of
// the story, and the closing parts, each under a "### " heading with a line
// a paragraph (a team's led by its name: "Kings: Host the Utah Jazz on
// Friday."). A note written in by hand reads the same way, as far as it has
// them.

export type StoryPart = { title: string; lines: string[] };

export const parseStory = (note: string) => {
	const text = note.trim();
	if (text === "") {
		return undefined;
	}
	const lines = text.split("\n");
	const hi = lines.findIndex((line) => line.trim() !== "");
	// (Set as a headline wherever it's shown: its own bold off.)
	const headline = lines[hi]!.replace(/^#+\s*/, "")
		.replaceAll("**", "")
		.trim();
	const rest = lines
		.slice(hi + 1)
		.join("\n")
		.trim();
	const at = rest.search(/^### /m);
	const story = (at < 0 ? rest : rest.slice(0, at)).trim();
	const closing = at < 0 ? "" : rest.slice(at);
	const paras = story.split(/\n\s*\n/).filter((x) => x.trim() !== "");
	const parts: StoryPart[] = closing
		.split(/^### /m)
		.filter((x) => x.trim() !== "")
		.map((chunk) => {
			const [title, ...body] = chunk.split("\n");
			return {
				title: title!.trim(),
				lines: body
					.join("\n")
					.split(/\n\s*\n/)
					.map((x) => x.trim())
					.filter((x) => x !== ""),
			};
		});
	return {
		headline,
		lede: paras[0] ?? "",
		more: paras.slice(1).join("\n\n"),
		parts,
	};
};

// "Kings: Host the Utah Jazz on Friday." - the team's line, by its name.
export const byTeam = (part: StoryPart | undefined, names: string[]) =>
	names.map((name) => {
		const line = part?.lines.find((x) => x.startsWith(`${name}: `));
		return line?.slice(name.length + 2);
	});

// Two that start with the same few words.
const ALIKE_WORDS = 4;
const startsAlike = (a: string, b: string) => {
	const start = (text: string) =>
		text.toLowerCase().split(/\s+/).slice(0, ALIKE_WORDS).join(" ");
	return start(a) === start(b);
};

// Its short version, for a card with its headline: what won it, then what it
// means and its telling number, whole sentences only and about two lines'
// worth (`most`: characters, past its first sentence). (A note without those parts: how its story starts.)
const SHORT = 120;
// (`said`: words already over it, its headline's - what only starts out saying
// them again left out.)
export const shortStory = (note: string, most = SHORT, said?: string) => {
	const story = parseStory(note);
	if (!story) {
		return "";
	}
	const linesOf = (title: string) =>
		story.parts.find((part) => part.title === title)?.lines ?? [];
	const told = [
		...linesOf("Key moment"),
		// (Without the team's name it's led by.)
		...linesOf("Takeaways").map((line) => line.replace(/^[^.:]+: /, "")),
		...linesOf("Key stat"),
	];
	const sentences = (told.length > 0 ? told.join(" ") : story.lede)
		// (A link's words, and no dateline.)
		.replaceAll(/\[([^\]]+)]\([^)]*\)/g, "$1")
		.replaceAll(/[*_]/g, "")
		.replace(/^[A-Z][^a-z]* — /, "");
	let out = "";
	for (const { boundary, text } of splitSentences(sentences)) {
		if (boundary || (said !== undefined && startsAlike(text, said))) {
			continue;
		}
		if (out === "") {
			out = text;
		} else if (out.length + 1 + text.length <= most) {
			out += ` ${text}`;
		}
	}
	return out;
};
