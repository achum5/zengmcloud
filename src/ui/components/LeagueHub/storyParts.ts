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
	const headline = lines[hi]!.replace(/^#+\s*/, "").trim();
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
