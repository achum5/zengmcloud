// A phone won't send much more than this in one message: a long log is
// copied in parts, newest first.
const PART_CHARS = 24_000;

export const logParts = (lines: string[]) => {
	const parts: string[][] = [];
	let part: string[] = [];
	let chars = 0;
	for (let i = lines.length - 1; i >= 0; i--) {
		const line = lines[i]!;
		if (part.length > 0 && chars + line.length + 1 > PART_CHARS) {
			parts.push(part);
			part = [];
			chars = 0;
		}
		part.unshift(line);
		chars += line.length + 1;
	}
	if (part.length > 0) {
		parts.push(part);
	}
	return parts.map((p) => p.join("\n"));
};
