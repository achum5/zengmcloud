import { createHash } from "node:crypto";
import type { RolldownPlugin } from "rolldown";
import { minifySync } from "rolldown/utils";

// WHAT MAKES THE 3D HEADS, named in their worker's script. Each head made is
// kept on the device under it (see headStore.ts), and made again once it
// changes. It was all of the script's text - and with it whatever else is in
// there: how the worker counts its memory, how a smile moves, a browser's
// missing functions. Three deploys on 2026-12-21, one of them changing a
// head: every head of every game made again on a phone each time, a minute
// and a half into it. So: the code of what makes heads alone, as it is in
// the bundle (what of each file is used), less its comments and spacing.
//
// In by default: a file left out here changes no head, whatever is in it.
const NOT_MAKERS = [
	/\/src\/common\/polyfills\.ts$/,
	/\/src\/heads\/index\.ts$/,
	/\/court3d\/headServe\.ts$/,
	/\/court3d\/headWorker\.ts$/,
	/\/court3d\/held\.ts$/,
	/\/court3d\/here\.ts$/,
	/\/court3d\/runLog\.ts$/,
];
// (In src/heads/index.ts, for this to be put in place of.)
const PLACE = "__HEADS_MADE__";

export const headsMadeOf = (
	modules: Record<string, { code: string | null }>,
): string => {
	const h = createHash("sha256");
	const made = Object.entries(modules)
		.map(([id, { code }]) => [id.replaceAll("\\", "/"), code] as const)
		.filter(([id, code]) => code && !NOT_MAKERS.some((re) => re.test(id)))
		.map(([id, code]) => {
			const { code: small, errors } = minifySync("maker.js", code!, {
				compress: false,
				mangle: false,
			});
			if (errors.length > 0) {
				throw new Error(`${id}: ${errors[0]!.message}`);
			}
			return small;
		})
		.sort();
	for (const code of made) {
		h.update(code);
		h.update("\0");
	}
	return h.digest("hex").slice(0, 16);
};

export const headsMade = () =>
	({
		name: "heads-made",
		renderChunk(code, chunk, _options, meta) {
			const at = code.indexOf(PLACE);
			if (at < 0) {
				return;
			}
			const s = meta.magicString!;
			s.update(at, at + PLACE.length, headsMadeOf(chunk.modules));
			return { code: s };
		},
	}) satisfies RolldownPlugin;
