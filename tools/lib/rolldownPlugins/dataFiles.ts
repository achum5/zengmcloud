import { createHash } from "node:crypto";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { isDeepStrictEqual } from "node:util";
import type { RolldownPlugin } from "rolldown";
import { parseAst } from "rolldown/parseAst";

// A FILE OF NOTHING BUT DATA (*.data.ts: the players' bodies and clothes as
// baked) IS FETCHED AS DATA, NOT RUN AS A SCRIPT. As a script the browser
// keeps it for as long as the page or the worker lives, twice: its text, and
// the text of each piece in it - however soon what was in it is unpacked and
// done with. 3.5 MB of them held four times over in a phone's 3D game
// (2026-12-27). As JSON it is gone once unpacked, and the page and the
// workers fetch one file between them.
//
// So import("./x.data.ts") here is a fetch of the same exports as JSON. (Not
// in tests or in development, where it is the file itself: the same either
// way.)
//
// So is WHAT'S CHANGED (src/common/cloudChanges.ts), by its own name: read once
// as the game loads, and as a script 9 MB of a phone's memory from then on.
const DATA = /(?:\.data|\/cloudChanges)\.ts$/;
const nameOf = (file: string) =>
	path.basename(file, file.endsWith(".data.ts") ? ".data.ts" : ".ts");

type Node = {
	type: string;
	start: number;
	end: number;
	[key: string]: unknown;
};
const isNode = (x: unknown): x is Node =>
	typeof (x as Node | null)?.type === "string";
// (Where it is run, not where it is a type's name: read as code for that.)
const asksIn = (code: string, id: string) => {
	const out: { start: number; end: number; file: string }[] = [];
	const look = (x: unknown) => {
		if (Array.isArray(x)) {
			for (const y of x) {
				look(y);
			}
		} else if (isNode(x)) {
			const source = x.source as { value?: unknown } | undefined;
			if (
				x.type === "ImportExpression" &&
				typeof source?.value === "string" &&
				DATA.test(source.value)
			) {
				out.push({ start: x.start, end: x.end, file: source.value });
			}
			for (const y of Object.values(x)) {
				look(y);
			}
		}
	};
	look(parseAst(code, { lang: id.endsWith(".tsx") ? "tsx" : "ts" }));
	return out.sort((a, b) => b.start - a.start);
};

export const dataFile = (name: string, exports: Record<string, unknown>) => {
	const json = JSON.stringify(exports);
	if (!isDeepStrictEqual(JSON.parse(json), { ...exports })) {
		throw new Error(`${name}: more in it than data`);
	}
	const hash = createHash("sha256").update(json).digest("hex").slice(0, 10);
	return { fileName: `data-${name}-${hash}.json`, json };
};

// (Gone from the server: said as the browser says it of a script, for the
// page to know its version is an old one - see ui/util/staleChunk.ts.)
const fetched = (url: string) =>
	`fetch(${JSON.stringify(url)}).then((r) => { if (!r.ok) { throw new TypeError("Failed to fetch dynamically imported module: " + r.url); } return r.json(); })`;

export const dataFiles = (folder: string) =>
	({
		name: "data-files",
		transform: {
			filter: { code: /(?:\.data|\/cloudChanges)\.ts/ },
			async handler(code, id) {
				const asks = asksIn(code, id);
				if (asks.length === 0) {
					return;
				}
				// (The last first: where the rest are stays as it was.)
				let out = code;
				for (const { start, end, file } of asks) {
					const from = path.resolve(path.dirname(id), file);
					const { fileName, json } = dataFile(
						nameOf(from),
						(await import(pathToFileURL(from).href)) as Record<string, unknown>,
					);
					this.addWatchFile(from);
					this.emitFile({ type: "asset", fileName, source: json });
					out = `${out.slice(0, start)}${fetched(`/${folder}/${fileName}`)}${out.slice(end)}`;
				}
				return { code: out, map: null };
			},
		},
	}) satisfies RolldownPlugin;
