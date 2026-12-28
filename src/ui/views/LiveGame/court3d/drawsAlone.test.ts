import { assert, test } from "vitest";

const importNode = (name: string) => import(/* @vite-ignore */ name);
const { existsSync, readFileSync } = await importNode("node:fs");
const { dirname, resolve } = await importNode("node:path");
const HERE: string = (import.meta as unknown as { dirname: string }).dirname;

// What a file has loaded with it: every import but those of types alone and
// those made only once they are asked for (`await import(…)`).
const loadedWith = (file: string): string[] => {
	const source: string = readFileSync(file, "utf8").replaceAll(
		/^\s*\/\/.*$/gm,
		"",
	);
	const out: string[] = [];
	for (const m of source.matchAll(
		/^(?:import|export)\s+(?!type\s)(?:([^"';]*?)\s*from\s*)?"(\.[^"]+)"/gm,
	)) {
		const named = m[1]?.match(/^{([^}]*)}$/);
		const names = named?.[1]!
			.split(",")
			.map((name) => name.trim())
			.filter((name) => name !== "");
		if (names && names.every((name) => name.startsWith("type "))) {
			continue;
		}
		const path: string = resolve(dirname(file), m[2]!);
		if (/\.tsx?$/.test(path) && existsSync(path)) {
			out.push(path);
		}
	}
	return out;
};

// The way from a file to another it would have loaded with it, if any.
const wayTo = (from: string, to: string): string[] | undefined => {
	const cameFrom = new Map<string, string | undefined>([[from, undefined]]);
	for (const file of cameFrom.keys()) {
		if (file === to) {
			const way: string[] = [];
			for (let at: string | undefined = file; at; at = cameFrom.get(at)) {
				way.unshift(at.replace(`${HERE}/`, ""));
			}
			return way;
		}
		for (const next of loadedWith(file)) {
			if (!cameFrom.has(next)) {
				cameFrom.set(next, file);
			}
		}
	}
};

// (See timelineBits.ts: 2 MB of script on a phone, held twice over.)
test("drawing a game loads nothing of what stages it", () => {
	const director = resolve(HERE, "director.ts");
	for (const name of ["Court3D.tsx", "courtThread.ts", "courtFrames.ts"]) {
		assert.strictEqual(
			wayTo(resolve(HERE, name), director)?.join(" -> "),
			undefined,
		);
	}
});

test("(and what does stage it is seen to)", () => {
	assert.isDefined(
		wayTo(
			resolve(HERE, "../../../../court/stage.ts"),
			resolve(HERE, "director.ts"),
		),
	);
});
