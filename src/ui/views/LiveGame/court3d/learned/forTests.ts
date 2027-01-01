// THE PLAYS' WEIGHTS AS THE GAME HAS THEM, FOR A TEST THAT STAGES ONE: of the
// engine that is on, whichever it is (see load.ts). Run from the repo's root.

import { type Engine, WHOLE_ON } from "./load.ts";
import { parseNets } from "./nets.ts";
import { openWhole } from "./whole.ts";

// (Not typed: no node types in the page's own code.)
const importNode = (name: string) => import(/* @vite-ignore */ name);

export const netsForTests = async (): Promise<Engine> => {
	const { readFileSync } = await importNode("node:fs");
	if ((globalThis as any).process?.env?.WT) {
		const t = readFileSync(
			(globalThis as any).process.env.WT === "1"
				? "/tmp/whole_test.bin"
				: (globalThis as any).process.env.WT,
		);
		return openWhole(t.buffer.slice(t.byteOffset, t.byteOffset + t.byteLength));
	} // TEMPORARY
	const b: Uint8Array = readFileSync(
		`public/img/possessions/${WHOLE_ON ? "whole" : "engine"}.bin`,
	);
	const file = b.buffer.slice(
		b.byteOffset,
		b.byteOffset + b.byteLength,
	) as ArrayBuffer;
	return WHOLE_ON ? openWhole(file) : parseNets(file);
};
