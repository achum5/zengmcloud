// A USUAL HEAD, and the game's own making of heads run off the disk: for what
// is baked from them (tools/hair/castCuts.ts, tools/heads/plain.ts).
import fs from "node:fs";
import type { FaceConfig } from "facesjs";

export const PUBLIC = `${import.meta.dirname}/../../public`;
export const read = (file: string) => {
	const b = fs.readFileSync(file);
	return b.buffer.slice(
		b.byteOffset,
		b.byteOffset + b.byteLength,
	) as ArrayBuffer;
};
globalThis.fetch = (async (url: string) => {
	const file = [PUBLIC, `${PUBLIC}/basketball`]
		.map((d) => d + url.split("?")[0])
		.find((f) => fs.existsSync(f));
	return file
		? new Response(read(file))
		: new Response(undefined, { status: 404 });
}) as typeof fetch;

// (A plain face of faces.js's, neither lean nor full.)
export const FACE = {
	fatness: 0.45,
	teamColors: ["#89bfd3", "#7a1319", "#07364f"],
	hairBg: { id: "none" },
	body: { id: "body", color: "#c68642", size: 1 },
	jersey: { id: "jersey" },
	ear: { id: "ear1", size: 1 },
	head: { id: "head1", shave: "rgba(0,0,0,0)" },
	eyeLine: { id: "none" },
	smileLine: { id: "none", size: 1 },
	miscLine: { id: "none" },
	facialHair: { id: "none" },
	eye: { id: "eye1", angle: 0, size: 1 },
	eyebrow: { id: "eyebrow1", angle: 0, size: 1 },
	hair: { id: "short", color: "#272421", flip: false },
	mouth: { id: "straight", flip: false, size: 1 },
	nose: { id: "nose1", flip: false, size: 1 },
	glasses: { id: "none" },
	accessories: { id: "none" },
} as unknown as FaceConfig;
