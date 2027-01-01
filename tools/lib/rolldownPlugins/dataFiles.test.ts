import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { rolldown } from "rolldown";
import { expect, test } from "vitest";
import { dataFile, dataFiles } from "./dataFiles.ts";

test("a file of data comes out as JSON beside the script that asks for it", async () => {
	const dir = mkdtempSync(path.join(tmpdir(), "data-files-"));
	writeFileSync(
		path.join(dir, "shoe.data.ts"),
		'export const SHOE = { local: "AAEC", counts: [1, 2] };\n',
	);
	writeFileSync(
		path.join(dir, "index.ts"),
		'type Data = typeof import("./shoe.data.ts").SHOE;\nexport const get = () => import("./shoe.data.ts").then((x): Data => x.SHOE);\n',
	);
	const bundle = await rolldown({
		input: path.join(dir, "index.ts"),
		plugins: [dataFiles("gen")],
	});
	const { output } = await bundle.generate({ format: "es" });
	const json = output.find((o) => o.type === "asset")!;
	const js = output.filter((o) => o.type === "chunk");
	expect(js).toHaveLength(1);
	expect(json.fileName).toMatch(/^data-shoe-[\da-f]{10}\.json$/);
	expect(js[0]!.code).toContain(`"/gen/${json.fileName}"`);
	expect(js[0]!.code).not.toContain("AAEC");
	expect(JSON.parse(String(json.source))).toEqual({
		SHOE: { local: "AAEC", counts: [1, 2] },
	});
});

test("the list of what changed in the game: data too", async () => {
	const dir = mkdtempSync(path.join(tmpdir(), "data-files-"));
	writeFileSync(
		path.join(dir, "cloudChanges.ts"),
		'export const CLOUD_CHANGES = [{ id: 2, text: "Two." }, { id: 1, text: "One." }];\n',
	);
	writeFileSync(
		path.join(dir, "index.ts"),
		'export const get = async () => (await import("./cloudChanges.ts")).CLOUD_CHANGES;\n',
	);
	const bundle = await rolldown({
		input: path.join(dir, "index.ts"),
		plugins: [dataFiles("gen")],
	});
	const { output } = await bundle.generate({ format: "es" });
	const json = output.find((o) => o.type === "asset")!;
	expect(JSON.parse(String(json.source)).CLOUD_CHANGES).toHaveLength(2);
	expect(output.filter((o) => o.type === "chunk")).toHaveLength(1);
});

test("one name for the same data, and nothing but data", () => {
	expect(dataFile("a", { A: [1] })).toEqual(dataFile("a", { A: [1] }));
	expect(dataFile("a", { A: [1] }).fileName).not.toBe(
		dataFile("a", { A: [2] }).fileName,
	);
	expect(() => dataFile("a", { A: new Float32Array(2) })).toThrow();
	expect(() => dataFile("a", { A: [Number.NaN] })).toThrow();
});

test("the site keeps it as it keeps a script: named by what is in it", () => {
	const vercel = readFileSync("vercel.json", "utf8");
	expect(vercel).toContain(String.raw`/gen/.+-.+\\.(?:js|css|json)`);
});
