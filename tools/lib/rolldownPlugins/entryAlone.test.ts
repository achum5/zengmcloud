import { rolldown } from "rolldown";
import { assert, describe, test } from "vitest";
import { entryAlone } from "./entryAlone.ts";

// A worker's first script that sets something, and loads another that reads it.
const FILES: Record<string, string> = {
	entry: `import { tell } from "shared"; tell("a phone"); void import("later");`,
	later: `import { told } from "shared"; console.log(told());`,
	shared: `let is; export const tell = (a) => { is = a; }; export const told = () => is;`,
};

const build = async (preserveEntrySignatures: "strict" | false) => {
	const bundle = await rolldown({
		input: "entry",
		preserveEntrySignatures,
		plugins: [
			{
				name: "files",
				resolveId: (id) => (id in FILES ? id : null),
				load: (id) => FILES[id] ?? null,
			},
			entryAlone("test"),
		],
	});
	return bundle.generate({ format: "es" });
};

describe("a worker's first script, imported from by none of its others", () => {
	test("as the workers are built", async () => {
		const { output } = await build("strict");
		const entry = output[0].fileName;
		assert(output.length > 1);
		for (const file of output) {
			assert(file.type === "chunk");
			assert(![...file.imports, ...file.dynamicImports].includes(entry));
		}
	});

	test("a build where one is, failed", async () => {
		let why = "";
		try {
			await build(false);
		} catch (error) {
			why = String(error);
		}
		assert.include(why, "the first script of the test worker");
	});
});
