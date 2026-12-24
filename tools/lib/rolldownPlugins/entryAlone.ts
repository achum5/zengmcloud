import type { RolldownPlugin } from "rolldown";

// Fails the build when a script of a worker's imports from the worker's first
// one (see preserveEntrySignatures in rolldownConfig.ts for why it must not).
export const entryAlone = (bundle: string) => {
	return {
		name: "entry-alone",
		generateBundle(_, files) {
			const chunks = Object.values(files).filter(
				(file) => file.type === "chunk",
			);
			const entries = new Set(
				chunks.filter((chunk) => chunk.isEntry).map((chunk) => chunk.fileName),
			);
			for (const chunk of chunks) {
				const from = [...chunk.imports, ...chunk.dynamicImports].find((name) =>
					entries.has(name),
				);
				if (from !== undefined) {
					this.error(
						`${chunk.fileName} imports from ${from}, the first script of the ${bundle} worker: Safari can run that one a second time for it`,
					);
				}
			}
		},
	} satisfies RolldownPlugin;
};
