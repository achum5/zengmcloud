import path from "node:path";
import type { RolldownPlugin } from "rolldown";

// Fails the build when a file the bundle must not have is in it, and names
// the imports that bring it in. Goes by the file itself, unlike the
// blacklist (by how an import is written, so "../index.ts" gets past it).
export const keepOut = (bundle: string, patterns: RegExp[]) => {
	return {
		name: "keep-out",
		buildEnd(error) {
			if (error) {
				return;
			}

			// Out from the entry, nearest first, so what's named is the first
			// file kept out on the way in and the shortest way to it.
			const ids = [...this.getModuleIds()];
			const cameFrom = new Map<string, string | undefined>();
			const queue: string[] = [];
			for (const id of ids) {
				if (this.getModuleInfo(id)?.isEntry) {
					cameFrom.set(id, undefined);
					queue.push(id);
				}
			}
			for (let i = 0; i < queue.length; i++) {
				const id = queue[i]!;
				if (patterns.some((pattern) => pattern.test(id))) {
					const chain = [];
					for (let at: string | undefined = id; at !== undefined;) {
						chain.unshift(path.relative(process.cwd(), at));
						at = cameFrom.get(at);
					}
					this.error(
						`${chain.at(-1)} is kept out of the ${bundle} bundle, but it gets in by\n  ${chain.join("\n  -> ")}`,
					);
				}
				const info = this.getModuleInfo(id);
				for (const imported of [
					...(info?.importedIds ?? []),
					...(info?.dynamicallyImportedIds ?? []),
				]) {
					if (!cameFrom.has(imported)) {
						cameFrom.set(imported, id);
						queue.push(imported);
					}
				}
			}
		},
	} satisfies RolldownPlugin;
};
